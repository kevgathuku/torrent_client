defmodule TorrentClient.PieceSchedulerTest do
  @moduledoc """
  Pure piece selection with connection affinity: a connected holder wins
  over a new dial (no handshake), rarest-first among the rest, endgame
  duplicates through the same seam. Unconnected inputs behave exactly
  like the legacy rarest-first seam did.
  """

  use ExUnit.Case, async: true
  use ExUnitProperties

  alias DownloadState
  alias TorrentClient.PieceScheduler

  defp peer(id), do: %{addr: id}

  defp info(peer, held \\ nil, missing \\ [], failures \\ 0, connected \\ false) do
    %{
      peer: peer,
      held: held && MapSet.new(held),
      missing: MapSet.new(missing),
      failures: failures,
      connected: connected
    }
  end

  defp webseed(skipped \\ []) do
    %{available: true, skipped: MapSet.new(skipped)}
  end

  defp no_webseed, do: %{available: false, skipped: MapSet.new()}

  test "a connected holder wins ties but rarest-first still rules" do
    # hot holds only piece 1 while cold holds only piece 0: counts tie,
    # so the connected peer breaks the tie. Flip cold to [0, 1] and the
    # rarer piece 0 wins on the unconnected peer instead — affinity
    # never overrules rarity.
    download = DownloadState.init(2)
    hot = peer(:hot)
    cold = peer(:cold)

    assert {:peer, ^hot, 1, _} =
             PieceScheduler.select(
               download,
               [info(cold, [0]), info(hot, [1], [], 0, true)],
               no_webseed()
             )

    assert {:peer, ^cold, 0, _} =
             PieceScheduler.select(
               DownloadState.init(2),
               [info(cold, [0, 1]), info(hot, [1], [], 0, true)],
               no_webseed()
             )
  end

  test "reported still beats optimistic within the same connection class" do
    download = DownloadState.init(1)
    reported = peer(:reported)
    optimistic = peer(:optimistic)
    peers = [info(optimistic, nil, [], 0, true), info(reported, [0], [], 0, true)]

    assert {:peer, ^reported, 0, _} = PieceScheduler.select(download, peers, no_webseed())
  end

  test "rarest-first still rules when nobody is connected" do
    download = DownloadState.init(4)
    a = peer(:a)
    b = peer(:b)
    peers = [info(a, [0, 1]), info(b, [0, 1, 2])]

    assert {:peer, ^b, 2, _} = PieceScheduler.select(download, peers, no_webseed())
    assert {:peer, ^a, 0, _} = PieceScheduler.select(download, [info(a, [0, 1])], no_webseed())
  end

  test "a reported holder beats an optimistic unknown for the same piece" do
    download = DownloadState.init(1)
    reported = peer(:reported)
    optimistic = peer(:optimistic)
    peers = [info(optimistic), info(reported, [0])]

    assert {:peer, ^reported, 0, _} = PieceScheduler.select(download, peers, no_webseed())
  end

  test "missing pieces are never assigned, connected or not" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, [0, 1], [0], 0, true)]

    assert {:peer, ^a, 1, _} = PieceScheduler.select(download, peers, no_webseed())
  end

  test "a failed unknown is demoted while a webseed can serve" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, nil, [], 2)]

    assert {:webseed, 0, _} = PieceScheduler.select(download, peers, webseed())
    assert {:peer, ^a, 0, _} = PieceScheduler.select(download, peers, no_webseed())
  end

  test "a reported peer is never demoted by past failures" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, [0], [], 3)]

    assert {:peer, ^a, 0, _} = PieceScheduler.select(download, peers, webseed())
  end

  test "webseed serves only when no peer can; skipped pieces are avoided" do
    download = DownloadState.init(3)
    a = peer(:a)
    peers = [info(a, [0])]

    assert {:peer, ^a, 0, _} = PieceScheduler.select(download, peers, webseed())
    assert {:peer, ^a, 0, _} = PieceScheduler.select(download, peers, webseed([1, 2]))

    assert {:webseed, 1, _} =
             PieceScheduler.select(DownloadState.complete(download, 0), peers, webseed())
  end

  test "nothing servable reads as none" do
    download = DownloadState.init(1)
    assert :none = PieceScheduler.select(download, [], no_webseed())
    assert :none = PieceScheduler.select(download, [], webseed([0]))

    a = peer(:a)
    assert :none = PieceScheduler.select(download, [info(a, [0], [0])], no_webseed())
    assert :none = PieceScheduler.select(DownloadState.init(0), [], webseed())
  end

  test "endgame duplicates an in-flight piece through the same seam" do
    download = DownloadState.init(1)
    {:ok, 0, download} = DownloadState.assign(download, %{0 => 1})
    a = peer(:a)

    assert {:peer, ^a, 0, _} =
             PieceScheduler.select(download, [info(a, [0], [], 0, true)], no_webseed())

    assert :none = PieceScheduler.select(download, [], no_webseed())
  end

  test "assignment marks the piece in flight once" do
    download = DownloadState.init(2)
    a = peer(:a)

    assert {:peer, ^a, 0, download} =
             PieceScheduler.select(download, [info(a, [0, 1])], no_webseed())

    assert MapSet.member?(download.inflight, 0)
    refute MapSet.member?(download.inflight, 1)
  end

  test "a started piece with fewer remaining blocks beats rarest-first" do
    download = DownloadState.init(3)
    a = peer(:a)
    peers = [info(a, [0, 1, 2])]
    partial = %{1 => [{0, 16_384}], 2 => [{0, 16_384}, {16_384, 16_384}]}

    assert {:peer, ^a, 1, _} = PieceScheduler.select(download, peers, no_webseed(), partial)
  end

  test "strict yields when the partial piece has no holder" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, [0])]
    partial = %{1 => [{0, 16_384}]}

    assert {:peer, ^a, 0, _} = PieceScheduler.select(download, peers, no_webseed(), partial)
  end

  test "a zero-count piece does not block the affinity tie-break" do
    # Piece 0 has no holder at all: it must not hijack the tie-break
    # between the assignable pieces 1 and 2.
    download = DownloadState.init(3)
    hot = peer(:hot)
    cold = peer(:cold)
    peers = [info(cold, [1]), info(hot, [2], [], 0, true)]

    assert {:peer, ^hot, 2, _} =
             PieceScheduler.select(download, peers, no_webseed())
  end

  test "an in-flight-only connected tie does not drop needed pieces" do
    # Piece 0 is already in flight on the connected peer; the tie-break
    # must consider only needed pieces, so the rarest needed piece 2
    # wins over the more common piece 1.
    download = DownloadState.init(3)
    {:ok, 0, download} = DownloadState.assign(download, %{0 => 1})
    hot = peer(:hot)
    a = peer(:a)
    b = peer(:b)
    c = peer(:c)
    d = peer(:d)

    peers = [
      info(hot, [0], [], 0, true),
      info(a, [1]),
      info(b, [1]),
      info(c, [1]),
      info(d, [2])
    ]

    assert {:peer, ^d, 2, _} = PieceScheduler.select(download, peers, no_webseed())
  end

  property "rarity ties break toward the connected holder" do
    check all(total <- integer(1..5)) do
      held = Enum.to_list(0..(total - 1))
      hot = peer(:hot)
      cold = peer(:cold)
      peers = [info(cold, held), info(hot, held, [], 0, true)]

      assert {:peer, ^hot, 0, _} =
               PieceScheduler.select(DownloadState.init(total), peers, no_webseed())
    end
  end

  property "peer assignments always go to a holder" do
    check all(
            total <- integer(1..6),
            held_lists <- list_of(list_of(integer(0..5)), max_length: 4),
            missing_lists <- list_of(list_of(integer(0..5)), max_length: 4)
          ) do
      download = DownloadState.init(total)

      peers =
        Enum.zip(held_lists, missing_lists)
        |> Enum.with_index(fn {held, missing}, n ->
          info(
            peer(n),
            Enum.filter(held, &(&1 < total)),
            Enum.filter(missing, &(&1 < total)),
            0
          )
        end)

      case PieceScheduler.select(download, peers, no_webseed()) do
        {:peer, p, index, _} ->
          %{held: held, missing: missing} = Enum.find(peers, &(&1.peer == p))
          assert MapSet.member?(held, index)
          refute MapSet.member?(missing, index)

        {:webseed, _, _} ->
          flunk("no webseed available, yet one was picked")

        :none ->
          :ok
      end
    end
  end
end
