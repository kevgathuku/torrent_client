defmodule TorrentClient.PeerSourceTest do
  @moduledoc """
  One selection seam over peers and webseeds: rarest-first assignment,
  reported-before-optimistic holders, demotion, and webseed last resort
  — including the DHT-shaped plain-peer case, which needs no special
  handling here by design.
  """

  use ExUnit.Case, async: true
  use ExUnitProperties

  alias DownloadState
  alias TorrentClient.PeerSource

  defp peer(id), do: %{addr: id}

  defp info(peer, held \\ nil, missing \\ [], failures \\ 0) do
    %{
      peer: peer,
      held: held && MapSet.new(held),
      missing: MapSet.new(missing),
      failures: failures
    }
  end

  defp webseed(skipped \\ []) do
    %{available: true, skipped: MapSet.new(skipped)}
  end

  defp no_webseed, do: %{available: false, skipped: MapSet.new()}

  test "rarest peer-held piece wins; ties go to the lowest index" do
    download = DownloadState.init(4)
    a = peer(:a)
    b = peer(:b)
    peers = [info(a, [0, 1]), info(b, [0, 1, 2])]

    assert {:peer, ^b, 2, _} = PeerSource.select(download, peers, no_webseed())
    assert {:peer, ^a, 0, _} = PeerSource.select(download, [info(a, [0, 1])], no_webseed())
  end

  test "a reported holder beats an optimistic unknown for the same piece" do
    download = DownloadState.init(1)
    reported = peer(:reported)
    optimistic = peer(:optimistic)
    peers = [info(optimistic), info(reported, [0])]

    assert {:peer, ^reported, 0, _} = PeerSource.select(download, peers, no_webseed())
  end

  test "missing pieces are never assigned to the peer missing them" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, [0, 1], [0])]

    assert {:peer, ^a, 1, _} = PeerSource.select(download, peers, no_webseed())
  end

  test "a failed unknown is demoted while a webseed can serve" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, nil, [], 2)]

    assert {:webseed, 0, _} = PeerSource.select(download, peers, webseed())
    assert {:peer, ^a, 0, _} = PeerSource.select(download, peers, no_webseed())
  end

  test "a reported peer is never demoted by past failures" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, [0], [], 3)]

    assert {:peer, ^a, 0, _} = PeerSource.select(download, peers, webseed())
  end

  test "webseed serves only when no peer can; skipped pieces are avoided" do
    download = DownloadState.init(3)
    a = peer(:a)
    peers = [info(a, [0])]

    assert {:peer, ^a, 0, _} = PeerSource.select(download, peers, webseed())
    assert {:peer, ^a, 0, _} = PeerSource.select(download, peers, webseed([1, 2]))

    assert {:webseed, 1, _} =
             PeerSource.select(DownloadState.complete(download, 0), peers, webseed())
  end

  test "nothing servable reads as none" do
    download = DownloadState.init(1)
    assert :none = PeerSource.select(download, [], no_webseed())
    assert :none = PeerSource.select(download, [], webseed([0]))

    a = peer(:a)
    assert :none = PeerSource.select(download, [info(a, [0], [0])], no_webseed())
    assert :none = PeerSource.select(DownloadState.init(0), [], webseed())
  end

  test "endgame duplicates an in-flight piece through the same seam" do
    download = DownloadState.init(1) |> DownloadState.restore([])

    {:ok, 0, download} = DownloadState.assign(download, %{0 => 1})

    a = peer(:a)
    assert {:peer, ^a, 0, _} = PeerSource.select(download, [info(a, [0])], no_webseed())
    assert :none = PeerSource.select(download, [], no_webseed())
  end

  test "assignment marks the piece in flight once" do
    download = DownloadState.init(2)
    a = peer(:a)

    assert {:peer, ^a, 0, download} = PeerSource.select(download, [info(a, [0, 1])], no_webseed())
    assert MapSet.member?(download.inflight, 0)
    refute MapSet.member?(download.inflight, 1)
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

      case PeerSource.select(download, peers, no_webseed()) do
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
