defmodule TorrentClient.PieceSchedulerTest do
  @moduledoc """
  Pure piece selection with connection affinity: a connected holder wins
  over a new dial (no handshake), rarest-first among the rest, endgame
  duplicates through the same seam. Unconnected inputs behave exactly
  like the legacy PeerSource seam.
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

  defp no_webseed, do: %{available: false, skipped: MapSet.new()}

  test "a connected holder beats an unconnected holder of a rarer piece" do
    download = DownloadState.init(3)
    hot = peer(:hot)
    cold = peer(:cold)
    peers = [info(cold, [2]), info(hot, [0, 1], [], 0, true)]

    assert {:peer, ^hot, 0, _} = PieceScheduler.select(download, peers, no_webseed())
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
  end

  test "missing pieces are never assigned, connected or not" do
    download = DownloadState.init(2)
    a = peer(:a)
    peers = [info(a, [0, 1], [0], 0, true)]

    assert {:peer, ^a, 1, _} = PieceScheduler.select(download, peers, no_webseed())
  end

  test "endgame duplicates through the same seam" do
    download = DownloadState.init(1)
    {:ok, 0, download} = DownloadState.assign(download, %{0 => 1})
    a = peer(:a)

    assert {:peer, ^a, 0, _} =
             PieceScheduler.select(download, [info(a, [0], [], 0, true)], no_webseed())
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
end
