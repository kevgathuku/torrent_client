defmodule TorrentClient.PeerTransferTest do
  @moduledoc """
  Pure piece-in-flight rules: block assembly, duplicate/stale memory,
  pipeline backoff, and the actions the worker interprets.
  """

  use ExUnit.Case, async: true

  alias TorrentClient.PeerTransfer

  @block 16_384
  @hash :crypto.strong_rand_bytes(20)

  defp view(overrides \\ []) do
    Map.merge(
      %{
        now: 0,
        peer_choking: false,
        allowed: false,
        bitfield_seen: false,
        peer_has_piece: true
      },
      Map.new(overrides)
    )
  end

  defp init(opts \\ []), do: PeerTransfer.init(opts)

  defp assign(transfer, index, size, at \\ 0) do
    PeerTransfer.handle(transfer, {:assign, index, @hash, size}, view(now: at))
  end

  defp block(n), do: :binary.copy(<<n>>, @block)

  defp requests(actions) do
    for {:request, begin_pos, length} <- actions, do: {begin_pos, length}
  end

  test "assigning a piece splits it into blocks and fills the pipeline" do
    {transfer, actions} = assign(init(max_inflight: 2), 0, 40_000)

    assert requests(actions) == [{0, 16_384}, {16_384, 16_384}]
    assert %{piece: %{index: 0, hash: @hash}} = transfer
    assert transfer.blocks == [{0, 16_384}, {16_384, 16_384}, {32_768, 7_232}]
    assert {:recv, _budget} = List.last(actions)
  end

  test "a choked peer gets no requests until unchoked" do
    {_transfer, actions} =
      PeerTransfer.handle(init(), {:assign, 0, @hash, @block}, view(peer_choking: true))

    assert requests(actions) == []
    assert [{:recv, _budget}] = actions
  end

  test "choked peers still serve allowed-fast pieces" do
    {_transfer, actions} =
      PeerTransfer.handle(
        init(),
        {:assign, 0, @hash, @block},
        view(peer_choking: true, allowed: true)
      )

    assert requests(actions) == [{0, @block}]
  end

  test "a peer whose bitfield lacks the piece reports a miss and idles" do
    {transfer, actions} =
      PeerTransfer.handle(
        init(),
        {:assign, 0, @hash, @block},
        view(bitfield_seen: true, peer_has_piece: false)
      )

    assert actions == [{:report, {:piece_missing, 0}}, {:idle}]
    assert transfer.piece == nil
  end

  test "receiving a block requests the next one in the pipeline" do
    {transfer, _} = assign(init(max_inflight: 2), 0, 3 * @block)

    {_transfer, actions} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view(now: 10))

    assert requests(actions) == [{2 * @block, @block}]
    assert [{:report, {:block_progress, 0}} | _] = actions
  end

  test "progress reports batch at the first block and every fourth" do
    {transfer, _} = assign(init(max_inflight: 5), 0, 5 * @block)
    view = view(now: 1)

    {transfer, a1} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view)
    assert {:report, {:block_progress, 0}} in a1

    {transfer, a2} = PeerTransfer.handle(transfer, {:piece, 0, @block, block(1)}, view)
    refute {:report, {:block_progress, 0}} in a2

    {transfer, a3} = PeerTransfer.handle(transfer, {:piece, 0, 2 * @block, block(2)}, view)
    refute {:report, {:block_progress, 0}} in a3

    {_transfer, a4} = PeerTransfer.handle(transfer, {:piece, 0, 3 * @block, block(3)}, view)
    assert {:report, {:block_progress, 0}} in a4
  end

  test "a complete piece assembles bytes in block order for verification" do
    data = block(0)
    {transfer, _} = assign(init(), 0, @block)

    {transfer, actions} = PeerTransfer.handle(transfer, {:piece, 0, 0, data}, view())

    assert {:verify, ^data} = List.last(actions)
    assert transfer.verifying

    {transfer, actions} = PeerTransfer.handle(transfer, {:written, :ok}, view())

    assert actions == [{:report, {:piece_complete, 0}}, {:idle}]
    assert transfer.piece == nil
    assert transfer.finished == [0]
  end

  test "an off-plan block stops the worker" do
    {transfer, _} = assign(init(), 0, @block)

    assert {_, [{:stop, :unexpected_piece}]} =
             PeerTransfer.handle(transfer, {:piece, 1, 0, block(0)}, view())

    short = :binary.copy(<<1>>, 100)

    assert {_, [{:stop, :unexpected_piece}]} =
             PeerTransfer.handle(transfer, {:piece, 0, 0, short}, view())
  end

  test "a late duplicate from a timed-out request is dropped, not fatal" do
    {transfer, _} = assign(init(max_inflight: 1), 0, @block)
    {transfer, _} = PeerTransfer.handle(transfer, {:timeout}, view())

    {transfer, actions} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view())
    assert Enum.any?(actions, &match?({:verify, _}, &1))

    {transfer, _} = PeerTransfer.handle(transfer, {:written, :ok}, view())
    {transfer, _} = assign(transfer, 1, @block, 0)

    # A duplicate for the finished piece 0 is stale, not unexpected.
    {_transfer, actions} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view())
    refute Enum.any?(actions, &match?({:stop, _}, &1))
  end

  test "stale memory covers the last two finished pieces and no more" do
    {transfer, _} = assign(init(max_inflight: 1), 0, @block)
    # Timeout marks the in-flight block stale, then the retry completes.
    {transfer, _} = PeerTransfer.handle(transfer, {:timeout}, view(now: 1))
    {transfer, _} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view(now: 2))
    {transfer, _} = PeerTransfer.handle(transfer, {:written, :ok}, view())

    {transfer, _} = assign(transfer, 1, @block, 10)
    {transfer, _} = PeerTransfer.handle(transfer, {:piece, 1, 0, block(1)}, view(now: 11))
    {transfer, _} = PeerTransfer.handle(transfer, {:written, :ok}, view())

    # Two pieces back: still remembered.
    {transfer, _} = assign(transfer, 2, @block, 20)
    {transfer, actions} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view(now: 21))
    refute Enum.any?(actions, &match?({:stop, _}, &1))

    {transfer, _} = PeerTransfer.handle(transfer, {:piece, 2, 0, block(2)}, view(now: 22))
    {transfer, _} = PeerTransfer.handle(transfer, {:written, :ok}, view())

    # Three pieces back: the key was dropped with piece 0's idle window.
    {transfer, _} = assign(transfer, 3, @block, 30)

    {_transfer, actions} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view(now: 31))

    assert [{:stop, :unexpected_piece} | _] = actions
  end

  test "a timeout halves depth, drops in-flight requests, and re-requests" do
    {transfer, actions} = assign(init(max_inflight: 8), 0, 8 * @block)
    assert length(requests(actions)) == 5

    {transfer, actions} = PeerTransfer.handle(transfer, {:timeout}, view())

    # Initial depth 5 halves to 2.
    assert transfer.pipeline.depth == 2
    assert requests(actions) == [{0, @block}, {@block, @block}]
    assert MapSet.size(transfer.stale) == 5
  end

  test "three consecutive timeouts give up with the missing blocks" do
    {transfer, _} = assign(init(max_inflight: 2), 0, 3 * @block)

    {transfer, _} = PeerTransfer.handle(transfer, {:timeout}, view())
    {transfer, _} = PeerTransfer.handle(transfer, {:timeout}, view())
    {_transfer, actions} = PeerTransfer.handle(transfer, {:timeout}, view())

    assert [{:report, {:piece_timeout, 0, missing}}, {:stop, {:piece_timeout, 0, missing}}] =
             actions

    assert missing == [{0, @block}, {@block, @block}, {2 * @block, @block}]
  end

  test "the piece deadline publishes the missing blocks and stops" do
    {transfer, _} = assign(init(piece_timeout: 100), 0, 2 * @block)

    {_transfer, actions} = PeerTransfer.handle(transfer, {:tick}, view(now: 100))
    assert [{:report, {:piece_timeout, 0, _}}, {:stop, {:piece_timeout, 0, _}}] = actions
  end

  test "a silent first byte gives up before the piece deadline" do
    {transfer, _} = assign(init(first_byte_timeout: 500, piece_timeout: 60_000), 0, @block)

    {_transfer, actions} = PeerTransfer.handle(transfer, {:tick}, view(now: 500))
    assert [{:report, {:piece_timeout, 0, _}}, {:stop, _}] = actions
  end

  test "unchoking drops unacknowledged requests into stale and re-requests" do
    {transfer, actions} = assign(init(max_inflight: 2), 0, 2 * @block)
    assert length(requests(actions)) == 2

    {transfer, actions} = PeerTransfer.handle(transfer, {:unchoked}, view(now: 50))
    assert length(requests(actions)) == 2
    assert MapSet.size(transfer.stale) == 2
  end

  test "a reject re-requests only a block that is actually in flight" do
    {transfer, _} = assign(init(max_inflight: 1), 0, 2 * @block)

    {transfer, actions} = PeerTransfer.handle(transfer, {:reject, 0, 0, @block}, view(now: 5))

    assert requests(actions) == [{0, @block}]

    {_transfer, actions} =
      PeerTransfer.handle(transfer, {:reject, 0, 2 * @block, @block}, view())

    assert [{:stop, :unexpected_reject}] = actions
  end

  test "an endgame cancel sends a Cancel for every in-flight block and stops" do
    {transfer, _} = assign(init(max_inflight: 2), 0, 2 * @block)

    {_transfer, actions} = PeerTransfer.handle(transfer, {:cancel, 0}, view())

    assert [
             {:cancel, 0, @block},
             {:cancel, @block, @block},
             {:stop, :normal}
           ] = actions
  end

  test "a stale cancel index is ignored" do
    {transfer, _} = assign(init(), 0, @block)

    assert {^transfer, []} = PeerTransfer.handle(transfer, {:cancel, 7}, view())
  end

  test "idling clears the piece but keeps the latest stale answers and finish order" do
    {transfer, _} = assign(init(max_inflight: 1), 0, @block)
    {transfer, _} = PeerTransfer.handle(transfer, {:timeout}, view())
    {transfer, _} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view())
    {transfer, _} = PeerTransfer.handle(transfer, {:written, :ok}, view())

    assert transfer.piece == nil
    assert transfer.blocks == []
    assert transfer.inflight == []
    assert transfer.received == %{}
    assert transfer.finished == [0]
    assert transfer.stale == MapSet.new([{0, 0, @block}])
  end

  test "the deadline caps the receive budget" do
    {_transfer, actions} = assign(init(piece_timeout: 1_000, recv_timeout: 10_000), 0, @block)

    assert {:recv, 1_000} = List.last(actions)
  end

  test "default init fills the pipeline five deep" do
    {_transfer, actions} = assign(init(), 0, 10 * @block)

    assert requests(actions) == for(i <- 0..4, do: {i * @block, @block})
  end

  test "a slow block past the progress gap reports even off cadence" do
    {transfer, _} = assign(init(), 0, 5 * @block)
    {transfer, _} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view(now: 0))

    {_transfer, actions} =
      PeerTransfer.handle(transfer, {:piece, 0, @block, block(1)}, view(now: 2_000))

    assert {:report, {:block_progress, 0}} in actions
  end

  test "a duplicate of an already-received block is ignored, not re-counted" do
    {transfer, _} = assign(init(max_inflight: 2), 0, 2 * @block)
    {transfer, a1} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view())
    assert {:report, {:block_progress, 0}} in a1

    {transfer, a2} = PeerTransfer.handle(transfer, {:piece, 0, 0, block(0)}, view())
    refute Enum.any?(a2, &match?({:report, _}, &1))
    refute Enum.any?(a2, &match?({:verify, _}, &1))
    assert map_size(transfer.received) == 1
    assert transfer.progress_since == 1
  end

  test "unknown events are the worker's business: no state change, no actions" do
    {transfer, _} = assign(init(), 0, @block)

    assert {^transfer, []} = PeerTransfer.handle(transfer, {:bogus}, view())
  end
end
