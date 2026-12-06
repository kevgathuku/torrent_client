defmodule TorrentClient.PeerTransfer do
  @moduledoc """
  Piece-in-flight rules as pure data: block planning, duplicate vs stale vs
  unexpected answers, choke re-requests, endgame cancels, the two-deep
  late-answer memory, and pipeline backoff.

  `TorrentClient.PeerWorker` owns the socket, the clock and the disk; this
  module evolves only the transfer state and returns the actions the worker
  interprets. A `view` describes the peer at the moment of the event
  (`:now`, `:peer_choking`, `:allowed`, `:bitfield_seen`, `:peer_has_piece`),
  so the module never reads the clock or `PeerState`.

  Events:

    * `{:assign, index, hash, size}` - a new piece becomes current
    * `{:piece, index, begin, block}` - a block arrived off the wire
    * `{:timeout}` - the receive timed out
    * `{:tick}` - the idle/deadline poll
    * `{:serving}` - serving started: stamp the window, then poll
    * `{:give_up}` - a mid-frame timeout: publish missing and stop
    * `{:unchoked}` - a choke to unchoke transition
    * `{:reject, index, begin, length}` - BEP-6 reject
    * `{:cancel, index}` - the coordinator cancelled the piece
    * `{:written, :ok}` - the verified bytes reached disk

  Actions: `{:request, begin, length}`, `{:cancel, begin, length}`,
  `{:report, message}`, `{:verify, data}`, `{:recv, timeout}`, `{:idle}`,
  `{:stop, reason}`.
  """

  alias TorrentClient.PeerPipeline

  @block_size 16_384
  @max_consecutive_timeouts 3
  @progress_every 4
  @recv_timeout 10_000
  @piece_timeout 30_000
  @first_byte_timeout 5_000
  @progress_gap_ms 1_000

  defstruct piece: nil,
            blocks: [],
            inflight: [],
            received: %{},
            stale: MapSet.new(),
            finished: [],
            pipeline: nil,
            progress_since: 0,
            last_progress_at: 0,
            served_at: nil,
            deadline_at: nil,
            last_send_at: 0,
            verifying: false,
            recv_timeout: @recv_timeout,
            piece_timeout: @piece_timeout,
            first_byte_timeout: @first_byte_timeout,
            progress_gap: @progress_gap_ms

  @type t :: %__MODULE__{
          piece: %{index: non_neg_integer(), hash: binary(), size: non_neg_integer()} | nil,
          blocks: [{non_neg_integer(), pos_integer()}],
          inflight: [{non_neg_integer(), pos_integer()}],
          received: %{non_neg_integer() => binary()},
          stale: MapSet.t({non_neg_integer(), non_neg_integer(), pos_integer()}),
          finished: [non_neg_integer()],
          pipeline: PeerPipeline.t(),
          progress_since: non_neg_integer(),
          last_progress_at: integer(),
          served_at: integer() | nil,
          deadline_at: integer() | nil,
          last_send_at: integer(),
          verifying: boolean(),
          recv_timeout: pos_integer(),
          piece_timeout: pos_integer(),
          first_byte_timeout: pos_integer(),
          progress_gap: non_neg_integer()
        }

  @type view :: %{
          optional(atom()) => term(),
          now: integer(),
          peer_choking: boolean(),
          allowed: boolean(),
          bitfield_seen: boolean(),
          peer_has_piece: boolean()
        }

  @type action ::
          {:request, non_neg_integer(), pos_integer()}
          | {:cancel, non_neg_integer(), pos_integer()}
          | {:report, term()}
          | {:verify, binary()}
          | {:recv, non_neg_integer()}
          | {:idle}
          | {:stop, term()}

  @doc "Fresh transfer state; `:max_inflight` caps the adaptive pipeline."
  @spec init(keyword()) :: t()
  def init(opts \\ []) do
    %__MODULE__{
      pipeline: PeerPipeline.init(Keyword.get(opts, :max_inflight, 5)),
      recv_timeout: Keyword.get(opts, :recv_timeout, @recv_timeout),
      piece_timeout: Keyword.get(opts, :piece_timeout, @piece_timeout),
      first_byte_timeout: Keyword.get(opts, :first_byte_timeout, @first_byte_timeout),
      progress_gap: Keyword.get(opts, :progress_gap_ms, @progress_gap_ms)
    }
  end

  @doc "Evolve the transfer state for one event and return the worker actions."
  @spec handle(t(), term(), view()) :: {t(), [action()]}
  def handle(state, event, view)

  def handle(state, {:assign, index, hash, size}, view) do
    state = %{
      state
      | piece: %{index: index, hash: hash, size: size},
        blocks: split_blocks(size),
        inflight: [],
        received: %{},
        progress_since: 0,
        last_progress_at: view.now,
        served_at: view.now,
        deadline_at: view.now + state.piece_timeout,
        last_send_at: view.now,
        verifying: false,
        pipeline: %{state.pipeline | received_count: 0}
    }

    serve(state, view)
  end

  def handle(state, {:piece, index, begin, block}, view) do
    cond do
      received_block?(state, index, begin) ->
        # Endgame echo of an already-accepted block: drop it without
        # re-counting progress. Timed-out answers still reach accept
        # below — a timeout never lands in received, only in stale.
        serve(state, view)

      expected_block?(state, index, begin, block) ->
        accept(state, index, begin, block, view)

      stale_block?(state, index, begin, block) ->
        serve(state, view)

      true ->
        {state, [{:stop, :unexpected_piece}]}
    end
  end

  def handle(state, {:timeout}, view) do
    cond do
      deadline_exceeded?(state, view.now) ->
        give_up(state)

      state.pipeline.consecutive_timeouts + 1 >= @max_consecutive_timeouts ->
        give_up(%{state | pipeline: PeerPipeline.note_timeout(state.pipeline)})

      true ->
        state = drop_inflight(%{state | pipeline: PeerPipeline.note_timeout(state.pipeline)})
        serve(state, view)
    end
  end

  def handle(%{piece: nil} = state, {:tick}, _view), do: {state, []}

  def handle(state, {:tick}, view) do
    if state.verifying, do: {state, []}, else: serve(state, view)
  end

  def handle(state, {:serving}, view) do
    state = %{
      state
      | served_at: view.now,
        deadline_at: view.now + state.piece_timeout,
        last_send_at: view.now
    }

    serve(state, view)
  end

  def handle(state, {:give_up}, _view), do: give_up(state)

  def handle(%{piece: nil} = state, {:unchoked}, _view), do: {state, []}

  def handle(state, {:unchoked}, view) do
    state = %{
      state
      | served_at: view.now,
        deadline_at: view.now + state.piece_timeout
    }

    serve(drop_inflight(state), view)
  end

  def handle(%{piece: nil} = state, {:reject, _index, _begin, _length}, _view), do: {state, []}

  def handle(state, {:reject, index, begin, length}, view) do
    if index == state.piece.index and List.keyfind(state.inflight, begin, 0) == {begin, length} do
      serve(%{state | inflight: List.keydelete(state.inflight, begin, 0)}, view)
    else
      {state, [{:stop, :unexpected_reject}]}
    end
  end

  def handle(%{piece: nil} = state, {:cancel, _index}, _view), do: {state, []}

  def handle(state, {:cancel, index}, _view) do
    if index == state.piece.index do
      cancels = for {begin, length} <- Enum.reverse(state.inflight), do: {:cancel, begin, length}
      {state, cancels ++ [{:stop, :normal}]}
    else
      {state, []}
    end
  end

  def handle(%{piece: %{index: index}} = state, {:written, :ok}, _view) do
    {become_idle(state), [{:report, {:piece_complete, index}}, {:idle}]}
  end

  # Unknown events are the worker's business (handshake, extensions); the
  # transfer has nothing to say.
  def handle(state, _event, _view), do: {state, []}

  defp serve(state, view) do
    cond do
      complete?(state) and not state.verifying -> verify(state)
      complete?(state) -> await(state, view)
      first_byte_due?(state, view.now) -> give_up(state)
      deadline_exceeded?(state, view.now) -> give_up(state)
      known_missing?(state, view) -> miss_and_idle(state)
      true -> fill(state, view)
    end
  end

  defp accept(state, index, begin, block, view) do
    now = view.now

    state = %{
      state
      | received: Map.put(state.received, begin, block),
        inflight: List.keydelete(state.inflight, begin, 0),
        pipeline: PeerPipeline.note_received(state.pipeline, state.last_send_at, now),
        progress_since: state.progress_since + 1
    }

    {state, progress_actions} = maybe_report_progress(state, index, now)
    {state, actions} = serve(state, view)
    {state, progress_actions ++ actions}
  end

  defp maybe_report_progress(state, index, now) do
    since = state.progress_since

    if since == 1 or rem(since, @progress_every) == 0 or
         now - state.last_progress_at >= state.progress_gap do
      {%{state | last_progress_at: now}, [{:report, {:block_progress, index}}]}
    else
      {state, []}
    end
  end

  defp verify(state) do
    {%{state | verifying: true}, [{:verify, assemble(state)}]}
  end

  defp fill(state, view) do
    if sendable?(state, view) do
      {begin, length} = next_block(state)

      state = %{
        state
        | inflight: [{begin, length} | state.inflight],
          last_send_at: view.now
      }

      {state, actions} = fill(state, view)
      {state, [{:request, begin, length} | actions]}
    else
      {state, [recv_action(state, view)]}
    end
  end

  defp recv_action(state, view) do
    budget =
      min(
        PeerPipeline.recv_timeout(state.pipeline, state.recv_timeout),
        max(state.deadline_at - view.now, 0)
      )

    {:recv, budget}
  end

  defp sendable?(state, view) do
    (not view.peer_choking or view.allowed) and
      length(state.inflight) < state.pipeline.depth and
      next_block(state) != nil and
      peer_may_have?(state, view)
  end

  defp peer_may_have?(_state, view) do
    not view.bitfield_seen or view.peer_has_piece
  end

  defp next_block(state) do
    Enum.find(state.blocks, fn {begin, _length} ->
      not Map.has_key?(state.received, begin) and List.keyfind(state.inflight, begin, 0) == nil
    end)
  end

  defp complete?(state),
    do: state.blocks != [] and map_size(state.received) == length(state.blocks)

  defp assemble(state) do
    state.received
    |> Enum.sort_by(fn {begin, _block} -> begin end)
    |> Enum.map_join("", &elem(&1, 1))
  end

  defp received_block?(%{piece: %{index: index}, received: received}, index, begin) do
    Map.has_key?(received, begin)
  end

  defp received_block?(_state, _index, _begin), do: false

  defp expected_block?(%{piece: %{index: index}, blocks: blocks}, index, begin, block) do
    List.keyfind(blocks, begin, 0) == {begin, byte_size(block)}
  end

  defp expected_block?(_state, _index, _begin, _block), do: false

  defp stale_block?(%{stale: stale}, index, begin, block) do
    MapSet.member?(stale, {index, begin, byte_size(block)})
  end

  defp first_byte_due?(%{served_at: nil}, _now), do: false

  defp first_byte_due?(state, now) do
    PeerPipeline.first_byte_due?(
      state.pipeline,
      state.served_at,
      now,
      state.first_byte_timeout
    )
  end

  defp deadline_exceeded?(%{deadline_at: nil}, _now), do: false
  defp deadline_exceeded?(state, now), do: now >= state.deadline_at

  defp known_missing?(state, view) do
    view.bitfield_seen and state.inflight == [] and next_block(state) != nil and
      not view.peer_has_piece
  end

  defp miss_and_idle(%{piece: %{index: index}} = state) do
    {become_idle(state), [{:report, {:piece_missing, index}}, {:idle}]}
  end

  defp give_up(%{piece: %{index: index}, blocks: blocks, received: received} = state) do
    missing =
      for {begin, length} <- blocks, not Map.has_key?(received, begin), do: {begin, length}

    {state,
     [{:report, {:piece_timeout, index, missing}}, {:stop, {:piece_timeout, index, missing}}]}
  end

  defp drop_inflight(%{piece: nil} = state), do: state
  defp drop_inflight(%{inflight: []} = state), do: state

  defp drop_inflight(state) do
    index = state.piece.index

    keys = MapSet.new(state.inflight, fn {begin, length} -> {index, begin, length} end)

    %{state | inflight: [], stale: MapSet.union(state.stale, keys)}
  end

  # The connection outlives the piece: keep pipeline and stale memory,
  # drop per-piece assembly, and remember finish order so late answers
  # for the last two pieces stay non-fatal.
  defp become_idle(%{piece: %{index: index}} = state) do
    finished = [index | state.finished] |> Enum.take(2)

    %{
      state
      | piece: nil,
        blocks: [],
        inflight: [],
        received: %{},
        progress_since: 0,
        deadline_at: nil,
        served_at: nil,
        verifying: false,
        finished: finished,
        stale: MapSet.filter(state.stale, fn {i, _begin, _length} -> i in finished end)
    }
  end

  defp await(state, view), do: {state, [recv_action(state, view)]}

  defp split_blocks(size) do
    for begin <- Range.new(0, size - 1, @block_size) do
      {begin, min(@block_size, size - begin)}
    end
  end
end
