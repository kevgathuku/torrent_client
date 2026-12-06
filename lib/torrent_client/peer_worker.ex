defmodule TorrentClient.PeerWorker do
  @moduledoc """
  Unnamed peer GenServer: downloads one assigned piece over the BEP-3 wire.

  Owned one-for-one by `TorrentClient.PeerSupervisor`; never registered, so
  many workers share one node. One worker owns one peer connection and
  serves many pieces in sequence: after each verified write it reports
  completion and idles on the open socket (BEP-3 keepalive pace, 120 s
  default) until the coordinator assigns the next piece, so a torrent
  costs handshakes per peer, not per piece. The worker performs no
  retries itself — any connect, handshake, or protocol failure stops the
  process and the coordinator requeues the piece and reassigns within
  its own budgets (temporary child: never restarted, `:normal` or
  otherwise).

  Wire posture, per the ticket: assume choked until unchoked (requests go
  out only while unchoked), send `Interested` + `Unchoke` once the handshake
  completes, then request the piece in 16 KiB blocks with up to five in
  flight, verify the SHA1, and persist via the disk seam. Interleaved
  `Have`/`Bitfield`/`Choke` update the `PeerState`; anything malformed is
  an error stop, never a crash.

  A per-piece deadline (default 30 s) unsticks dead peers: when it fires,
  the worker publishes the missing blocks to `:report_to` (the coordinator
  requeues from that) and stops abnormally. A choke drops in-flight
  requests; the next unchoke re-requests them (duplicates are idempotent)
  and grants fresh patience windows.
  """

  use GenServer

  require Logger

  # Choke/NotInterested arrive too but need no name: the dispatch
  # catch-all routes every posture message through PeerState.handle/2.
  alias PeerMessage.{
    AllowedFast,
    Bitfield,
    Cancel,
    Extended,
    Have,
    HaveAll,
    HaveNone,
    Interested,
    KeepAlive,
    Piece,
    Reject,
    Request,
    Suggest,
    Unchoke
  }

  alias TorrentClient.{Extension, FastSet, Metadata, MSE, PeerPipeline, Transport}

  @block_size 16_384
  @handshake_size 68
  # BEP-10 reserves extended-message id 0 for the handshake. Our
  # ut_metadata id is ours to choose (ids are per-sender); it is only
  # advertised while we hold metadata to serve.
  @ext_handshake_id Extension.handshake_id()
  @our_ut_metadata_id 1

  # BEP-6 adds five messages; the serve/idle loops stay oblivious
  # behind one guard each.
  defguardp is_fast_message(message)
            when is_struct(message, HaveAll) or is_struct(message, HaveNone) or
                   is_struct(message, Suggest) or is_struct(message, Reject) or
                   is_struct(message, AllowedFast)

  @recv_timeout 10_000
  @max_inflight 5
  # Progress reports batch at this cadence (plus the first block as the
  # liveness signal): per-block reports would DDoS the coordinator's
  # mailbox at 16 KiB blocks × dozens of peers.
  @progress_every 4
  @progress_gap_ms 1_000
  # Piece wire overhead: id + index + begin (length prefix excluded).
  @piece_msg_overhead 9
  @piece_timeout 30_000
  @first_byte_timeout 5_000
  @max_consecutive_timeouts 3
  # BEP-3 § keepalive pace: an idle connection still idle-closes rather
  # than leaking when the swarm moves on.
  @idle_timeout 120_000
  # Idle connections still speak BEP-3: poll buffered Haves and
  # keepalives this often so availability never goes stale mid-idle.
  @idle_poll_ms 1_000

  @doc """
  Start an unnamed worker downloading `piece_index` from `peer`.

  Required opts: `:peer`, `:info_hash` (20-byte binary), `:peer_id`
  (20-byte binary), `:info` (torrent info map), `:piece_index`,
  `:piece_hash` (20-byte expected SHA1), `:base_dir`. Seams: `:network`
  (default `TorrentClient.Network`), `:disk` (default
  `TorrentClient.Disk`), `:sock` (default
  `TorrentClient.GenTcpSocket`, implementing
  `TorrentClient.SocketBehaviour`), `:clock` (default
  `TorrentClient.Clock`), `:transport` (`:tcp` default, `:utp` pairs
  `UtpNetwork`+`UtpSocket` unless `:network`/`:sock` are explicit),
  `:encryption` (`:plaintext` default;
  `:prefer_mse` tries the MSE/PE encrypted handshake and falls back to
  plaintext on a fresh connection when the peer speaks none;
  `:require_mse` fails closed instead), `:idle_timeout` ms of assignment
  silence before an idle worker closes its connection (default
  #{@idle_timeout}), `:recv_timeout` ms (default
  #{@recv_timeout}). Pipeline: up to `:max_inflight` outstanding block
  requests (default #{@max_inflight}), adapting to the peer by additive
  increase / multiplicative decrease (one more outstanding block per
  window of sustained receipts, halved on timeout) with the receive
  timeout derived from observed block latency, so fast links deepen
  past the starting depth of 5 and jittery ones back off instead of
  dying. `:piece_timeout` ms for the whole piece
  (default #{@piece_timeout}), `:first_byte_timeout` ms for the first
  received block (default #{@first_byte_timeout}: a peer that sends
  nothing that fast is poison, fail it without waiting out the piece),
  `:report_to` pid receiving
  `{:piece_timeout, index, missing}` on give-up (default `nil`). When set,
  it also receives `{:piece_complete, pid, index}` after a verified write
  (`pid` is the reporting worker, so the coordinator attributes bytes
  exactly even with endgame duplicates),
  `{:block_progress, index}` on the first accepted block, every
  #{@progress_every}th after, and whenever a block arrives long after
  the previous report, and `{:availability,
  worker_pid, set}` whenever the peer's known pieces grow (bitfield or
  `Have`). The coordinator consumes these; the worker never blocks on
  them.

  A raw `{:cancel_piece, index}` message (sent with `send/2`, not a
  GenServer call, so it lands while the worker is mid-piece) cancels
  every outstanding request on the wire with `Cancel` messages and stops
  normally — the piece was already verified elsewhere. Stale indices
  are ignored.
  """
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  # Temporary: crashed workers are never restarted here; the coordinator
  # requeues the piece and reassigns within its own failure budgets.
  def child_spec(opts) do
    %{id: __MODULE__, start: {__MODULE__, :start_link, [opts]}, restart: :temporary}
  end

  @impl true
  def init(opts) do
    case Keyword.get(opts, :transport, :tcp) do
      transport when transport in [:tcp, :utp] -> init_validated(opts, transport)
      _other -> {:stop, :invalid_transport}
    end
  end

  defp init_validated(opts, transport) do
    {default_network, default_sock} = Transport.pair(transport)

    state = %{
      peer: Keyword.fetch!(opts, :peer),
      info_hash: Keyword.fetch!(opts, :info_hash),
      peer_id: Keyword.fetch!(opts, :peer_id),
      info: Keyword.fetch!(opts, :info),
      piece_index: Keyword.fetch!(opts, :piece_index),
      piece_hash: Keyword.fetch!(opts, :piece_hash),
      base_dir: Keyword.fetch!(opts, :base_dir),
      transport: transport,
      network: Keyword.get(opts, :network, default_network),
      disk: Keyword.get(opts, :disk, TorrentClient.Disk),
      sock: Keyword.get(opts, :sock, default_sock),
      clock: Keyword.get(opts, :clock, TorrentClient.Clock),
      encryption: Keyword.get(opts, :encryption, :plaintext),
      crypto: nil,
      recv_timeout: Keyword.get(opts, :recv_timeout, @recv_timeout),
      max_inflight: Keyword.get(opts, :max_inflight, @max_inflight),
      piece_timeout: Keyword.get(opts, :piece_timeout, @piece_timeout),
      first_byte_timeout: Keyword.get(opts, :first_byte_timeout, @first_byte_timeout),
      pipeline: PeerPipeline.init(Keyword.get(opts, :max_inflight, @max_inflight)),
      progress_since: 0,
      last_progress_at: 0,
      progress_gap: Keyword.get(opts, :progress_gap_ms, @progress_gap_ms),
      finished: [],
      report_to: Keyword.get(opts, :report_to, nil),
      report_ref: monitor_report(Keyword.get(opts, :report_to, nil)),
      idle_timeout: Keyword.get(opts, :idle_timeout, @idle_timeout),
      idle_since: nil,
      idle_buf: <<>>,
      idle_gen: 0,
      stale: MapSet.new(),
      socket: nil,
      deadline_at: nil,
      served_at: nil,
      last_send_at: nil,
      peer_state: PeerState.init(),
      bitfield_seen: false,
      # The peer's BEP-10 extension map (name => their message id).
      # Ours is empty until an extension lands; the bus itself is
      # always on once the peer sets the handshake bit.
      ext_map: %{},
      our_extensions: our_extensions(opts),
      # Full metadata bytes when the session holds them (from the
      # .torrent or a fetch); advertised and served, never partial.
      metadata: Keyword.get(opts, :metadata),
      # BEP-6: negotiated by the handshake bit; gates the fast
      # messages below. The allowed set is the peer's offer to serve
      # these pieces even while choking us (fast-start).
      fast: false,
      allowed: MapSet.new(),
      # Extension routing lives in serve_ext/idle_ext; extract a
      # PeerExtensions router once a third ext-id behavior lands.
      blocks: [],
      inflight: [],
      received: %{}
    }

    if state.encryption in [:plaintext, :prefer_mse, :require_mse] do
      case Torrent.piece_span(state.info, state.piece_index) do
        {:ok, {_offset, size}} ->
          {:ok, %{state | blocks: split_blocks(size)}, {:continue, :connect}}

        {:error, _} ->
          {:stop, :invalid_piece}
      end
    else
      {:stop, :invalid_encryption}
    end
  end

  # Persistent connection: assignments arrive while idle on the open
  # socket. Busy workers ignore them (the coordinator never double-books,
  # so one is a bug, not a queue). Idle cancels are stale endgame echoes.
  # The catch-all keeps the loop tolerant: unknown casts must not crash
  # a connection holding verified-adjacent progress.
  @impl true
  def handle_info({:assign_piece, index, hash}, %{piece_index: nil} = state) do
    ack(state.report_to, {:assign_accepted, self(), index})

    case Torrent.piece_span(state.info, index) do
      {:ok, {_offset, size}} ->
        now = state.clock.monotonic_ms()

        serve(%{
          state
          | piece_index: index,
            piece_hash: hash,
            blocks: split_blocks(size),
            inflight: [],
            received: %{},
            progress_since: 0,
            last_progress_at: now,
            pipeline: %{state.pipeline | received_count: 0},
            served_at: now,
            deadline_at: now + state.piece_timeout,
            last_send_at: now,
            idle_since: nil,
            idle_gen: state.idle_gen + 1
        })

      {:error, _} ->
        {:stop, :invalid_piece, state}
    end
  end

  def handle_info({:assign_piece, _index, _hash}, state) do
    Logger.debug("PeerWorker ignoring assignment while busy")
    {:noreply, state}
  end

  def handle_info({:cancel_piece, _index}, %{piece_index: nil} = state) do
    {:noreply, state}
  end

  # Idle connections still read: a Have arriving mid-idle updates
  # availability (clearing misses) instead of rotting in TCP buffers.
  # The generation kills duplicate poll chains: only the latest idle
  # period reschedules, so rapid complete/assign cycles cannot stack
  # one poll loop per piece.
  def handle_info({:idle_poll, gen}, %{piece_index: nil, idle_gen: gen} = state) do
    if state.clock.monotonic_ms() - state.idle_since >= state.idle_timeout do
      {:stop, :normal, state}
    else
      case poll_once(state) do
        {:continue, state} -> {:noreply, schedule_idle_poll(state)}
        {:stop, reason, state} -> {:stop, reason, state}
      end
    end
  end

  def handle_info({:idle_poll, _gen}, state) do
    {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{report_ref: ref} = state) do
    {:stop, :normal, state}
  end

  def handle_info(_message, state) do
    {:noreply, state}
  end

  defp ack(nil, _message), do: :ok
  defp ack(pid, message), do: send(pid, message)

  # The coordinator owns retry policy, so a worker never outlives it:
  # when the owner goes away the connection closes instead of idling
  # against a dead report address (the late-connecting endgame loser
  # would otherwise hold its socket open forever).
  defp monitor_report(nil), do: nil
  defp monitor_report(pid) when is_pid(pid), do: Process.monitor(pid)

  defp schedule_idle_poll(state) do
    Process.send_after(self(), {:idle_poll, state.idle_gen}, @idle_poll_ms)
    state
  end

  # One non-blocking pump of buffered wire bytes: read whatever is
  # available without waiting, split complete frames, and fold posture
  # messages into availability. Data messages are dropped — nothing was
  # requested (an endgame-raced Piece may still be in flight) — and
  # malformed bytes stop fail-closed.
  defp poll_once(state) do
    case idle_recv(state) do
      {:ok, data, state} -> consume_idle(%{state | idle_buf: state.idle_buf <> data})
      {:error, :timeout} -> {:continue, state}
      {:error, reason} -> {:stop, reason, state}
    end
  end

  defp idle_recv(state) do
    case state.sock.recv(state.socket, 0, 0) do
      {:ok, data} -> decrypt(data, state)
      {:error, reason} -> {:error, reason}
    end
  end

  defp consume_idle(%{idle_buf: buf} = state) when byte_size(buf) < 4 do
    {:continue, state}
  end

  defp consume_idle(%{idle_buf: buf} = state) do
    <<frame_len::32-big, _::binary>> = buf

    # A declared length beyond anything this torrent can carry is a
    # memory-exhaustion probe — checked before the completeness
    # branch so a complete oversize frame can't slip through to the
    # decoder and be retained either.
    if frame_len > max_frame_len(state) do
      {:stop, :oversize_frame, state}
    else
      consume_sized(state, buf, frame_len)
    end
  end

  defp consume_sized(state, buf, 0) do
    <<_::32, rest::binary>> = buf
    consume_idle(%{state | idle_buf: rest})
  end

  defp consume_sized(%{idle_buf: buf} = state, _buf, frame_len)
       when byte_size(buf) < 4 + frame_len do
    {:continue, state}
  end

  defp consume_sized(state, buf, frame_len) do
    {frame, rest} = :erlang.split_binary(buf, 4 + frame_len)

    case PeerMessage.decode(frame) do
      {:ok, message, _} -> idle_dispatch(%{state | idle_buf: rest}, message)
      {:error, reason} -> {:stop, reason, state}
    end
  end

  defp idle_dispatch(state, %KeepAlive{}), do: consume_idle(state)
  defp idle_dispatch(state, %Piece{}), do: consume_idle(state)
  defp idle_dispatch(state, %Request{}), do: consume_idle(state)
  defp idle_dispatch(state, %Cancel{}), do: consume_idle(state)
  defp idle_dispatch(state, %Extended{} = message), do: idle_ext(state, message)
  defp idle_dispatch(state, message) when is_fast_message(message), do: idle_fast(state, message)

  defp idle_dispatch(state, message) do
    case PeerState.handle(state.peer_state, message) do
      {:ok, peer_state} ->
        state = track(%{state | peer_state: peer_state}, message)
        report_availability(state, message)
        consume_idle(state)

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  @impl true
  def handle_continue(:connect, state) do
    case connect_and_greet(state) do
      {:ok, state} ->
        now = state.clock.monotonic_ms()

        serve(%{
          state
          | deadline_at: now + state.piece_timeout,
            served_at: now,
            last_send_at: now
        })

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  defp connect_and_greet(state) do
    case connect(state) do
      {:ok, socket} -> greet_connected(state, socket)
      {:error, _} = err -> err
    end
  end

  defp greet_connected(state, socket) do
    case greet(%{state | socket: socket}, state.encryption) do
      {:ok, _} = ok ->
        ok

      {:error, {:mse_failed, _}} when state.encryption == :prefer_mse ->
        # The optimistic MSE bytes desynchronize this stream, so the
        # fallback needs a fresh connection, not a re-read. The failed
        # socket is always released here — ports and pids alike — or a
        # pid-backed (uTP) first dial leaks behind the retry.
        state.sock.close(socket)

        with {:ok, retry} <- connect(state),
             {:ok, _} = ok <- greet(%{state | socket: retry, crypto: nil}, :plaintext) do
          ok
        end

      {:error, _} = err ->
        err
    end
  end

  defp connect(state) do
    case state.network.connect(state.peer) do
      {:ok, socket} -> {:ok, socket}
      {:error, reason} -> {:error, {:connect_failed, reason}}
    end
  end

  # The socket dies with the worker, but an explicit close keeps restarts
  # from stacking duplicate connections on the crash path. uTP sockets
  # are pids, closed through the same seam.
  @impl true
  def terminate(_reason, %{socket: socket, sock: sock}) when is_port(socket),
    do: sock.close(socket)

  def terminate(_reason, %{socket: socket, sock: sock}) when is_pid(socket) do
    sock.close(socket)
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  def terminate(_reason, _state), do: :ok

  defp split_blocks(size) do
    for begin <- Range.new(0, size - 1, @block_size) do
      {begin, min(@block_size, size - begin)}
    end
  end

  defp greet(state, :plaintext), do: greet_plaintext(state)
  defp greet(state, :prefer_mse), do: greet_mse(state)
  defp greet(state, :require_mse), do: greet_mse(state)

  # Full BEP-3 greeting: send our handshake, read theirs (exactly 68 bytes,
  # so a co-segmented bitfield stays buffered), fail closed on mismatch,
  # then announce interest and unchoke the peer.
  defp greet_plaintext(state) do
    out = Handshake.init(state.info_hash, state.peer_id) |> Handshake.serialize()

    with {:ok, state} <- send_bytes(state, out) do
      arm_peer(state)
    end
  end

  # MSE/PE initiator: DH hello, then the encrypted step 3 carrying our BT
  # handshake as IA, then the peer's handshake off the negotiated stream.
  # Every failure wraps as {:mse_failed, reason} so :prefer_mse can tell
  # a dead encryption attempt from a dead peer; the armed greeting inside
  # passes its own errors through unwrapped (it is the with-body, not a step).
  defp greet_mse(state) do
    priv = MSE.generate_private()
    hello = MSE.public_key(priv) <> MSE.random_pad()

    with {:ok, state} <- send_bytes(state, hello),
         {:ok, yb, state} <- recv_exact(state, 96, state.recv_timeout),
         {:ok, secret} <- MSE.shared_secret(yb, priv),
         {:ok, state} <- mse_negotiate(state, secret) do
      arm_peer(state)
    else
      {:error, reason} -> {:error, {:mse_failed, reason}}
    end
  end

  defp mse_negotiate(state, secret) do
    info_hash = state.info_hash
    ia = Handshake.init(info_hash, state.peer_id) |> Handshake.serialize()
    step3 = MSE.build_step3(secret, info_hash, ia)

    with {:ok, state} <- send_bytes(state, step3),
         {:ok, recv_stream, state} <- mse_read_select(state, secret, info_hash, <<>>) do
      # The payload stream continues the step-3 stream: fast-forward past
      # its encrypted bytes (everything after the plaintext req1 + proof).
      send_stream =
        MSE.rc4_skip(MSE.stream_key(secret, info_hash, :initiator), byte_size(step3) - 40)

      {:ok, %{state | crypto: %{send: send_stream, recv: recv_stream}}}
    end
  end

  # The peer's PadB junk has unknown length, so the VC resync reads one
  # byte at a time: the only granularity with no overshoot, which keeps
  # later stream bytes in the socket instead of a readahead buffer. Only
  # windows touching the new byte can match (older ones already missed),
  # so each step scans just the last 15 bytes.
  defp mse_read_select(state, secret, skey, buf) do
    case scan_new_vc(buf, secret, skey) do
      {:ok, offset} -> mse_read_rest(state, secret, skey, buf, offset)
      {:error, :vc_not_found} -> mse_read_more(state, secret, skey, buf)
    end
  end

  defp mse_read_more(state, secret, skey, buf) do
    if byte_size(buf) > 630 do
      {:error, :vc_not_found}
    else
      case recv_exact(state, 1, state.recv_timeout) do
        {:ok, byte, state} -> mse_read_select(state, secret, skey, buf <> byte)
        {:error, _} = err -> err
      end
    end
  end

  defp scan_new_vc(buf, secret, skey) do
    len = byte_size(buf)
    from = max(len - 15, 0)
    tail = binary_part(buf, from, len - from)

    case MSE.scan_for_vc(tail, secret, skey) do
      {:ok, rel} -> {:ok, from + rel}
      {:error, _} = err -> err
    end
  end

  defp mse_read_rest(state, secret, skey, buf, offset) do
    key = MSE.stream_key(secret, skey, :responder)

    with {:ok, buf, state} <- recv_more(state, buf, offset + 14),
         # Peek, not consume: the stream parse below replays these exact
         # bytes so keystream positions match the peer's continuous stream.
         <<_vc::64, _select::32-big, len_d::16-big>> =
           MSE.rc4_oneshot(key, binary_part(buf, offset, 14)),
         total = offset + 14 + len_d,
         {:ok, buf, state} <- recv_more(state, buf, total),
         stream = MSE.rc4_new(key),
         cipher = binary_part(buf, offset, total - offset),
         {:ok, :rc4, recv_stream} <- MSE.parse_step4_stream(stream, cipher) do
      {:ok, recv_stream, state}
    end
  end

  defp recv_more(state, buf, want) when byte_size(buf) >= want, do: {:ok, buf, state}

  defp recv_more(state, buf, want) do
    case recv_exact(state, want - byte_size(buf), state.recv_timeout) do
      {:ok, data, state} -> recv_more(state, buf <> data, want)
      {:error, _} = err -> err
    end
  end

  # BEP-10: our ext handshake follows the standard one to supporting
  # peers, before any piece traffic. The peer's own handshake may
  # arrive before or after ours; both orders merge the same way.
  # BEP-6 fast is negotiated by the handshake bit alongside it.
  defp arm_peer(state) do
    info_hash = state.info_hash

    with {:ok, bytes, state} <- recv_exact(state, @handshake_size, state.recv_timeout),
         {:ok, %Handshake{info_hash: ^info_hash} = peer_hs} <- safe_deserialize(bytes),
         {:ok, state} <- send_message(state, %Interested{}),
         {:ok, state} <- send_message(state, %Unchoke{}),
         {:ok, state} <- maybe_send_ext(state, peer_hs),
         {:ok, state} <- send_allowed_fast(state, peer_hs) do
      {:ok, %{state | fast: Handshake.supports_fast?(peer_hs)}}
    else
      {:ok, %Handshake{}} -> {:error, :info_hash_mismatch}
      {:error, reason} -> {:error, reason}
    end
  end

  defp safe_deserialize(bytes) do
    Handshake.deserialize(bytes)
  rescue
    _ -> {:error, :bad_handshake}
  end

  defp maybe_send_ext(state, peer_hs) do
    if Handshake.supports_extensions?(peer_hs) do
      {:ok, payload} = Extension.encode_handshake(state.our_extensions)
      send_message(state, %Extended{ext_id: @ext_handshake_id, payload: payload})
    else
      {:ok, state}
    end
  end

  # BEP-6: offer starting peers their allowed-fast set right after the
  # handshake, while choked or not. Needs our piece count, which the
  # assigned info always carries.
  defp send_allowed_fast(state, peer_hs) do
    if Handshake.supports_fast?(peer_hs) do
      with {:ok, count} <- Torrent.piece_count(state.info) do
        send_allowed_set(state, FastSet.generate(state.peer.ip_tuple, state.info_hash, count))
      end
    else
      {:ok, state}
    end
  end

  defp send_allowed_set(state, []), do: {:ok, state}

  defp send_allowed_set(state, [index | rest]) do
    case send_message(state, %AllowedFast{index: index}) do
      {:ok, state} -> send_allowed_set(state, rest)
      {:error, _} = err -> err
    end
  end

  # All worker-sent messages are statically valid (block splits cap
  # request lengths), so encoding cannot fail: the match is an assertion.
  # Bytes leave through the RC4 stream once MSE negotiated it.
  defp send_message(state, message) do
    {:ok, bytes} = PeerMessage.encode(message)
    send_bytes(state, bytes)
  end

  defp send_bytes(state, bytes) do
    case tcp_send(state.sock, state.socket, bytes, state.crypto) do
      {:ok, crypto} -> {:ok, %{state | crypto: crypto}}
      {:error, reason} -> {:error, reason}
    end
  end

  # Loop: finish when every block is in, give up at the deadline, stop
  # normally when a seen bitfield proves the peer lacks our piece, else
  # fill the pipeline and wait for answers. The cancel drain runs first
  # so an endgame loser stops even while blocks are still arriving: the
  # non-{:cont, _} passthrough keeps every callback return valid. The
  # owner DOWN drains here too, so a worker whose coordinator died
  # mid-piece stops at the next loop turn instead of serving the void.
  defp serve(state) do
    with {:cont, state} <- drain_cancel(state) do
      cond do
        complete?(state) -> verify_and_write(state)
        first_byte_due?(state) -> give_up(state)
        deadline_exceeded?(state) -> give_up(state)
        known_missing?(state) -> miss_and_idle(state)
        true -> fill_pipeline(state)
      end
    end
  end

  # Non-blocking poll: the worker lives inside one handle_continue, so
  # GenServer casts would only run after the piece finishes. Raw sends
  # are picked up here, once per loop iteration (keepalives keep a
  # stalled peer iterating).
  defp drain_cancel(state) do
    ref = state.report_ref

    receive do
      {:cancel_piece, index} -> cancel_inflight(state, index)
      {:DOWN, ^ref, :process, _pid, _reason} when not is_nil(ref) -> {:stop, :normal, state}
    after
      0 -> {:cont, state}
    end
  end

  defp cancel_inflight(%{piece_index: piece} = state, piece) do
    # The crypto stream advances per send, so the state threads through.
    Enum.reduce_while(state.inflight, {:ok, state}, fn {begin, length}, {:ok, state} ->
      case send_message(state, %Cancel{
             index: state.piece_index,
             begin: begin,
             length: length
           }) do
        {:ok, state} -> {:cont, {:ok, state}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, state} -> {:stop, :normal, state}
      {:error, reason} -> {:stop, reason, state}
    end
  end

  defp cancel_inflight(state, _stale_index), do: {:cont, state}

  defp deadline_exceeded?(state) do
    state.clock.monotonic_ms() >= state.deadline_at
  end

  defp known_missing?(state) do
    state.bitfield_seen and state.inflight == [] and next_block(state) != nil and
      state.piece_index not in PeerState.available_indices(state.peer_state)
  end

  # A seen bitfield proving the peer lacks this piece is a routing fact,
  # not a connection failure: publish the miss and idle on the open
  # socket for the next assignment instead of burning a handshake.
  defp miss_and_idle(state) do
    report(state, {:piece_missing, self(), state.piece_index})
    become_idle(state)
  end

  # The connection outlives the piece: keep bitfield, pipeline EWMA,
  # choke posture, and any buffered-but-unparsed wire bytes (a poll may
  # have read half a frame), drop per-piece assembly, and poll posture
  # messages while idle so Haves never go stale. The poll re-arms
  # itself; the deadline closes connections the swarm abandoned.
  # Stale answers from timed-out requests stay remembered for the last
  # two finished pieces in completion order: rarest-first rarely
  # finishes sequentially, so index arithmetic would drop a still-
  # expected key. Anything older fails closed.
  defp become_idle(state) do
    finished = [state.piece_index | state.finished] |> Enum.take(2)

    state = %{
      state
      | piece_index: nil,
        piece_hash: nil,
        blocks: [],
        inflight: [],
        received: %{},
        deadline_at: nil,
        idle_since: state.clock.monotonic_ms(),
        idle_gen: state.idle_gen + 1,
        finished: finished,
        stale: MapSet.filter(state.stale, fn {index, _begin, _length} -> index in finished end)
    }

    {:noreply, schedule_idle_poll(state)}
  end

  # Cleared requests may still be answered: their late responses arrive
  # as duplicates, so remember them for the stale check instead of
  # treating them as protocol errors when they land on a later piece.
  defp drop_inflight(%{inflight: []} = state), do: state

  defp drop_inflight(state) do
    keys =
      MapSet.new(state.inflight, fn {begin, length} -> {state.piece_index, begin, length} end)

    %{state | inflight: [], stale: MapSet.union(state.stale, keys)}
  end

  # Give up with the missing set published: the report lets the coordinator
  # requeue exactly these blocks for another worker.
  defp give_up(state) do
    missing =
      for {begin, length} <- state.blocks, not Map.has_key?(state.received, begin) do
        {begin, length}
      end

    case state.report_to do
      nil -> :ok
      pid -> send(pid, {:piece_timeout, state.piece_index, missing})
    end

    {:stop, {:piece_timeout, state.piece_index, missing}, state}
  end

  defp complete?(state) do
    Enum.sum(Enum.map(state.received, fn {_begin, block} -> byte_size(block) end)) ==
      piece_size(state) and piece_size(state) > 0
  end

  defp piece_size(state) do
    Enum.sum(Enum.map(state.blocks, fn {_begin, length} -> length end))
  end

  defp sendable?(state) do
    (not state.peer_state.peer_choking or allowed_piece?(state)) and
      length(state.inflight) < state.pipeline.depth and next_block(state) != nil and
      peer_may_have?(state)
  end

  # BEP-6 fast-start: the peer serves these pieces even while choking.
  defp allowed_piece?(%{fast: true, allowed: allowed, piece_index: index}),
    do: MapSet.member?(allowed, index)

  defp allowed_piece?(_state), do: false

  defp peer_may_have?(state) do
    not state.bitfield_seen or
      state.piece_index in PeerState.available_indices(state.peer_state)
  end

  defp next_block(state) do
    Enum.find(state.blocks, fn {begin, _length} ->
      not Map.has_key?(state.received, begin) and List.keyfind(state.inflight, begin, 0) == nil
    end)
  end

  # Send while the peer may have more for us and the pipeline has room,
  # then wait for answers. A send failure stops fail-closed.
  defp fill_pipeline(state) do
    if sendable?(state) do
      {begin, length} = next_block(state)
      request = %Request{index: state.piece_index, begin: begin, length: length}

      case send_message(state, request) do
        {:ok, state} ->
          fill_pipeline(%{
            state
            | inflight: [{begin, length} | state.inflight],
              last_send_at: state.clock.monotonic_ms()
          })

        {:error, reason} ->
          {:stop, reason, state}
      end
    else
      await_message(state)
    end
  end

  defp await_message(state) do
    case recv_message(state) do
      {:ok, message, state} ->
        dispatch(state, message)

      {:error, :mid_frame_timeout} ->
        give_up(state)

      {:error, :peer_timeout} ->
        cond do
          deadline_exceeded?(state) ->
            give_up(state)

          state.pipeline.consecutive_timeouts + 1 >= @max_consecutive_timeouts ->
            # A timeout mid-frame leaves the stream desynchronized, so
            # sustained silence can never complete: give up and let a
            # fresh connection retry instead of spinning to the deadline.
            give_up(%{state | pipeline: PeerPipeline.note_timeout(state.pipeline)})

          true ->
            # Congestion signal, not death: halve the depth, drop the
            # unanswered batch for re-request, and keep serving. Poison
            # peers (zero bytes) trip the first-byte deadline instead.
            pipeline = PeerPipeline.note_timeout(state.pipeline)
            serve(drop_inflight(%{state | pipeline: pipeline}))
        end

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  # Peer postures evolve the shared PeerState; requests for our bytes are
  # ignored (kog.8 never serves uploads); pieces assemble below.
  defp dispatch(state, %Piece{} = message), do: handle_piece(state, message)
  defp dispatch(state, %Request{}), do: serve(state)
  defp dispatch(state, %Cancel{}), do: serve(state)
  defp dispatch(state, %KeepAlive{}), do: serve(state)
  # BEP-10 lives outside the posture machine: a handshake merges the
  # peer's map, any other extension id is ignored, and neither disturbs
  # the piece in flight. Unknown ids must not reach PeerState, which
  # fails closed on structs outside BEP-3.
  defp dispatch(state, %Extended{} = message), do: serve_ext(state, message)
  defp dispatch(state, message) when is_fast_message(message), do: serve_fast(state, message)
  defp dispatch(state, message), do: handle_posture(track(state, message), message)

  defp track(state, %Bitfield{}), do: %{state | bitfield_seen: true}
  defp track(state, %Have{}), do: %{state | bitfield_seen: true}
  defp track(state, _message), do: state

  defp track_ext(state, %Extended{ext_id: @ext_handshake_id, payload: payload}) do
    {:ok, peer_map} = Extension.decode_handshake(payload)
    %{state | ext_map: merge_ext(state.ext_map, peer_map)}
  end

  # Extension traffic routes by id. ids are per-sender namespaces:
  # incoming requests ride the id WE advertised, replies go out on
  # the peer's. Anything else is ignored (ffa.7 contract).
  defp serve_ext(state, %Extended{ext_id: id, payload: payload} = message) do
    cond do
      id == @ext_handshake_id -> serve(track_ext(state, message))
      id == @our_ut_metadata_id -> serve_metadata(state, payload)
      true -> serve(state)
    end
  end

  defp idle_ext(state, %Extended{ext_id: id, payload: payload} = message) do
    cond do
      id == @ext_handshake_id -> consume_idle(track_ext(state, message))
      id == @our_ut_metadata_id -> idle_metadata(state, payload)
      true -> consume_idle(state)
    end
  end

  defp metadata_id(state), do: Map.get(state.ext_map, "ut_metadata")

  defp our_extensions(opts) do
    if is_binary(Keyword.get(opts, :metadata)) do
      %{"ut_metadata" => @our_ut_metadata_id}
    else
      %{}
    end
  end

  # Serve what we hold, whole: a request names a grid piece of the
  # full bytes. Anything else (or nothing held) is dropped, never
  # fatal — the requester moves on to another peer.
  defp serve_metadata(%{metadata: metadata} = state, payload) when is_binary(metadata) do
    case Metadata.parse(payload) do
      {:request, piece} -> serve_metadata_piece(state, piece)
      _other -> serve(state)
    end
  end

  defp serve_metadata(state, _payload), do: serve(state)

  defp idle_metadata(%{metadata: metadata} = state, payload) when is_binary(metadata) do
    case Metadata.parse(payload) do
      {:request, piece} -> idle_metadata_piece(state, piece)
      _other -> consume_idle(state)
    end
  end

  defp idle_metadata(state, _payload), do: consume_idle(state)

  defp serve_metadata_piece(state, piece) do
    case metadata_reply(state, piece) do
      {:ok, state} -> serve(state)
      {:error, reason} -> {:stop, reason, state}
    end
  end

  defp idle_metadata_piece(state, piece) do
    case metadata_reply(state, piece) do
      {:ok, state} -> consume_idle(state)
      {:error, reason} -> {:stop, reason, state}
    end
  end

  # Replies ride the peer's advertised id; without one there is no
  # address to answer on, so the request is dropped.
  defp metadata_reply(state, piece) do
    with id when is_integer(id) <- metadata_id(state),
         {:ok, bytes} <- metadata_slice(state.metadata, piece) do
      send_message(state, %Extended{
        ext_id: id,
        payload: Metadata.data(piece, byte_size(state.metadata), bytes)
      })
    else
      nil -> {:ok, state}
      {:error, _} -> {:ok, state}
    end
  end

  defp metadata_slice(metadata, piece) do
    first = piece * Metadata.piece_size()
    total = byte_size(metadata)

    if first < total do
      {:ok, binary_part(metadata, first, min(Metadata.piece_size(), total - first))}
    else
      {:error, :past_end}
    end
  end

  # BEP-6 posture arrives compressed and expands to the BEP-3
  # message it means, so the whole existing path (track, posture,
  # report) applies unchanged. Without a negotiated fast bit these
  # are protocol violations.
  defp serve_fast(%{fast: false} = state, _message), do: {:stop, :fast_disabled, state}
  defp serve_fast(state, %HaveAll{} = message), do: serve_expanded(state, message)
  defp serve_fast(state, %HaveNone{}), do: dispatch(state, %Bitfield{bits: <<>>})
  defp serve_fast(state, %Suggest{index: index}), do: dispatch(state, %Have{index: index})
  defp serve_fast(state, %Reject{} = message), do: handle_reject(state, message)

  defp serve_fast(state, %AllowedFast{index: index}) do
    serve(%{state | allowed: MapSet.put(state.allowed, index)})
  end

  defp serve_expanded(state, %HaveAll{}) do
    case Torrent.piece_count(state.info) do
      {:ok, count} -> dispatch(state, %Bitfield{bits: full_bits(count)})
      {:error, reason} -> {:stop, reason, state}
    end
  end

  defp full_bits(count) do
    bytes = div(count + 7, 8)
    value = Bitwise.bsl(1, count) - 1
    <<value::size(count), 0::size(8 * bytes - count)>>
  end

  defp idle_fast(%{fast: false} = state, _message), do: {:stop, :fast_disabled, state}
  defp idle_fast(state, %HaveAll{} = message), do: idle_expanded(state, message)
  defp idle_fast(state, %HaveNone{}), do: idle_dispatch(state, %Bitfield{bits: <<>>})
  defp idle_fast(state, %Suggest{index: index}), do: idle_dispatch(state, %Have{index: index})

  # A late reject answers nothing pending: drop it like a late piece.
  defp idle_fast(state, %Reject{}), do: consume_idle(state)

  defp idle_fast(state, %AllowedFast{index: index}) do
    consume_idle(%{state | allowed: MapSet.put(state.allowed, index)})
  end

  defp idle_expanded(state, %HaveAll{}) do
    case Torrent.piece_count(state.info) do
      {:ok, count} -> idle_dispatch(state, %Bitfield{bits: full_bits(count)})
      {:error, reason} -> {:stop, reason, state}
    end
  end

  # A reject kills one pending request: drop it so the pipeline
  # re-requests (possibly from a healthier peer after give-up).
  # Anything not actually inflight is a protocol violation. The
  # fast gate already ran in serve_fast, so none is needed here.
  defp handle_reject(state, %Reject{index: index, begin: begin, length: length}) do
    if index == state.piece_index and List.keyfind(state.inflight, begin, 0) == {begin, length} do
      serve(%{state | inflight: List.keydelete(state.inflight, begin, 0)})
    else
      {:stop, :unexpected_reject, state}
    end
  end

  # Later handshakes merge additively; a zero id disables the extension.
  defp merge_ext(known, incoming) do
    known
    |> Map.merge(incoming)
    |> Map.reject(fn {_name, id} -> id == 0 end)
  end

  defp handle_posture(state, message) do
    case PeerState.handle(state.peer_state, message) do
      {:ok, peer_state} ->
        # Only a choke→unchoke transition re-arms the pipeline: the peer
        # drops our requests across a choke, but a redundant unchoke must
        # not discard outstanding requests — their answers would arrive
        # as unexpected blocks, fatal to the next piece on a persistent
        # connection. The same transition gates fresh patience, so
        # unchoke spam cannot stall the deadline forever.
        transitioned = match?(%Unchoke{}, message) and state.peer_state.peer_choking
        state = %{state | peer_state: peer_state}
        state = if transitioned, do: drop_inflight(state), else: state
        state = if transitioned, do: fresh_window(state), else: state
        report_availability(state, message)
        serve(state)

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  defp fresh_window(state) do
    now = state.clock.monotonic_ms()
    %{state | served_at: now, deadline_at: now + state.piece_timeout}
  end

  # The coordinator plans rarest-first from these; only bitfield and
  # Have grow the known set, so only they report.
  defp report_availability(state, %Bitfield{}),
    do: report(state, {:availability, self(), PeerState.available_indices(state.peer_state)})

  defp report_availability(state, %Have{}),
    do: report(state, {:availability, self(), PeerState.available_indices(state.peer_state)})

  defp report_availability(_state, _message), do: :ok

  # Only the exact requested slice is accepted: a short or overlapping
  # block would poison the assembly and hang the worker on a sum that can
  # never complete, so anything off-plan is a protocol error stop.
  defp handle_piece(state, %Piece{index: index, begin: begin, block: block}) do
    cond do
      expected_block?(state, index, begin, block) ->
        now = state.clock.monotonic_ms()

        pipeline = PeerPipeline.note_received(state.pipeline, state.last_send_at, now)
        since = state.progress_since + 1

        state = %{
          state
          | received: Map.put(state.received, begin, block),
            pipeline: pipeline,
            progress_since: since
        }

        state =
          if since == 1 or rem(since, @progress_every) == 0 or
               now - state.last_progress_at >= state.progress_gap do
            report(state, {:block_progress, index})
            %{state | last_progress_at: now}
          else
            state
          end

        serve(%{state | inflight: List.keydelete(state.inflight, begin, 0)})

      stale_block?(state, index, begin, block) ->
        # Late answer to a timed-out request: requested, re-requested,
        # answered twice, the copies landing after the piece moved on.
        # Consume it so the stream stays framed, without credit. The
        # key stays: a second duplicate (double timeout) drops the same
        # way, and become_idle/1 bounds the set to the last two pieces.
        Logger.debug("Dropping late duplicate #{index}@#{begin}")
        serve(state)

      true ->
        Logger.debug(
          "Unexpected piece #{index}@#{begin}+#{byte_size(block)} for piece #{state.piece_index}"
        )

        {:stop, :unexpected_piece, state}
    end
  end

  defp expected_block?(state, index, begin, block) do
    index == state.piece_index and
      List.keyfind(state.blocks, begin, 0) == {begin, byte_size(block)} and
      Torrent.validate_block(state.info, index, begin, block) == :ok
  end

  defp stale_block?(state, index, begin, block) do
    MapSet.member?(state.stale, {index, begin, byte_size(block)}) and
      Torrent.validate_block(state.info, index, begin, block) == :ok
  end

  defp verify_and_write(state) do
    data = assemble(state)

    if Torrent.verify_hash?(data, state.piece_hash) do
      write_verified(state, data)
    else
      {:stop, :piece_mismatch, state}
    end
  end

  defp assemble(state) do
    state.received
    |> Enum.sort_by(fn {begin, _block} -> begin end)
    |> Enum.map_join("", &elem(&1, 1))
  end

  defp write_verified(state, data) do
    case state.disk.write_piece(state.base_dir, state.info, state.piece_index, data) do
      :ok ->
        Logger.debug("Piece #{state.piece_index} verified and written")
        report(state, {:piece_complete, self(), state.piece_index})
        become_idle(state)

      {:error, reason} ->
        {:stop, {:disk_error, reason}, state}
    end
  end

  # Best-effort upward reports: the coordinator may be gone, and the
  # worker must never block on it.
  defp report(%{report_to: nil}, _message), do: :ok
  defp report(%{report_to: pid}, message), do: send(pid, message)

  # Each receive is bounded by the nearer of the adaptive per-message
  # timeout (triple the observed block latency within floor and the
  # configured ceiling) and the remaining piece deadline, so a silent
  # peer trips the deadline instead of hanging on a full recv timeout.
  defp recv_budget(state) do
    recv_timeout = PeerPipeline.recv_timeout(state.pipeline, state.recv_timeout)
    min(recv_timeout, max(state.deadline_at - state.clock.monotonic_ms(), 0))
  end

  # Zero bytes within the first-byte budget is the poison shape: fail
  # the piece fast so the coordinator's failure budget skips the peer
  # in seconds instead of after full piece deadlines.
  defp first_byte_due?(state) do
    PeerPipeline.first_byte_due?(
      state.pipeline,
      state.served_at,
      state.clock.monotonic_ms(),
      state.first_byte_timeout
    )
  end

  defp recv_message(state) do
    with {:ok, <<length::32-big>>, state} <- recv_exact(state, 4, recv_budget(state)) do
      if length == 0 do
        {:ok, %KeepAlive{}, state}
      else
        recv_payload(state, length)
      end
    end
  end

  # Exact framing: payload holds precisely one message, so the decoded
  # rest is always empty and any error is fail-closed. A declared length
  # beyond anything this torrent can carry stops before buffering.
  defp recv_payload(state, length) do
    if length > max_frame_len(state) do
      {:error, :oversize_frame}
    else
      with {:ok, payload, state} <- recv_exact(state, length, recv_budget(state)),
           {:ok, message, _rest} <- PeerMessage.decode(<<length::32-big, payload::binary>>) do
        {:ok, message, state}
      else
        # A timeout here consumed the header but not the payload: the
        # stream is desynchronized, so retrying the frame would misparse
        # payload bytes as a header. Fail the piece fast and let a fresh
        # connection retry instead of spinning on a dead stream.
        {:error, :peer_timeout} -> {:error, :mid_frame_timeout}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  # Largest frame this torrent can legitimately carry, length prefix
  # excluded: a full-block Piece, or the whole bitfield.
  defp max_frame_len(state) do
    pieces =
      case Torrent.layout(state.info) do
        {:ok, entries} ->
          total = Enum.reduce(entries, 0, &(&1.length + &2))
          plen = Map.get(state.info, :"piece length", @block_size)
          div(total + plen - 1, plen)

        {:error, _} ->
          0
      end

    max(@piece_msg_overhead + @block_size, 1 + div(pieces + 7, 8))
  end

  # Buffered idle bytes are plaintext already (decrypted on poll); fresh
  # socket bytes still travel the stream. Exact framing holds either way,
  # and nothing buffered is ever decrypted twice.
  defp recv_exact(%{idle_buf: buf} = state, count, _timeout) when byte_size(buf) >= count do
    {data, rest} = :erlang.split_binary(buf, count)
    {:ok, data, %{state | idle_buf: rest}}
  end

  defp recv_exact(state, count, timeout) do
    need = count - byte_size(state.idle_buf)

    case state.sock.recv(state.socket, need, timeout) do
      {:ok, fresh} ->
        {:ok, plain, state} = decrypt(fresh, state)
        {:ok, state.idle_buf <> plain, %{state | idle_buf: <<>>}}

      {:error, :timeout} ->
        {:error, :peer_timeout}

      {:error, :closed} ->
        {:error, :peer_closed}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp decrypt(data, %{crypto: nil} = state), do: {:ok, data, state}

  defp decrypt(data, %{crypto: crypto} = state) do
    {recv_state, plain} = MSE.rc4_crypt(crypto.recv, data)
    {:ok, plain, %{state | crypto: %{crypto | recv: recv_state}}}
  end

  # A dead socket raises instead of answering: fail closed so the
  # supervisor restarts with a fresh connection.
  defp tcp_send(sock, socket, bytes, nil) do
    case sock.send(socket, bytes) do
      :ok -> {:ok, nil}
      {:error, reason} -> {:error, {:send_failed, reason}}
    end
  rescue
    _ -> {:error, {:send_failed, :badarg}}
  end

  defp tcp_send(sock, socket, bytes, crypto) do
    {send_state, cipher} = MSE.rc4_crypt(crypto.send, bytes)

    case sock.send(socket, cipher) do
      :ok -> {:ok, %{crypto | send: send_state}}
      {:error, reason} -> {:error, {:send_failed, reason}}
    end
  rescue
    _ -> {:error, {:send_failed, :badarg}}
  end
end
