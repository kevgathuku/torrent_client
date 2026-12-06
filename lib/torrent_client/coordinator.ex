defmodule TorrentClient.Coordinator do
  @moduledoc """
  Per-torrent download coordinator: owns all torrent state, assigns
  pieces to peer workers rarest-first, and watches for stalls.

  Workers are persistent per-peer `PeerWorker` processes owned by the
  sibling `PeerSupervisor`; they report upward (`:availability`,
  `:block_progress`, `:piece_complete`, `:piece_missing`,
  `:piece_timeout`) and never share state. One worker holds one
  connection across many pieces, idling between assignments, so the
  coordinator reuses idle workers holding the piece before dialing.
  The coordinator monitors every worker it starts:

  - `:piece_complete` marks the worker idle for reuse; `:piece_missing`
    records the miss, requeues, and idles the worker the same way.
    A `:normal` exit of a verified piece is the same done signal from
    a raced stop; `:normal` without verification means the peer lacks
    the piece, so it is recorded missing and the piece requeues.
  - Abnormal exits requeue the piece and count against the peer; past the
    failure budget the peer is skipped. Workers are temporary, so no
    orphans ever restart behind the coordinator: every live worker is
    coordinator-assigned.
  - Endgame (nothing unassigned, pieces still out) duplicates an in-flight
    piece onto an idle peer; the first completion cancels the losers, and
    the losers' `Cancel` messages go out on the wire via kog.4 codec.

  The watchdog fires when no block completes within the budget: workers
  are terminated and their pieces requeued for fresh dials. Past the stall
  budget the coordinator reports `{:download_stalled, info_hash, progress}`
  and stops `:normal`; with no workers and no assignable pieces left it
  reports `{:swarm_exhausted, info_hash, progress}` and stops `:normal`
  (`progress` is `%{verified: n, total: n}`). Terminal stops
  never restart (transient child, `:normal` exit), so the session above
  owns retry policy. On full verification it reports
  `{:torrent_complete, info_hash}` and stops `:normal`.

  Skipped peers (past the failure budget) are announced as
  `{:peer_skipped, {ip, port}}` reports.
  """

  use GenServer

  require Logger

  alias TorrentClient.{PeerWorker, PieceScheduler, Telemetry, Transport, WebseedWorker}

  # 50 persistent connections: handshakes happen once per peer, so the
  # cap bounds steady-state sockets, not per-piece dial bursts.
  @default_max_peers 50
  @default_idle_timeout 120_000
  # Headroom for the worker's additive-increase / multiplicative-decrease
  # pipeline: it starts at 5 and grows
  # toward this cap on links with bandwidth to spare (a 100ms-RTT peer
  # caps near 800KiB/s at depth 5, double that near depth 10).
  @default_max_inflight 16
  @default_watchdog_timeout 60_000
  @default_max_stalls 3
  @default_max_peer_failures 3
  @progress_gap_default_ms 1_000

  @doc """
  Start the coordinator. Required: `:info` (torrent info map),
  `:info_hash` (20-byte binary), `:piece_hashes` (list of 20-byte SHA1s,
  one per piece), `:base_dir`, `:peer_sup` (peer supervisor name or pid).
  Optional: `:peers` (static peer list), `:peer_id`, `:report_to`,
  `:verified` (already-verified piece indices, seeded from resume bytes
  and unioned with the resume file on init),
  `:refill_peers` (0-arity fun returning fresh `[%Peer{}]`; called once
  when the swarm exhausts before giving up for real), `:webseed_urls`
  (BEP-19 base URLs, last resort when no idle peer holds a piece; empty
  disables. A peer that failed without ever reporting availability yields
  to webseed — one optimistic dial each, then the working source wins),
  `:webseed_http` (default `TorrentClient.WebseedHttpClient`),
  `:max_peers`
  (default #{@default_max_peers} caps concurrent assignments — idle
  connections held for reuse past their piece don't count, so open
  sockets can briefly exceed it until `:idle_timeout`), `:max_inflight`, `:watchdog_timeout`
  ms, `:max_stalls`, `:max_peer_failures`, `:recv_timeout`/
  `:piece_timeout` ms and `:idle_timeout` ms passed to workers,
  `:encryption` (`:plaintext`,
  `:prefer_mse`, `:require_mse`) passed to workers, `:transport`
  (`:tcp` default, `:utp`) selecting the paired `:network`/`:sock`
  impls (explicit `:network`/`:sock` still win), effect seams
  (`:network`, `:disk`, `:sock`, `:clock`), `:name`.

  Every verified piece is published to `<base_dir>/.resume` (staged
  temp-file + rename) as it completes. `init` reseeds `:verified` by
  unioning the `:verified` opt with that file (identity-checked), so a
  crash-restarted incarnation resumes from published progress instead of
  clobbering the file with the set its first incarnation started with.
  """
  def start_link(opts) do
    case Keyword.get(opts, :name) do
      nil -> GenServer.start_link(__MODULE__, opts)
      name -> GenServer.start_link(__MODULE__, opts, name: name)
    end
  end

  @impl true
  def init(opts) do
    case validate_opts(opts) do
      :ok -> init_state(opts)
      {:error, reason} -> {:stop, reason}
    end
  end

  # Trust boundary for our own options: a non-positive peer cap would
  # silently stall forever (try_assign never fires, exhaustion never
  # triggers because assignment stays possible). Other numeric budgets
  # fail loudly on their own (timeouts, give-ups), so only this one
  # needs a guard.
  defp validate_opts(opts) do
    with :ok <- validate_max_peers(opts) do
      validate_transport(opts)
    end
  end

  defp validate_max_peers(opts) do
    case Keyword.get(opts, :max_peers, @default_max_peers) do
      n when is_integer(n) and n >= 1 -> :ok
      bad -> {:error, {:invalid_max_peers, bad}}
    end
  end

  defp validate_transport(opts) do
    case Keyword.get(opts, :transport, :tcp) do
      t when t in [:tcp, :utp] -> :ok
      bad -> {:error, {:invalid_transport, bad}}
    end
  end

  defp init_state(opts) do
    piece_hashes = Keyword.fetch!(opts, :piece_hashes)
    now = clock(opts).monotonic_ms()
    info = Keyword.fetch!(opts, :info)
    info_hash = Keyword.fetch!(opts, :info_hash)
    metadata = Keyword.get(opts, :metadata)
    base_dir = Keyword.fetch!(opts, :base_dir)
    disk = Keyword.get(opts, :disk, TorrentClient.Disk)
    transport = Keyword.get(opts, :transport, :tcp)

    # A crash-restarted coordinator is born with the start opts of its
    # first incarnation, whose `verified` predates everything it
    # published since. Merge the resume file so a restart resumes from
    # published progress and no later save can regress it. Neither
    # source is trusted blindly: the file may hold zeros from a
    # preallocation, bytes from another run, or bitrot, and a matching
    # resume would otherwise ship a corrupt "complete". Re-hash each
    # claimed piece and drop mismatches back to needed.
    verified =
      (Keyword.get(opts, :verified, []) ++
         TorrentClient.Disk.load_verified(disk, base_dir, %{
           info_hash: info_hash,
           total: length(piece_hashes),
           piece_length: piece_length(info)
         }))
      |> verify_against_disk(disk, base_dir, info, piece_hashes)

    {default_network, default_sock} = Transport.pair(transport)

    state = %{
      info: info,
      info_hash: info_hash,
      piece_hashes: piece_hashes,
      total: length(piece_hashes),
      base_dir: base_dir,
      peer_id: Keyword.get(opts, :peer_id, Utils.generate_peer_id()),
      peers: Keyword.get(opts, :peers, []),
      webseed_urls: Keyword.get(opts, :webseed_urls, []),
      webseed_http: Keyword.get(opts, :webseed_http, TorrentClient.WebseedHttpClient),
      max_peers: Keyword.get(opts, :max_peers, @default_max_peers),
      max_inflight: Keyword.get(opts, :max_inflight, @default_max_inflight),
      watchdog_timeout: Keyword.get(opts, :watchdog_timeout, @default_watchdog_timeout),
      max_stalls: Keyword.get(opts, :max_stalls, @default_max_stalls),
      max_peer_failures: Keyword.get(opts, :max_peer_failures, @default_max_peer_failures),
      recv_timeout: Keyword.get(opts, :recv_timeout, 10_000),
      piece_timeout: Keyword.get(opts, :piece_timeout, 30_000),
      idle_timeout: Keyword.get(opts, :idle_timeout, @default_idle_timeout),
      report_to: Keyword.get(opts, :report_to, nil),
      clock: Keyword.get(opts, :clock, TorrentClient.Clock),
      network: Keyword.get(opts, :network, default_network),
      disk: disk,
      sock: Keyword.get(opts, :sock, default_sock),
      encryption: Keyword.get(opts, :encryption, :plaintext),
      metadata: metadata,
      sup: Keyword.fetch!(opts, :peer_sup),
      refill_peers: Keyword.get(opts, :refill_peers, nil),
      refilled: false,
      download:
        piece_hashes
        |> length()
        |> DownloadState.init()
        |> DownloadState.restore(verified)
        |> DownloadState.note_progress(now),
      workers: %{},
      availability: %{},
      missing: %{},
      failures: %{},
      skipped: MapSet.new(),
      partial: %{},
      stall_count: 0
    }

    # A crashed predecessor strands workers under the sibling supervisor
    # (temporary children are never restarted, but neither are they
    # reaped): terminate everything we did not start before assigning,
    # so no orphan dials against our assignments. Best-effort: a dead
    # supervisor just means nothing to sweep.
    sweep_orphans(state)
    schedule_watchdog(state)
    state = try_assign(state)

    # A resume-seeded torrent may already hold every piece: init cannot
    # stop normally under a supervisor (failed-to-start), so finish on
    # the first message instead of idling with nothing left to assign.
    cond do
      DownloadState.complete?(state.download) ->
        send(self(), :finish_seeded)
        {:ok, state}

      swarm_exhausted?(state) ->
        Telemetry.emit([:torrent_client, :coordinator, :give_up], %{}, %{
          info_hash: state.info_hash,
          reason: :swarm_exhausted
        })

        report(state, :swarm_exhausted)
        {:stop, :swarm_exhausted}

      true ->
        {:ok, state}
    end
  end

  @impl true
  def terminate(:normal, _state), do: :ok

  # Abnormal exit strands live workers under the sibling supervisor with
  # a dead report_to: stop what we started (best-effort) so the next
  # incarnation's sweep has less to reap. Normal stops keep their hands
  # off — losers need their Cancel on the wire.
  def terminate(_reason, state) do
    for pid <- Map.keys(state.workers) do
      stop_worker(state, pid)
    end

    :ok
  end

  # Best-effort orphan sweep for coordinator (re)starts: with temporary
  # children the supervisor never restarts, so anything alive under the
  # sibling supervisor is a stranger's — including when terminate/2
  # could not run. Never raises: a dead supervisor just means nothing
  # to sweep.
  defp sweep_orphans(state) do
    try do
      for {_, pid, _, _} <- DynamicSupervisor.which_children(state.sup),
          is_pid(pid) do
        DynamicSupervisor.terminate_child(state.sup, pid)
      end
    catch
      _, _ -> :ok
    end

    :ok
  end

  # -- worker reports ------------------------------------------------------

  @impl true
  def handle_info({:availability, pid, available}, state) do
    state =
      case Map.fetch(state.workers, pid) do
        {:ok, %{peer: peer}} ->
          key = peer_key(peer)
          # A peer that gains pieces (Have) stops missing them: drop
          # covered indices so the piece becomes assignable again.
          missing =
            Map.update(state.missing, key, MapSet.new(), &MapSet.difference(&1, available))

          %{
            state
            | availability: Map.put(state.availability, key, available),
              missing: missing
          }

        :error ->
          state
      end

    {:noreply, try_assign(state)}
  end

  def handle_info({:block_progress, _index}, state) do
    {:noreply, note_progress(state)}
  end

  # The worker acknowledges the reuse before serving: until the ack
  # lands, an idle-timeout death is a quiet drop, not a failure.
  def handle_info({:assign_accepted, pid, index}, state) do
    case Map.fetch(state.workers, pid) do
      {:ok, %{index: ^index} = entry} ->
        {:noreply, %{state | workers: Map.put(state.workers, pid, %{entry | accepted: true})}}

      _ ->
        {:noreply, state}
    end
  end

  # Routing fact, not connection failure: the worker idled itself, so
  # keep the connection (monitor ref included) and record the miss
  # for future selections.
  def handle_info({:piece_missing, pid, index}, state) do
    case Map.fetch(state.workers, pid) do
      {:ok, %{peer: peer, assigned_at: assigned_at} = entry} ->
        emit_failed(state, peer, index, :missing, assigned_at)
        download = DownloadState.requeue(state.download, index)
        missing = record_missing(state.missing, peer, index)
        workers = Map.put(state.workers, pid, %{entry | index: nil})
        finish_or_exhaust(%{state | download: download, missing: missing, workers: workers})

      :error ->
        {:noreply, state}
    end
  end

  # The reporter pid attributes the bytes: endgame duplicates mean
  # several workers can hold one index, and only the reporter did this
  # verify. Unknown pids are supervisor-restarted orphans — their bytes
  # still count, but there is no assignment to attribute them to.
  def handle_info({:piece_complete, pid, index}, state) do
    state =
      case Map.fetch(state.workers, pid) do
        {:ok, %{peer: peer, assigned_at: assigned_at}} ->
          emit_complete(state, peer, index, assigned_at)

          state
          |> complete_piece(index)
          |> forget_failure(peer)
          |> idle_worker(pid)

        :error ->
          complete_piece(state, index)
      end

    state = note_progress(state)
    notify_progress(state)
    cancel_duplicates(state, index)
    finish_or_assign(state)
  end

  # The abnormal DOWN that follows carries the retry decision, but the
  # missing blocks published here feed strict priority: the closest to
  # done retries first rather than starving behind rarer pieces.
  def handle_info({:piece_timeout, index, missing}, state) do
    Logger.debug("Piece #{index} timed out on its worker")
    {:noreply, %{state | partial: Map.put(state.partial, index, missing)}}
  end

  # -- worker exits ----------------------------------------------------------

  def handle_info({:DOWN, _ref, :process, pid, reason}, state) do
    case Map.pop(state.workers, pid) do
      {nil, _} ->
        {:noreply, state}

      # Idle workers hold no assignment: an idle-timeout death (or a
      # death before the reuse ack lands) drops quietly, never requeues.
      {%{index: nil}, workers} ->
        {:noreply, %{state | workers: workers}}

      # Untracked pids are supervisor-restarted orphans, already reaped:
      # they emit nothing, since the coordinator never assigned them.
      {%{peer: peer, index: index, assigned_at: assigned_at} = entry, workers} ->
        state = %{state | workers: workers}

        # Verified :normal exits were already emitted on the completion
        # report (final pieces never produce a DOWN — the coordinator
        # stops in finish/2 first). Only failures emit here. A pre-ack
        # death loses nothing but the assignment: no worker ever served
        # the piece, so release it back to needed (unless an endgame
        # duplicate still holds it) and try again instead of stranding
        # it in-flight with nobody serving it.
        if reason == :normal and entry[:accepted] == false do
          state |> release_unacked(index) |> finish_or_exhaust()
        else
          state |> resolve_down(peer, index, reason, assigned_at) |> finish_or_exhaust()
        end
    end
  end

  def handle_info(:watchdog_check, state) do
    now = state.clock.monotonic_ms()

    case check_watchdog(state, now) do
      {:stop, _, _} = stop ->
        stop

      state ->
        schedule_watchdog(state)
        finish_or_exhaust(state)
    end
  end

  def handle_info(:finish_seeded, state), do: finish(state)

  def handle_info(_message, state) do
    {:noreply, state}
  end

  # -- assignment ------------------------------------------------------------

  defp finish_or_assign(state) do
    if DownloadState.complete?(state.download) do
      finish(state)
    else
      {:noreply, try_assign(state)}
    end
  end

  defp finish_or_exhaust(state) do
    cond do
      DownloadState.complete?(state.download) -> finish(state)
      swarm_exhausted?(state) -> maybe_refill(state)
      true -> {:noreply, try_assign(state)}
    end
  end

  # Empty swarm is not final while trackers can refill it: ask once,
  # merge any new peers, and only give up when still unassignable.
  defp maybe_refill(%{refill_peers: refill, refilled: false} = state)
       when is_function(refill, 0) do
    state = %{state | refilled: true}

    case refill.() do
      peers when is_list(peers) and peers != [] ->
        Logger.debug("swarm refill: #{length(peers)} fresh peers")
        known = MapSet.new(state.peers, &peer_key/1)
        fresh = Enum.reject(peers, &(peer_key(&1) in known))

        # A refill is a full announce round (tens of seconds): stamp
        # progress so the already-queued watchdog measures the fresh
        # workers, not the pre-refill deadline.
        state = %{
          state
          | peers: state.peers ++ fresh,
            download: DownloadState.note_progress(state.download, state.clock.monotonic_ms())
        }

        if swarm_exhausted?(state),
          do: give_up(state, :swarm_exhausted),
          else: {:noreply, try_assign(state)}

      _ ->
        give_up(state, :swarm_exhausted)
    end
  end

  defp maybe_refill(state), do: give_up(state, :swarm_exhausted)

  # Terminal give-up: report so the session can react, then stop
  # normally. Transient children never restart a `:normal` exit, so no
  # give-up loop can spin here; retry policy belongs to the session.
  defp give_up(state, reason) do
    Telemetry.emit([:torrent_client, :coordinator, :give_up], %{}, %{
      info_hash: state.info_hash,
      reason: reason
    })

    report(state, reason)
    stop_idle_workers(state)
    {:stop, :normal, state}
  end

  # Every give-up tells the session how much progress survived a crash,
  # so an exhausted entry can report verified/total, not just a status.
  defp report(state, reason) do
    progress = %{verified: MapSet.size(state.download.verified), total: state.total}
    if state.report_to, do: send(state.report_to, {reason, state.info_hash, progress})
  end

  # Live download progress: the session sees verified/total while downloading.
  defp notify_progress(state) do
    progress = %{verified: MapSet.size(state.download.verified), total: state.total}
    if state.report_to, do: send(state.report_to, {:piece_progress, state.info_hash, progress})
  end

  defp finish(state) do
    # Losers exit on their own via the cancel just sent; terminating
    # them here would win the race and the Cancel would never reach the
    # wire. Stragglers are reaped by terminate/2 on abnormal stops.
    # Idle workers hold no Cancel, so stop them outright.
    if state.report_to, do: send(state.report_to, {:torrent_complete, state.info_hash})
    stop_idle_workers(state)
    {:stop, :normal, state}
  end

  defp swarm_exhausted?(state) do
    busy_count(state) == 0 and not DownloadState.complete?(state.download) and
      next_assignment(state) == :none
  end

  defp busy_count(state) do
    Enum.count(state.workers, fn {_pid, worker} -> not is_nil(worker.index) end)
  end

  defp try_assign(state) do
    if busy_count(state) < state.max_peers do
      assign_one(state)
    else
      state
    end
  end

  defp assign_one(state) do
    case next_assignment(state) do
      {:ok, peer, index, download} ->
        case reuse_idle(state, peer, index) do
          {:ok, state} -> try_assign(%{state | download: download})
          :none -> start_and_assign(state, peer, index, download)
        end

      :none ->
        state
    end
  end

  defp start_and_assign(state, peer, index, download) do
    case start_worker(state, peer, index) do
      {:ok, state} -> try_assign(%{state | download: download})
      :error -> state
    end
  end

  # An idle worker holding the piece takes it without a new handshake:
  # the ack lands before serving, so the assignment is provisional.
  # The monitor ref survives: the same connection is still watched.
  defp reuse_idle(state, peer, index) do
    case idle_worker_pid(state, peer) do
      nil ->
        :none

      pid ->
        send(pid, {:assign_piece, index, Enum.at(state.piece_hashes, index)})

        entry = %{
          state.workers[pid]
          | index: index,
            accepted: false,
            assigned_at: state.clock.monotonic_ms()
        }

        {:ok, %{state | workers: Map.put(state.workers, pid, entry)}}
    end
  end

  defp idle_worker_pid(state, peer) do
    key = peer_key(peer)

    Enum.find_value(state.workers, fn
      {pid, %{peer: p, index: nil}} -> if peer_key(p) == key, do: pid
      _ -> nil
    end)
  end

  # Piece sources (peers, webseeds, DHT peers alike) route through one
  # selection seam: availability snapshots in, best assignment out.
  defp next_assignment(state) do
    idle = idle_peers(state)

    peers =
      for peer <- idle do
        key = peer_key(peer)

        %{
          peer: peer,
          held: Map.get(state.availability, key),
          missing: Map.get(state.missing, key, MapSet.new()),
          failures: Map.get(state.failures, key, 0),
          connected: not is_nil(idle_worker_pid(state, peer))
        }
      end

    webseed = %{
      available: state.webseed_urls != [],
      skipped: for({:webseed, index} <- state.skipped, into: MapSet.new(), do: index)
    }

    case PieceScheduler.select(state.download, peers, webseed, state.partial) do
      {:peer, peer, index, download} -> {:ok, peer, index, download}
      {:webseed, index, download} -> {:ok, {:webseed, index}, index, download}
      :none -> :none
    end
  end

  # Idle-connected peers are assignable (their handshake is already
  # sunk); only busy peers and skipped ones are excluded.
  defp idle_peers(state) do
    busy =
      state.workers
      |> Map.values()
      |> Enum.reject(&is_nil(&1.index))
      |> Enum.map(fn %{peer: peer} -> peer_key(peer) end)
      |> MapSet.new()

    Enum.reject(state.peers, fn peer ->
      MapSet.member?(busy, peer_key(peer)) or MapSet.member?(state.skipped, peer_key(peer))
    end)
  end

  defp start_worker(state, {:webseed, _} = peer, index) do
    opts = [
      webseed_urls: state.webseed_urls,
      info: state.info,
      piece_index: index,
      piece_hash: Enum.at(state.piece_hashes, index),
      base_dir: state.base_dir,
      http: state.webseed_http,
      disk: state.disk,
      report_to: self()
    ]

    case safe_start_child(state.sup, {WebseedWorker, opts}) do
      {:ok, pid} ->
        ref = Process.monitor(pid)

        {:ok,
         put_in(state.workers[pid], %{
           peer: peer,
           index: index,
           ref: ref,
           assigned_at: state.clock.monotonic_ms()
         })}

      {:error, reason} ->
        Logger.warning("Coordinator could not start webseed worker: #{inspect(reason)}")
        :error
    end
  end

  defp start_worker(state, peer, index) do
    opts = [
      peer: peer,
      info_hash: state.info_hash,
      peer_id: state.peer_id,
      info: state.info,
      piece_index: index,
      piece_hash: Enum.at(state.piece_hashes, index),
      base_dir: state.base_dir,
      network: state.network,
      disk: state.disk,
      sock: state.sock,
      clock: state.clock,
      recv_timeout: state.recv_timeout,
      piece_timeout: state.piece_timeout,
      metadata: state.metadata,
      progress_gap_ms: progress_gap_ms(state),
      idle_timeout: state.idle_timeout,
      max_inflight: state.max_inflight,
      encryption: state.encryption,
      report_to: self()
    ]

    case safe_start_child(state.sup, {PeerWorker, opts}) do
      {:ok, pid} ->
        ref = Process.monitor(pid)

        {:ok,
         put_in(state.workers[pid], %{
           peer: peer,
           index: index,
           ref: ref,
           accepted: true,
           assigned_at: state.clock.monotonic_ms()
         })}

      {:error, reason} ->
        Logger.warning("Coordinator could not start worker: #{inspect(reason)}")
        :error
    end
  end

  # The peer supervisor may be mid-restart (one-for-one sibling); a
  # failed start is retried on the next trigger, never a crash.
  defp safe_start_child(sup, child) do
    DynamicSupervisor.start_child(sup, child)
  catch
    :exit, reason -> {:error, reason}
  end

  # -- exit handling -----------------------------------------------------------

  defp verified?(state, index), do: MapSet.member?(state.download.verified, index)

  defp complete_piece(state, index) do
    partial = Map.delete(state.partial, index)
    state = %{state | download: DownloadState.complete(state.download, index), partial: partial}
    save_resume(state)
    state
  end

  # Best-effort resume publish: piece bytes land first (workers write
  # before reporting), then the staged resume file renames over the old
  # one. A failed save only logs — the download itself is unaffected.
  defp save_resume(state) do
    verified = MapSet.size(state.download.verified)

    with plen when is_integer(plen) and plen > 0 <- piece_length(state.info),
         {:ok, bytes} <-
           TorrentClient.Disk.encode_resume(%{
             info_hash: state.info_hash,
             verified: state.download.verified,
             total: state.total,
             piece_length: plen
           }),
         path = TorrentClient.Disk.resume_path(state.base_dir),
         :ok <- state.disk.write(path <> ".tmp", bytes),
         :ok <- state.disk.rename(path <> ".tmp", path) do
      Logger.debug("resume saved: #{verified}/#{state.total} verified")
      :ok
    else
      _ -> Logger.warning("Could not persist resume state")
    end
  end

  defp piece_length(info) do
    Map.get(info, :"piece length") || Map.get(info, "piece length")
  end

  # An assigned-but-unacknowledged piece has no worker serving it: hand
  # it back unless a busy endgame duplicate still does.
  # Re-hash every resume-claimed piece against its expected hash. The
  # common path costs one sequential read; drops re-download normally.
  defp verify_against_disk(indices, disk, base_dir, info, piece_hashes) do
    {kept, dropped} =
      Enum.split_with(indices, fn index ->
        with {:ok, data} <- disk.read_piece(base_dir, info, index),
             expected when is_binary(expected) <- Enum.at(piece_hashes, index),
             true <- Torrent.verify_hash?(data, expected) do
          true
        else
          _ -> false
        end
      end)

    if dropped != [] do
      Logger.warning(
        "resume dropped #{length(dropped)} pieces failing disk verify: #{inspect(Enum.take(dropped, 10))}"
      )
    end

    kept
  end

  # Progress reports stay fresher than half the stall budget: slow
  # trickles report on a time bound, so the watchdog never mistakes a
  # slow peer for a stalled one even with sub-second budgets.
  defp progress_gap_ms(state) do
    min(@progress_gap_default_ms, div(state.watchdog_timeout, 2))
  end

  defp release_unacked(state, index) do
    if Enum.any?(state.workers, fn {_pid, worker} -> worker.index == index end) do
      state
    else
      %{state | download: DownloadState.requeue(state.download, index)}
    end
  end

  defp resolve_down(state, peer, index, reason, assigned_at) do
    if reason == :normal and verified?(state, index) do
      forget_failure(state, peer)
    else
      fail_assignment(state, peer, index, reason, assigned_at)
    end
  end

  defp record_missing(missing, peer, index) do
    Map.update(missing, peer_key(peer), MapSet.new([index]), &MapSet.put(&1, index))
  end

  defp fail_assignment(state, peer, index, :normal, assigned_at) do
    # A :normal exit for an unverified piece means the peer lacks it:
    # verified exits never reach here (the caller forgets them above),
    # so this always records missing and requeues unless an endgame
    # duplicate still holds the piece.
    emit_failed(state, peer, index, :normal, assigned_at)
    missing = record_missing(state.missing, peer, index)
    %{state | missing: missing} |> release_unacked(index)
  end

  defp fail_assignment(state, peer, index, reason, assigned_at) do
    emit_failed(state, peer, index, reason, assigned_at)
    failures = Map.update(state.failures, peer_key(peer), 1, &(&1 + 1))
    state = %{state | failures: failures}
    state = release_unacked(state, index)

    if Map.fetch!(failures, peer_key(peer)) >= state.max_peer_failures do
      Logger.warning("Skipping peer #{inspect(peer_key(peer))} after repeated failures")
      if state.report_to, do: send(state.report_to, {:peer_skipped, peer_key(peer)})

      %{state | skipped: MapSet.put(state.skipped, peer_key(peer))}
    else
      state
    end
  end

  defp forget_failure(state, peer) do
    %{state | failures: Map.delete(state.failures, peer_key(peer))}
  end

  defp idle_worker(state, pid) do
    %{state | workers: Map.update!(state.workers, pid, &%{&1 | index: nil})}
  end

  # Terminal paths must not strand open connections under the sibling
  # supervisor: busy workers exit on their own (Cancel on the wire),
  # idle ones would linger until the next sweep, so stop them here.
  defp stop_idle_workers(state) do
    for {pid, %{index: nil}} <- state.workers, do: stop_worker(state, pid)
    :ok
  end

  # Piece latency runs assignment to report through the coordinator's
  # clock, so frozen test clocks give exact durations.
  defp emit_complete(state, {:webseed, _}, index, assigned_at) do
    now = state.clock.monotonic_ms()

    Telemetry.emit(
      [:torrent_client, :webseed, :fetch_complete],
      %{duration_ms: now - assigned_at, bytes: piece_bytes(state, index)},
      %{
        info_hash: state.info_hash,
        index: index
      }
    )
  end

  defp emit_complete(state, peer, index, assigned_at) do
    now = state.clock.monotonic_ms()

    Telemetry.emit(
      [:torrent_client, :peer, :piece_complete],
      %{duration_ms: now - assigned_at, bytes: piece_bytes(state, index)},
      %{
        info_hash: state.info_hash,
        index: index,
        peer: peer_key(peer)
      }
    )
  end

  defp emit_failed(state, {:webseed, _}, index, reason, assigned_at) do
    now = state.clock.monotonic_ms()

    Telemetry.emit(
      [:torrent_client, :webseed, :fetch_failed],
      %{duration_ms: now - assigned_at},
      %{
        info_hash: state.info_hash,
        index: index,
        reason: reason
      }
    )
  end

  defp emit_failed(state, peer, index, reason, assigned_at) do
    now = state.clock.monotonic_ms()

    Telemetry.emit([:torrent_client, :peer, :piece_failed], %{duration_ms: now - assigned_at}, %{
      info_hash: state.info_hash,
      index: index,
      peer: peer_key(peer),
      reason: reason
    })
  end

  # Unreachable with a validated torrent (callers only ask for needed
  # pieces, which always span); total instead of raising.
  defp piece_bytes(state, index) do
    case Torrent.piece_span(state.info, index) do
      {:ok, {_offset, size}} -> size
      {:error, _} -> 0
    end
  end

  defp cancel_duplicates(state, index) do
    for {pid, %{index: ^index}} <- state.workers, do: send(pid, {:cancel_piece, index})
    :ok
  end

  defp note_progress(state) do
    %{
      state
      | download: DownloadState.note_progress(state.download, state.clock.monotonic_ms()),
        stall_count: 0
    }
  end

  # -- watchdog ------------------------------------------------------------------

  defp schedule_watchdog(state) do
    Process.send_after(self(), :watchdog_check, state.watchdog_timeout)
    :ok
  end

  defp check_watchdog(state, now) do
    if DownloadState.stalled?(state.download, now, state.watchdog_timeout) do
      handle_stall(state, now)
    else
      state
    end
  end

  defp handle_stall(state, now) do
    stall_count = state.stall_count + 1

    if stall_count > state.max_stalls do
      Logger.warning("Download stalled with no progress; giving up")
      # Unlike finish/2 there is no Cancel to protect, so stop every
      # worker up front: otherwise they keep running (and restarting
      # against the dead report_to) with no coordinator left.
      for pid <- Map.keys(state.workers), do: stop_worker(state, pid)

      report(state, :download_stalled)

      Telemetry.emit([:torrent_client, :coordinator, :give_up], %{}, %{
        info_hash: state.info_hash,
        reason: :download_stalled
      })

      {:stop, :normal, %{state | stall_count: stall_count, workers: %{}}}
    else
      Logger.warning("Download stalled; restarting workers (#{stall_count})")

      Telemetry.emit([:torrent_client, :coordinator, :stall], %{stall_count: stall_count}, %{
        info_hash: state.info_hash
      })

      state = restart_workers(%{state | stall_count: stall_count})
      %{state | download: DownloadState.note_progress(state.download, now)}
    end
  end

  defp restart_workers(state) do
    pids = Map.keys(state.workers)

    download =
      Enum.reduce(pids, state.download, fn pid, download ->
        case state.workers[pid].index do
          nil -> download
          index -> DownloadState.requeue(download, index)
        end
      end)

    for pid <- pids, do: stop_worker(state, pid)
    try_assign(%{state | download: download, workers: %{}})
  end

  defp stop_worker(state, pid) do
    # Callers only pass live, mapped workers (restart sweeps the map
    # snapshot with no interleaving), so a miss is a bug, not a case.
    {:ok, %{ref: ref}} = Map.fetch(state.workers, pid)
    Process.demonitor(ref, [:flush])

    try do
      DynamicSupervisor.terminate_child(state.sup, pid)
    catch
      _, _ -> {:error, :noproc}
    end

    :ok
  end

  defp peer_key(%Peer{ip_tuple: ip, port: port}), do: {ip, port}
  defp peer_key({:webseed, index}), do: {:webseed, index}

  defp clock(opts), do: Keyword.get(opts, :clock, TorrentClient.Clock)
end
