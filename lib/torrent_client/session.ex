defmodule TorrentClient.Session do
  @moduledoc """
  Multi-torrent session: the singleton above the per-torrent subtrees.

  Owns the listen port (picked once at startup, never at compile time),
  one stable peer id for every torrent (trackers see no flapping
  identities), and the table of torrents by raw info-hash. Each torrent
  runs as a `TorrentSupervisor` child of the session supervisor; the
  session starts it, stops it on pause, and restarts it on resume with
  the persisted verified set.

  Torrent files are the trust boundary: `add_torrent/3` parses, hashes,
  lays out, and announce-fetches before anything starts. Resume bytes are
  distrusted on load — identity (hash, total, piece length) must match the
  torrent or the verified set is dropped. Addressing is exact hex id
  first, unique id prefix second, torrent path third.

  Terminal reports from a torrent's coordinator stop the subtree and set
  the entry's status; give-up reports also carry the verified/total
  progress the attempt published, so an exhausted entry (and `status/1`)
  shows what survived a crash.

  Every subtree is monitored: an unexpected subtree death restarts the
  torrent from resume state up to a budget, then lands a terminal
  exhausted entry — a crash loop can neither orphan a live subtree
  under a stale pid nor spin forever.
  """

  use GenServer

  require Logger

  alias TorrentClient.{
    Announcer,
    Config,
    Disk,
    Magnet,
    MetadataWorker,
    SessionLookup,
    TorrentSupervisor
  }

  # Subtree deaths tolerated before a downloading torrent goes terminal.
  # One death already implies a coordinator crash loop (bounded inside
  # the subtree), so a small budget is plenty before giving up.
  @max_subtree_restarts 3

  # Announce retries while an entry has made no progress: a torrent that
  # never started is not finished. Trackers flap; a few spaced re-announces
  # heal transient outages without ever spinning forever.
  @default_announce_retry_backoffs [15_000, 30_000, 60_000, 120_000]

  @type torrent_id :: String.t()
  @type status :: :downloading | :paused | :complete | :stalled | :exhausted

  @doc """
  Start the session. Opts: `:name` (default `TorrentClient.Session`),
  `:port` (explicit wins), `:config_path` (port fallback), `:disk`,
  `:udp`, `:supervisor` (default `TorrentClient.SessionSupervisor`),
  `:announce_timeout` ms (default 35 000: fits two BEP-15 UDP round
  trips), `:announce_retry_backoffs`
  (default 15/30/60/120 s), `:dht` (default true: run a DHT node alongside
  the session), `:dht_name`, `:dht_port`, `:dht_bootstrap_nodes`,
  `:dht_lookup_timeout` ms (default 12 000), `:dht_cache_path` (defaults
  to a per-user cache file; nil disables persistence), `:clock`
  (monotonic-ms impl driving DHT timing), plus
  coordinator pass-throughs
  (`:max_peers`, `:max_inflight`, `:recv_timeout`, `:piece_timeout`,
  `:idle_timeout`, `:watchdog_timeout`, `:encryption`, `:transport`).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc "Add a torrent file. Returns `{:ok, hex_id}`."
  @spec add_torrent(Path.t(), keyword(), GenServer.server()) ::
          {:ok, torrent_id()} | {:error, term()}
  def add_torrent(path, opts \\ [], server \\ __MODULE__) do
    GenServer.call(server, {:add, path, opts}, 60_000)
  end

  @doc "Stop a torrent's subtree, keeping its state for resume."
  @spec pause(String.t(), GenServer.server()) :: {:ok, torrent_id()} | {:error, term()}
  def pause(id_or_path, server \\ __MODULE__) do
    GenServer.call(server, {:pause, id_or_path})
  end

  @doc "Start a paused, stalled, or exhausted torrent back with its resume state."
  @spec resume(String.t(), GenServer.server()) :: {:ok, torrent_id()} | {:error, term()}
  def resume(id_or_path, server \\ __MODULE__) do
    GenServer.call(server, {:resume, id_or_path})
  end

  @doc "Forget a torrent: stop its subtree and drop the entry (data on disk stays)."
  @spec forget(String.t(), GenServer.server()) :: {:ok, torrent_id()} | {:error, term()}
  def forget(id_or_path, server \\ __MODULE__) do
    GenServer.call(server, {:forget, id_or_path})
  end

  @doc """
  Drop a torrent: stop its subtree, delete its layout files plus resume
  state, forget the entry. Only layout-owned files go; parent directories
  (possibly shared) survive. `dry_run: true` lists targets, deletes nothing.
  """
  @spec remove(String.t(), keyword(), GenServer.server()) ::
          {:ok, torrent_id(), [Path.t()]} | {:error, term()}
  def remove(id_or_path, opts \\ [], server \\ __MODULE__) do
    GenServer.call(server, {:remove, id_or_path, opts})
  end

  @doc "Every known torrent: id, path, download dir, lifecycle status, and last published progress."
  @spec status(GenServer.server()) :: [
          %{
            id: torrent_id(),
            path: Path.t(),
            base_dir: Path.t(),
            status: status(),
            verified: non_neg_integer(),
            total: non_neg_integer()
          }
        ]
  def status(server \\ __MODULE__) do
    GenServer.call(server, :status)
  end

  @doc "The listen port picked at startup."
  @spec port(GenServer.server()) :: pos_integer()
  def port(server \\ __MODULE__) do
    GenServer.call(server, :port)
  end

  # -- server ------------------------------------------------------------

  @impl true
  def init(opts) do
    port = resolve_port(opts)
    Logger.debug("session starting on port #{port}")
    supervisor = Keyword.get(opts, :supervisor, TorrentClient.SessionSupervisor)

    # Own fetch supervisor, linked: any session death — including
    # :kill, which skips terminate/2 — drops the link and with it
    # every in-flight fetch worker, however blocked its recv is. A
    # monitor alone could only act at the next message-handling
    # point, i.e. up to recv_timeout late.
    {:ok, fetch_sup} = DynamicSupervisor.start_link(strategy: :one_for_one)

    {:ok,
     %{
       port: port,
       fetch_sup: fetch_sup,
       peer_id: Utils.generate_peer_id(),
       torrents: %{},
       pending: %{},
       disk: Keyword.get(opts, :disk, Disk),
       udp: Keyword.get(opts, :udp, TorrentClient.Udp),
       clock: Keyword.get(opts, :clock, TorrentClient.Clock),
       supervisor: supervisor,
       dht: start_dht(opts, supervisor),
       announce_timeout: Keyword.get(opts, :announce_timeout, 35_000),
       announce_retry_backoffs:
         Keyword.get(opts, :announce_retry_backoffs, @default_announce_retry_backoffs),
       dht_lookup_timeout: Keyword.get(opts, :dht_lookup_timeout, 12_000),
       coord_opts:
         Keyword.take(opts, [
           :max_peers,
           :max_inflight,
           :recv_timeout,
           :piece_timeout,
           :idle_timeout,
           :watchdog_timeout,
           :webseed_http,
           :encryption,
           :transport
         ])
     }}
  end

  @doc """
  Add a magnet link: parse it, fetch the metadata from the swarm
  (DHT or static peers — tracker announce needs a length we cannot
  know yet), then download like any torrent. Replies at once; the
  fetch runs async and hands off to the normal path on success.
  """
  @spec add_magnet(String.t(), keyword(), GenServer.server()) ::
          {:ok, torrent_id()} | {:error, term()}
  def add_magnet(uri, opts \\ [], server \\ __MODULE__) do
    GenServer.call(server, {:add_magnet, uri, opts}, 60_000)
  end

  @impl true
  def handle_call({:add, path, opts}, _from, state) do
    case start_torrent(state, path, opts) do
      {:ok, id, state} ->
        Logger.info("added #{id} #{path}")
        {:reply, {:ok, id}, state}

      {:error, _} = err ->
        Logger.error("add failed #{path}: #{inspect(err)}")
        {:reply, err, state}
    end
  end

  def handle_call({:pause, id_or_path}, _from, state) do
    case SessionLookup.find(state.torrents, id_or_path) do
      {:ok, raw, entry} ->
        state = pause_entry(state, raw, entry)
        Logger.info("paused #{entry.id}")
        {:reply, {:ok, entry.id}, state}

      {:error, _} = err ->
        {:reply, err, state}
    end
  end

  def handle_call({:resume, id_or_path}, _from, state) do
    case SessionLookup.find(state.torrents, id_or_path) do
      {:ok, raw, entry} ->
        case resume_entry(state, raw, entry) do
          {:ok, id, state} ->
            Logger.info("resumed #{id}")
            {:reply, {:ok, id}, state}

          {:error, _} = err ->
            Logger.error("resume failed #{entry.id}: #{inspect(err)}")
            {:reply, err, state}
        end

      {:error, _} = err ->
        {:reply, err, state}
    end
  end

  def handle_call({:add_magnet, uri, opts}, _from, state) do
    case start_magnet(state, uri, opts) do
      {:ok, id, state} ->
        # No URI: magnets routinely carry tracker passkeys.
        Logger.info("added magnet #{id}")
        {:reply, {:ok, id}, state}

      {:error, _} = err ->
        Logger.error("add magnet failed: #{inspect(err)}")
        {:reply, err, state}
    end
  end

  def handle_call({:forget, id_or_path}, _from, state) do
    case SessionLookup.find(state.torrents, id_or_path) do
      {:ok, raw, entry} ->
        stop_sup(state, entry)
        kill_fetch(entry)
        Logger.info("forgot #{entry.id}")
        {:reply, {:ok, entry.id}, %{state | torrents: Map.delete(state.torrents, raw)}}

      {:error, _} = err ->
        {:reply, err, state}
    end
  end

  def handle_call(:status, _from, state) do
    entries =
      Enum.map(state.torrents, fn {_raw, entry} ->
        Map.take(entry, [:id, :path, :base_dir, :status, :verified, :total])
      end)

    {:reply, entries, state}
  end

  def handle_call(:port, _from, state) do
    {:reply, state.port, state}
  end

  def handle_call({:remove, id_or_path, opts}, _from, state) do
    case SessionLookup.find(state.torrents, id_or_path) do
      {:ok, _raw, entry} ->
        case remove_entry(state, entry, opts) do
          {:ok, files, state} -> {:reply, {:ok, entry.id, files}, state}
          {:error, _} = err -> {:reply, err, state}
        end

      {:error, _} = err ->
        {:reply, err, state}
    end
  end

  @impl true
  def handle_info({report, raw, progress}, state)
      when report in [:torrent_complete, :swarm_exhausted, :download_stalled] do
    handle_report(state, raw, report, progress)
  end

  # Older/other senders report bare tuples: keep them working, just
  # without progress (the entry keeps whatever it published before).
  def handle_info({report, raw}, state)
      when report in [:torrent_complete, :swarm_exhausted, :download_stalled] do
    handle_report(state, raw, report, nil)
  end

  def handle_info({:peer_skipped, _peer}, state) do
    {:noreply, state}
  end

  def handle_info({:metadata_complete, pid, bytes}, state) do
    case find_by_fetch_pid(state, pid) do
      {:ok, raw, entry} -> finish_metadata_fetch(state, raw, entry, pid, bytes)
      :error -> {:noreply, state}
    end
  end

  # Subtree supervisor death: the coordinator crash loop inside already
  # exhausted its own budget, so this is a torrent-level crash. Anything
  # but :downloading just drops the dead pid; a downloading torrent
  # restarts from resume state until the budget runs out, then goes
  # terminal exhausted instead of spinning (or orphaning) forever.
  def handle_info({:announced, ref, peers}, state) do
    finish_announce(state, ref, peers)
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case pending_mon_ref(state, ref) do
      # Announce task died: degrade to an empty announce, never a stuck entry.
      {:ok, aref} ->
        finish_announce(state, aref, [])

      :error ->
        case find_by_fetch_mon(state, ref) do
          {:ok, raw, entry, mon} -> handle_fetch_down(state, raw, entry, mon)
          :error -> handle_non_pending_down(state, ref, reason)
        end
    end
  end

  # Live download progress: status shows verified/total while downloading.
  # Stale progress never overwrites an entry.
  def handle_info({:piece_progress, raw, %{verified: verified, total: total}}, state) do
    case Map.fetch(state.torrents, raw) do
      {:ok, %{status: :downloading, total: ^total} = entry}
      when is_integer(verified) and verified >= 0 and verified <= total ->
        {:noreply,
         %{state | torrents: Map.put(state.torrents, raw, %{entry | verified: verified})}}

      _ ->
        {:noreply, state}
    end
  end

  # A re-announce timer fires: another attempt only while the entry
  # is still waiting with no progress. Paused, completed, progressed,
  # re-added, or replaced entries drop the stale timer: the incarnation
  # token distinguishes the entry the timer was armed for from a
  # same-generation replacement.
  def handle_info({:retry_announce, raw, gen, token}, state) do
    case Map.fetch(state.torrents, raw) do
      {:ok, %{retry_gen: ^gen, incarnation: ^token, status: :downloading} = entry}
      when entry.verified == entry.initial_verified ->
        torrent = %{
          hashes: Torrent.get_piece_hashes(entry.bento),
          verified:
            Disk.load_verified(state.disk, entry.base_dir, %{
              info_hash: entry.raw,
              total: entry.total,
              piece_length: piece_length(entry.info)
            }),
          peers: nil
        }

        Logger.info("Torrent #{entry.id} re-announcing (#{entry.retries_left} left)")
        {:ok, _id, state} = start_announce(state, entry, torrent)
        {:noreply, state}

      _ ->
        {:noreply, state}
    end
  end

  # Session survives unexpected messages with entries intact.
  def handle_info(msg, state) do
    Logger.debug("Session ignored unexpected message: #{inspect(msg)}")
    {:noreply, state}
  end

  defp handle_non_pending_down(state, ref, reason) do
    case find_by_sup_ref(state, ref) do
      {:ok, raw, entry} -> handle_subtree_down(state, raw, entry, reason)
      :error -> {:noreply, state}
    end
  end

  defp find_by_fetch_mon(state, ref) do
    Enum.find_value(state.torrents, :error, fn {raw, entry} ->
      if Map.get(entry, :status) == :fetching_metadata and
           Map.has_key?(Map.get(entry, :fetch, %{}), ref) do
        {:ok, raw, entry, ref}
      end
    end)
  end

  defp find_by_fetch_pid(state, pid) do
    Enum.find_value(state.torrents, :error, fn {raw, entry} ->
      if Map.get(entry, :status) == :fetching_metadata and
           pid in Map.values(Map.get(entry, :fetch, %{})) do
        {:ok, raw, entry}
      end
    end)
  end

  # A fetch worker died: refill its slot from the queue so every
  # discovered peer is tried. Only when the queue and the in-flight
  # set are both empty does the magnet exhaust (resume retries).
  defp handle_fetch_down(state, raw, entry, mon) do
    fetch = Map.delete(entry.fetch, mon)
    entry = %{entry | fetch: fetch}

    {fetch, queue} =
      case entry.fetch_queue do
        [] ->
          {fetch, []}

        [peer | rest] ->
          case start_fetch_worker(state, entry, peer) do
            {:ok, mon, pid, _} -> {Map.put(fetch, mon, pid), rest}
            {:error, _} -> {fetch, rest}
          end
      end

    entry = %{entry | fetch: fetch, fetch_queue: queue}

    if map_size(fetch) == 0 do
      Logger.warning("Magnet #{entry.id} metadata fetch failed on all peers; exhausted")

      {:noreply, %{state | torrents: Map.put(state.torrents, raw, %{entry | status: :exhausted})}}
    else
      {:noreply, %{state | torrents: Map.put(state.torrents, raw, entry)}}
    end
  end

  # First verified metadata wins: stop the losers, synthesize the
  # .torrent, and hand off to the normal file flow. The reporter stops
  # itself; anything unexpected (forgotten, paused, already handed
  # off) is ignored.
  defp finish_metadata_fetch(state, raw, entry, pid, bytes) do
    for {mon, p} <- entry.fetch, p != pid do
      Process.demonitor(mon, [:flush])
      Process.exit(p, :kill)
    end

    with {:ok, decoded} <- Bento.decode(bytes),
         true <- is_map(decoded),
         true <- Torrent.info_hash(decoded) == entry.id,
         trackers = entry.trackers,
         torrent_bytes =
           Bento.encode!(%{
             "announce" => List.first(trackers, ""),
             "announce-list" => Enum.map(trackers, &[&1]),
             "info" => decoded
           }),
         :ok <- state.disk.mkdir_p(Path.dirname(entry.path)),
         :ok <- state.disk.write(entry.path, torrent_bytes) do
      state = %{state | torrents: Map.delete(state.torrents, raw)}
      entry = Map.delete(entry, :fetch)

      opts =
        [base_dir: entry.base_dir, announce_timeout: entry.announce_timeout, key: entry.key] ++
          if(entry.peers, do: [peers: entry.peers], else: [])

      case start_torrent(state, entry.path, opts) do
        {:ok, _id, state} ->
          {:noreply, state}

        {:error, reason} ->
          Logger.error("magnet handoff failed #{entry.id}: #{inspect(reason)}")

          {:noreply,
           %{state | torrents: Map.put(state.torrents, raw, %{entry | status: :exhausted})}}
      end
    else
      _ ->
        # Verification and disk writes land here alike: a dead disk
        # must not take the session (and its unrelated torrents) down
        # with a match error. The entry stays for a manual resume.
        Logger.warning("Magnet #{entry.id} handoff failed; exhausted")

        {:noreply,
         %{
           state
           | torrents: Map.put(state.torrents, raw, %{entry | status: :exhausted, fetch: %{}})
         }}
    end
  end

  defp find_by_sup_ref(state, ref) do
    Enum.find_value(state.torrents, :error, fn {raw, entry} ->
      if entry.sup_ref == ref, do: {:ok, raw, entry}
    end)
  end

  defp handle_subtree_down(state, raw, %{status: :downloading} = entry, reason) do
    restarts = entry.restarts + 1

    if restarts > @max_subtree_restarts do
      Logger.warning(
        "Torrent #{entry.id} subtree died #{restarts} times (#{inspect(reason)}); giving up as exhausted"
      )

      {:noreply,
       %{
         state
         | torrents:
             Map.put(state.torrents, raw, %{entry | status: :exhausted, sup: nil, sup_ref: nil})
       }}
    else
      Logger.warning(
        "Torrent #{entry.id} subtree died (#{inspect(reason)}); restarting (#{restarts}/#{@max_subtree_restarts})"
      )

      restart_subtree(state, %{entry | sup: nil, sup_ref: nil, restarts: restarts})
    end
  end

  defp handle_subtree_down(state, raw, entry, _reason) do
    {:noreply,
     %{state | torrents: Map.put(state.torrents, raw, %{entry | sup: nil, sup_ref: nil})}}
  end

  defp restart_subtree(state, entry) do
    case drop_and_start(state, entry) do
      {:ok, _id, state} ->
        {:noreply, update_in(state.torrents[entry.raw], &%{&1 | restarts: entry.restarts})}

      {:error, reason} ->
        Logger.error("subtree restart failed #{entry.id}: #{inspect(reason)}")

        {:noreply,
         %{
           state
           | torrents: Map.put(state.torrents, entry.raw, %{entry | status: :exhausted})
         }}
    end
  end

  defp handle_report(state, raw, report, progress) do
    status =
      case report do
        :torrent_complete -> :complete
        :swarm_exhausted -> :exhausted
        :download_stalled -> :stalled
      end

    case Map.fetch(state.torrents, raw) do
      {:ok, entry} ->
        # The coordinator is gone but its supervisor (and peer workers)
        # lingers: stop the subtree so the Registry names free up for
        # resume and nothing keeps dialing after the terminal report.
        stop_sup(state, entry)

        case report do
          :torrent_complete -> Logger.info("Torrent #{entry.id} complete")
          _ -> Logger.warning("Torrent #{entry.id} #{report}")
        end

        entry = publish_progress(entry, report, progress)

        if retryable?(report, entry) do
          entry = %{entry | status: :downloading, sup: nil, sup_ref: nil}
          {:noreply, schedule_retry(state, raw, entry)}
        else
          {:noreply,
           %{
             state
             | torrents:
                 Map.put(state.torrents, raw, %{entry | status: status, sup: nil, sup_ref: nil})
           }}
        end

      :error ->
        {:noreply, state}
    end
  end

  # A give-up with no progress since add is a never-started torrent, not
  # a finished one: trackers flap, so re-announce on a bounded backoff
  # instead of going terminal. Anything verified keeps today's terminal
  # semantics; completion is never retried.
  defp retryable?(:torrent_complete, _entry), do: false
  defp retryable?(_report, %{status: status}) when status != :downloading, do: false
  defp retryable?(_report, %{retries_left: 0}), do: false
  defp retryable?(_report, %{verified: v, initial_verified: v}), do: true
  defp retryable?(_report, _entry), do: false

  # Arm the next re-announce: one backoff step per attempt, bounded by
  # the schedule. Stale timers die on the generation and incarnation
  # checks in the timer handler above.
  defp schedule_retry(state, raw, %{retries_left: left} = entry) when left > 0 do
    backoffs = state.announce_retry_backoffs
    delay = Enum.at(backoffs, length(backoffs) - left, List.last(backoffs))
    gen = entry.retry_gen + 1
    Process.send_after(self(), {:retry_announce, raw, gen, entry.incarnation}, delay)

    put_in(state.torrents[raw], %{entry | retries_left: left - 1, retry_gen: gen})
  end

  defp schedule_retry(state, raw, entry) do
    %{
      state
      | torrents:
          Map.put(state.torrents, raw, %{entry | status: :exhausted, sup: nil, sup_ref: nil})
    }
  end

  # Keep the progress the crashed attempt published: a give-up report
  # carries its verified/total so an exhausted entry can show it. A
  # completion implies everything.
  defp publish_progress(entry, :torrent_complete, _progress), do: %{entry | verified: entry.total}

  defp publish_progress(entry, _report, %{verified: verified, total: total})
       when total == entry.total and is_integer(verified) and verified >= 0 and
              verified <= entry.total do
    %{entry | verified: verified, total: total}
  end

  defp publish_progress(entry, _report, _progress), do: entry

  # -- startup -----------------------------------------------------------

  # The configured port is best-effort: bound here means taken, so fall
  # back to a free OS pick rather than colliding or failing to boot.
  defp resolve_port(opts) do
    port = Keyword.get(opts, :port) || configured_port(opts)

    if is_integer(port) and port_free?(port) do
      port
    else
      if is_integer(port) do
        Logger.warning("port #{port} busy, falling back to a free pick")
      end

      Utils.get_port()
    end
  end

  defp configured_port(opts) do
    case Keyword.get(opts, :config_path) do
      nil ->
        nil

      path ->
        # Fail fast: a given config file that cannot be read or parsed
        # must never boot the session deaf on a random free port.
        case Config.load(path) do
          {:ok, %{port: nil}} -> nil
          {:ok, %{port: port}} -> port
          {:error, reason} -> raise "invalid config #{path}: #{inspect(reason)}"
        end
    end
  end

  defp port_free?(port) do
    case :gen_tcp.listen(port, []) do
      {:ok, sock} ->
        :gen_tcp.close(sock)
        true

      {:error, _} ->
        false
    end
  end

  # One DHT node per daemon, owned by the session supervisor: a crash
  # restarts it fresh, and a failed start degrades to tracker-only
  # discovery instead of failing the session boot.
  defp start_dht(opts, supervisor) do
    if Keyword.get(opts, :dht, true) do
      name = Keyword.get(opts, :dht_name, TorrentClient.DhtServer)

      server_opts = [
        name: name,
        port: Keyword.get(opts, :dht_port, 0),
        udp: Keyword.get(opts, :udp, TorrentClient.Udp),
        clock: Keyword.get(opts, :clock, TorrentClient.Clock),
        disk: Keyword.get(opts, :disk, Disk),
        dht_cache_path:
          Keyword.get(
            opts,
            :dht_cache_path,
            Application.get_env(:torrent_client, :dht_cache_path, default_cache_path())
          )
      ]

      server_opts =
        case Keyword.fetch(opts, :dht_bootstrap_nodes) do
          {:ok, nodes} -> Keyword.put(server_opts, :bootstrap_nodes, nodes)
          :error -> server_opts
        end

      case DynamicSupervisor.start_child(supervisor, {TorrentClient.DhtServer, server_opts}) do
        {:ok, _} ->
          name

        # A restarted session finds its pre-crash node still
        # supervised: reuse it instead of going tracker-only.
        {:error, {:already_started, _pid}} ->
          name

        {:error, reason} ->
          Logger.warning("DHT node failed to start (#{inspect(reason)}); tracker-only discovery")
          nil
      end
    end
  end

  # -- torrents ----------------------------------------------------------

  defp start_torrent(state, path, opts) do
    with {:ok, bytes} <- state.disk.read(path),
         {:ok, bento, raw_info} <- Torrent.parse_bytes(bytes),
         hex = Torrent.info_hash(raw_info),
         raw = Base.decode16!(hex),
         :ok <- check_new(state, raw),
         :ok <- check_sup(state),
         {:ok, key} <- validate_key(Keyword.get(opts, :key, :rand.uniform(0xFFFFFFFF))),
         hashes when is_list(hashes) <- Torrent.get_piece_hashes(bento),
         base_dir = Keyword.get(opts, :base_dir, Path.basename(path, ".torrent")),
         :ok <- state.disk.init_layout(base_dir, bento.info) do
      verified =
        Disk.load_verified(state.disk, base_dir, %{
          info_hash: raw,
          total: length(hashes),
          piece_length: piece_length(bento.info)
        })

      static_peers = Keyword.get(opts, :peers)

      entry = %{
        id: hex,
        raw: raw,
        path: path,
        base_dir: base_dir,
        info: bento.info,
        bento: bento,
        # Canonical re-encode of the validated info map: the exact
        # bytes workers serve to metadata requesters.
        metadata: Bento.encode!(raw_info),
        peers: static_peers,
        webseed_urls: Torrent.url_list(bytes),
        announce_timeout: Keyword.get(opts, :announce_timeout, state.announce_timeout),
        key: key,
        sup: nil,
        sup_ref: nil,
        restarts: 0,
        status: :downloading,
        verified: length(verified),
        initial_verified: length(verified),
        retries_left: length(state.announce_retry_backoffs),
        retry_gen: 0,
        incarnation: make_ref(),
        private: raw_info["private"] == 1,
        total: length(hashes)
      }

      if length(verified) == length(hashes) do
        {:ok, hex, put_in(state.torrents[raw], %{entry | status: :complete})}
      else
        start_peers(state, entry, static_peers, %{hashes: hashes, verified: verified})
      end
    end
  end

  defp start_peers(state, entry, nil, torrent), do: start_announce(state, entry, torrent)

  defp start_peers(state, entry, peers, torrent),
    do: start_subtree(state, entry, Map.put(torrent, :peers, peers))

  # Magnet intake: the info hash is the identity; the .torrent path
  # is where the fetched metadata lands, then the normal file flow
  # takes over. Trackers wait for the handoff (announce needs a
  # length); DHT and static peers feed the fetch.
  defp start_magnet(state, uri, opts) do
    with {:ok, magnet} <- Magnet.parse(uri),
         :ok <- check_new(state, magnet.info_hash),
         :ok <- check_sup(state),
         {:ok, key} <- validate_key(Keyword.get(opts, :key, :rand.uniform(0xFFFFFFFF))) do
      # A crafted dn can escape the download directory (../, absolute
      # paths); only a plain single segment is usable as a default.
      # Explicit --dir is the user's own choice and stays untouched.
      base_dir =
        Keyword.get(opts, :base_dir, safe_dirname(magnet.name)) || Base.encode16(magnet.info_hash)

      # Uppercase like the file flow: start_torrent recomputes this id
      # at handoff, and it must be stable across the transition.
      hex = Base.encode16(magnet.info_hash)

      entry = %{
        id: hex,
        raw: magnet.info_hash,
        path: base_dir <> ".torrent",
        magnet_uri: uri,
        name: magnet.name,
        trackers: magnet.trackers,
        base_dir: base_dir,
        peers: Keyword.get(opts, :peers),
        announce_timeout: Keyword.get(opts, :announce_timeout, state.announce_timeout),
        key: key,
        sup: nil,
        sup_ref: nil,
        restarts: 0,
        status: :fetching_metadata,
        fetch: %{},
        fetch_queue: [],
        verified: 0,
        total: nil,
        retries_left: length(state.announce_retry_backoffs),
        retry_gen: 0,
        incarnation: make_ref(),
        private: false
      }

      start_metadata_fetch(%{state | torrents: Map.put(state.torrents, entry.raw, entry)}, entry)
    end
  end

  defp start_metadata_fetch(state, entry) do
    if entry.peers == nil do
      start_metadata_announce(state, entry)
    else
      launch_fetch_workers(state, entry, entry.peers)
    end
  end

  # DHT-only: tracker announce needs the total length, unknown until
  # the metadata lands. Static peers skip this entirely.
  defp safe_dirname(nil), do: nil
  defp safe_dirname(""), do: nil
  defp safe_dirname("."), do: nil
  defp safe_dirname(".."), do: nil

  defp safe_dirname(name) when is_binary(name) do
    if String.contains?(name, "/") or Path.basename(name) != name do
      nil
    else
      name
    end
  end

  defp start_metadata_announce(state, entry) do
    ref = make_ref()
    server = self()
    edge = Map.take(state, [:peer_id, :port, :udp, :clock, :dht, :dht_lookup_timeout])

    {_pid, mon} =
      spawn_monitor(fn -> send(server, {:announced, ref, dht_peers(edge, entry)}) end)

    pending = Map.put(state.pending, ref, %{raw: entry.raw, mon: mon, kind: :metadata})
    entry = Map.put(entry, :announce_ref, ref)

    {:ok, entry.id,
     %{state | pending: pending, torrents: Map.put(state.torrents, entry.raw, entry)}}
  end

  @fetch_workers 3

  defp launch_fetch_workers(state, entry, peers) do
    {now, queued} = Enum.split(peers, @fetch_workers)

    entry = %{entry | peers: peers, fetch_queue: queued, status: :fetching_metadata}

    {fetch, _entry} =
      Enum.reduce(now, {%{}, entry}, fn peer, {fetch, entry} ->
        case start_fetch_worker(state, entry, peer) do
          {:ok, mon, pid, entry} -> {Map.put(fetch, mon, pid), entry}
          {:error, entry} -> {fetch, entry}
        end
      end)

    entry = %{entry | fetch: fetch}

    if map_size(fetch) == 0 do
      {:ok, entry.id,
       %{state | torrents: Map.put(state.torrents, entry.raw, %{entry | status: :exhausted})}}
    else
      {:ok, entry.id, %{state | torrents: Map.put(state.torrents, entry.raw, entry)}}
    end
  end

  # Supervised temporary children, never linked: a worker that dies
  # between a direct start_link and our unlink would take the session
  # down with it. Cancellation stays explicit via monitors.
  defp start_fetch_worker(state, entry, peer) do
    opts = [
      peer: peer,
      info_hash: entry.raw,
      recv_timeout: Keyword.get(state.coord_opts, :recv_timeout, 5_000),
      report_to: self()
    ]

    case DynamicSupervisor.start_child(state.fetch_sup, {MetadataWorker, opts}) do
      {:ok, pid} -> {:ok, Process.monitor(pid), pid, entry}
      {:error, _} -> {:error, entry}
    end
  end

  defp kill_fetch(entry) do
    for {mon, pid} <- Map.get(entry, :fetch, %{}) do
      Process.demonitor(mon, [:flush])
      Process.exit(pid, :kill)
    end

    :ok
  end

  # Supervised fetch workers outlive the session that spawned them;
  # take them down with it so a restarted session never inherits
  # another generation's fetchers.
  @impl true
  def terminate(_reason, state) do
    Enum.each(state.torrents, fn {_raw, entry} -> kill_fetch(entry) end)
    :ok
  end

  # The tracker fan-out is the only network wait in add: it runs in a
  # monitored task so the session keeps serving other calls while
  # trackers answer. The reply goes out at once; the subtree starts when
  # the announce lands (`:announced`). A dead task reports no peers, so a
  # crash here degrades to the exhausted path, never a stuck entry.
  defp start_announce(state, entry, torrent) do
    ref = make_ref()
    server = self()
    edge = Map.take(state, [:peer_id, :port, :udp, :clock, :dht, :dht_lookup_timeout])

    {_pid, mon} =
      spawn_monitor(fn -> send(server, {:announced, ref, announce_peers(edge, entry)}) end)

    pending =
      Map.put(state.pending, ref, %{raw: entry.raw, torrent: torrent, mon: mon, kind: :pieces})

    entry = Map.put(entry, :announce_ref, ref)

    {:ok, entry.id,
     %{state | pending: pending, torrents: Map.put(state.torrents, entry.raw, entry)}}
  end

  defp finish_announce(state, ref, peers) do
    case Map.pop(state.pending, ref) do
      {nil, _} ->
        {:noreply, state}

      {%{raw: raw, mon: mon} = landed, pending} ->
        Process.demonitor(mon, [:flush])
        state = %{state | pending: pending}

        case Map.get(landed, :kind, :pieces) do
          :pieces ->
            finish_landed(
              state,
              raw,
              ref,
              Map.put(landed.torrent, :peers, peers)
            )

          :metadata ->
            finish_metadata_announce(state, raw, ref, peers)
        end
    end
  end

  # The ref pins the round: a lookup that outlives a pause/resume
  # cycle lands stale and must not start workers or exhaust the new
  # generation (mirrors finish_landed).
  defp finish_metadata_announce(state, raw, ref, peers) do
    case Map.fetch(state.torrents, raw) do
      {:ok, %{status: :fetching_metadata, announce_ref: ^ref} = entry} ->
        entry = %{entry | peers: peers}

        if peers == [] do
          Logger.warning("Magnet #{entry.id} found no peers; exhausted")

          {:noreply,
           %{state | torrents: Map.put(state.torrents, raw, %{entry | status: :exhausted})}}
        else
          {:ok, _id, state} = launch_fetch_workers(state, entry, peers)
          {:noreply, state}
        end

      _ ->
        {:noreply, state}
    end
  end

  defp finish_landed(state, raw, ref, torrent) do
    case Map.fetch(state.torrents, raw) do
      {:ok, %{announce_ref: ^ref, status: :downloading} = entry} ->
        start_landed(state, raw, Map.delete(entry, :announce_ref), torrent)

      {:ok, entry} ->
        # Stale announce (paused, or superseded by a newer announce):
        # clear the ref only when it is the one that landed, so a newer
        # announce keeps its ref and still starts its subtree.
        if Map.get(entry, :announce_ref) == ref do
          {:noreply,
           %{
             state
             | torrents: Map.update(state.torrents, raw, entry, &Map.delete(&1, :announce_ref))
           }}
        else
          {:noreply, state}
        end

      :error ->
        {:noreply, state}
    end
  end

  defp start_landed(state, raw, entry, torrent) do
    state = %{state | torrents: Map.put(state.torrents, raw, entry)}

    case start_subtree(state, entry, torrent) do
      {:ok, _id, state} ->
        {:noreply, state}

      {:error, reason} ->
        Logger.error("announced subtree start failed #{entry.id}: #{inspect(reason)}")

        {:noreply,
         %{state | torrents: Map.put(state.torrents, raw, %{entry | status: :exhausted})}}
    end
  end

  defp pending_mon_ref(state, mon) do
    Enum.find_value(state.pending, :error, fn {ref, %{mon: m}} ->
      if m == mon, do: {:ok, ref}
    end)
  end

  # No peers anywhere (static or announced) and no webseed URLs is not
  # a failed add: the entry keeps downloading and re-announces on a
  # bounded backoff, so transient tracker outages heal without a manual
  # resume. Webseeds alone still start a coordinator.
  defp start_subtree(state, %{webseed_urls: []} = entry, %{peers: []}) do
    Logger.info("Torrent #{entry.id} waiting for peers; re-announcing")
    {:ok, entry.id, schedule_retry(state, entry.raw, entry)}
  end

  defp start_subtree(state, entry, torrent) do
    coord_opts =
      state.coord_opts ++
        [
          info_hash: entry.raw,
          info: entry.info,
          piece_hashes: torrent.hashes,
          base_dir: entry.base_dir,
          peer_id: state.peer_id,
          peers: torrent.peers,
          verified: torrent.verified,
          report_to: self(),
          webseed_urls: entry.webseed_urls,
          metadata: entry.metadata,
          refill_peers: refill_fun(state, entry)
        ]

    # A dead supervisor exits the call; translate it so the session
    # survives to report the failure instead of crashing with it.
    case try_start_child(state.supervisor, coord_opts) do
      {:ok, sup} ->
        ref = Process.monitor(sup)

        {:ok, entry.id, put_in(state.torrents[entry.raw], %{entry | sup: sup, sup_ref: ref})}

      {:error, _} = err ->
        Logger.error("subtree start failed #{entry.id}: #{inspect(err)}")
        err
    end
  end

  # How long a start waits on a stale Registry holder before reporting
  # the conflict: dying grandchildren free their names within
  # milliseconds, a live owner never does.
  @stale_name_wait_ms 5_000

  defp try_start_child(supervisor, coord_opts) do
    # Temporary: a dead subtree must never restart behind the session's
    # back (that orphans it under a stale pid). The :DOWN handler above
    # owns the restart-or-give-up decision instead.
    do_start_child(
      supervisor,
      coord_opts,
      System.monotonic_time(:millisecond) + @stale_name_wait_ms
    )
  catch
    :exit, reason -> {:error, reason}
  end

  defp subtree_spec(coord_opts) do
    %{
      id: TorrentSupervisor,
      start: {TorrentSupervisor, :start_link, [coord_opts]},
      restart: :temporary
    }
  end

  # A freshly killed subtree frees its Registry names a breath after
  # its supervisor dies; a restart that wins that race meets
  # {:already_started, dying_holder}. Wait on the holder (bounded)
  # instead of failing: it is either dying, in which case the retry
  # succeeds at once, or genuinely live, in which case the deadline
  # still reports the conflict.
  defp do_start_child(supervisor, coord_opts, deadline) do
    case DynamicSupervisor.start_child(supervisor, subtree_spec(coord_opts)) do
      {:ok, sup} ->
        {:ok, sup}

      {:error, {:shutdown, {:failed_to_start_child, _id, {:already_started, holder}}}} = err
      when is_pid(holder) ->
        if await_holder(holder, deadline),
          do: do_start_child(supervisor, coord_opts, deadline),
          else: err

      {:error, {:already_started, holder}} = err when is_pid(holder) ->
        if await_holder(holder, deadline),
          do: do_start_child(supervisor, coord_opts, deadline),
          else: err

      {:error, _} = err ->
        err
    end
  end

  # True when the start is worth retrying: a dead holder means retry
  # at once, a live one is waited on up to the deadline.
  defp await_holder(holder, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    cond do
      not Process.alive?(holder) ->
        true

      remaining <= 0 ->
        false

      true ->
        ref = Process.monitor(holder)

        receive do
          {:DOWN, ^ref, :process, ^holder, _} -> :ok
        after
          min(remaining, 100) -> :ok
        end

        Process.demonitor(ref, [:flush])
        true
    end
  end

  defp check_new(state, raw) do
    if Map.has_key?(state.torrents, raw), do: {:error, :already_added}, else: :ok
  end

  # Fail fast when the subtree supervisor is gone: no torrent can start,
  # and an announce-first add would only learn that after the timeout.
  # The supervisor may be a pid (tests) or a registered name (the app).
  defp check_sup(%{supervisor: sup}) do
    pid = if is_pid(sup), do: sup, else: Process.whereis(sup)
    if is_pid(pid) and Process.alive?(pid), do: :ok, else: {:error, :no_supervisor}
  end

  # An explicit key must fit the 32-bit field both wires share: nil
  # crashes the UDP encode in the announce task (misdiagnosed as an
  # exhausted swarm) and oversized integers silently truncate on UDP
  # while HTTP sends them whole.
  defp validate_key(key) when is_integer(key) and key >= 0 and key <= 0xFFFFFFFF,
    do: {:ok, key}

  defp validate_key(key), do: {:error, {:invalid_key, key}}

  # Atom keys from bento structs, string keys from raw info maps (tests,
  # fixtures); both flow through here, so accept either.
  defp piece_length(info) do
    Map.get(info, :"piece length") || Map.get(info, "piece length")
  end

  defp announce_peers(state, entry) do
    urls = entry.bento |> Torrent.announce_tiers() |> List.flatten()
    announce(state, entry, urls)
  end

  defp refill_fun(state, entry) do
    urls = entry.bento |> Torrent.announce_tiers() |> List.flatten()
    fn -> announce(state, entry, urls) end
  end

  # One announce waits out the whole fan-out: with more trackers than
  # a batch, later batches still get their timeout each. A fixed wait
  # would kill the worker mid-fan-out and drop peers already found,
  # DHT's included.
  @announce_fanout 8

  defp announce(state, entry, urls) do
    timeout = entry.announce_timeout
    batches = div(length(urls) + @announce_fanout - 1, @announce_fanout)
    tracker_wait = batches * timeout + 5_000

    query = fn url ->
      # Logged before the call so blackholed trackers show up as
      # pending queries, not silence, when the fan-out times out.
      # Sanitized: tracker URLs routinely carry account passkeys.
      Logger.debug("querying tracker #{Tracker.sanitize_url(url)}")

      outcome =
        Announcer.query_once(url,
          bento: entry.bento,
          info_hash: entry.id,
          peer_id: state.peer_id,
          port: state.port,
          udp: state.udp,
          key: entry.key
        )

      Logger.debug(
        "tracker #{Tracker.sanitize_url(url)}: #{inspect(outcome |> announce_summary())}"
      )

      outcome
    end

    # Trackers and DHT race: whichever answers contributes peers, and a
    # dead tracker never blocks DHT-discovered peers — though the subtree
    # still starts only after the tracker budget lapses, so a sick tracker
    # delays already-found DHT peers.
    tracker_task =
      Task.async(fn ->
        Announcer.announce_all(urls, query, timeout: timeout, max_concurrency: @announce_fanout)
      end)

    dht_task = Task.async(fn -> dht_peers(state, entry) end)

    tracker_peers =
      case Task.await(tracker_task, tracker_wait) do
        {:ok, %{peers: peers}} -> peers
        _ -> []
      end

    # Await the DHT crawl in full: add is async, so a slow crawl only
    # delays the subtree start, never the caller — and a struggling
    # entry needs the whole window, not a slice of it.
    dht =
      case Task.yield(dht_task, state.dht_lookup_timeout + 5_000) || Task.shutdown(dht_task) do
        {:ok, peers} -> peers
        _ -> []
      end

    peers = Enum.uniq_by(tracker_peers ++ dht, &{&1.ip_tuple, &1.port})
    Logger.debug("announce for #{entry.id}: #{length(peers)} peers")
    peers
  end

  # DHT peers ride the same announce path as tracker peers: plain
  # `%Peer{}`s needing no coordinator branch. Disabled or dead DHT
  # reads as no peers, never an error. Private torrents stay
  # tracker-only per BEP-27: their info-hash never touches the DHT.
  defp dht_peers(%{dht: nil}, _entry), do: []

  defp dht_peers(_state, %{private: true}), do: []

  defp dht_peers(state, entry) do
    task =
      TorrentClient.DhtServer.peers_for(state.dht, entry.raw,
        lookup_timeout: state.dht_lookup_timeout,
        udp: state.udp,
        clock: state.clock
      )

    case Task.await(task, state.dht_lookup_timeout + 5_000) do
      {:ok, %{peers: peers, nodes: learned, failed: failed, started_at: started_at}} ->
        GenServer.cast(state.dht, {:learn, learned, failed, started_at})
        Logger.debug("dht for #{entry.id}: #{length(peers)} peers")
        peers

      _ ->
        []
    end
  rescue
    _ -> []
  catch
    _, _ -> []
  end

  defp announce_summary({:ok, %{peers: peers}}), do: "#{length(peers)} peers"
  defp announce_summary({:error, reason}), do: "failed: #{inspect(reason)}"

  # -- lifecycle ---------------------------------------------------------

  # Pausing a complete torrent is a no-op: there is nothing to stop,
  # and flipping it to :paused would lie in status until resume.
  defp pause_entry(state, _raw, %{status: :complete}) do
    state
  end

  defp pause_entry(state, raw, %{status: :fetching_metadata} = entry) do
    kill_fetch(entry)

    put_in(
      state.torrents[raw],
      %{entry | status: :paused, fetch: %{}, retry_gen: entry.retry_gen + 1}
    )
  end

  defp pause_entry(state, raw, %{sup: nil} = entry) do
    put_in(state.torrents[raw], %{entry | status: :paused, retry_gen: entry.retry_gen + 1})
  end

  defp pause_entry(state, raw, entry) do
    stop_sup(state, entry)

    put_in(state.torrents[raw], %{
      entry
      | status: :paused,
        sup: nil,
        sup_ref: nil,
        retry_gen: entry.retry_gen + 1
    })
  end

  defp resume_entry(_state, _raw, %{status: :downloading}) do
    {:error, :already_running}
  end

  defp resume_entry(state, _raw, %{status: :complete} = entry) do
    {:ok, entry.id, state}
  end

  # A paused or exhausted fetch never wrote its .torrent (handed-off
  # entries carry no magnet_uri and always have a total): re-enter
  # the fetch instead of the file flow.
  defp resume_entry(state, _raw, %{status: status, magnet_uri: uri, total: nil} = entry)
       when status in [:paused, :exhausted] and is_binary(uri) do
    entry = %{entry | status: :fetching_metadata, fetch: %{}, fetch_queue: []}

    {:ok, id, state} =
      start_metadata_fetch(%{state | torrents: Map.put(state.torrents, entry.raw, entry)}, entry)

    {:ok, id, state}
  end

  defp resume_entry(state, _raw, entry) do
    case drop_and_start(state, entry) do
      {:ok, _id, state} -> {:ok, entry.id, state}
      {:error, _} = err -> err
    end
  end

  # Restart through the normal path so resume bytes reload; drop the
  # stale entry first so the new one replaces it. Static peers and the
  # announce timeout carry over, otherwise the swarm is re-announced
  # with different knobs.
  defp drop_and_start(state, entry) do
    state = %{state | torrents: Map.delete(state.torrents, entry.raw)}

    opts =
      [base_dir: entry.base_dir, announce_timeout: entry.announce_timeout, key: entry.key] ++
        if(entry.peers, do: [peers: entry.peers], else: [])

    start_torrent(state, entry.path, opts)
  end

  # Warm restarts: learned nodes persist in a per-user cache file so a
  # fresh boot skips cold bootstrap against possibly-dead routers.
  defp default_cache_path do
    case System.user_home() do
      nil -> nil
      home -> Path.join([home, ".cache", "torrent_client", "dht.dat"])
    end
  end

  # Validate every target before deleting any: a path that no longer
  # resolves inside the download dir aborts the whole removal.
  defp remove_entry(state, entry, opts) do
    case layout_files(entry.base_dir, entry.info) do
      {:ok, files} ->
        targets = [Disk.resume_path(entry.base_dir) | files]
        delete_targets(state, entry, targets, opts)

      {:error, _} = err ->
        Logger.error("remove failed #{entry.id}: #{inspect(err)}")
        err
    end
  end

  defp delete_targets(state, entry, targets, opts) do
    if Keyword.get(opts, :dry_run, false) do
      {:ok, targets, state}
    else
      stop_sup(state, entry)
      Enum.each(targets, &delete_path(state, &1))
      Logger.info("removed #{entry.id} (#{length(targets)} files)")
      {:ok, targets, %{state | torrents: Map.delete(state.torrents, entry.raw)}}
    end
  end

  defp layout_files(base_dir, info) do
    with {:ok, entries} <- Torrent.layout(info) do
      base = Path.expand(base_dir)
      paths = Enum.map(entries, &Path.expand(Path.join(base, &1.path)))

      if Enum.all?(paths, &inside?(base, &1)) do
        {:ok, paths}
      else
        {:error, :path_escape}
      end
    end
  end

  defp inside?(base, path), do: path == base or String.starts_with?(path, base <> "/")

  defp delete_path(state, path) do
    case state.disk.delete(path) do
      :ok -> :ok
      {:error, :enoent} -> :ok
      {:error, reason} -> Logger.warning("Could not delete #{path}: #{inspect(reason)}")
    end
  end

  defp stop_sup(_state, %{sup: nil}), do: :ok

  # The supervisor may die under us (its own shutdown); a failing
  # terminate is not a failed pause. The call must sit inside the try:
  # wrapping it in a helper catches nothing (args evaluate first).
  defp stop_sup(state, %{sup: sup, sup_ref: ref}) do
    # Controlled stop: drop the monitor (flushed) so the :DOWN the
    # terminate causes never reaches the crash-restart handler.
    if ref, do: Process.demonitor(ref, [:flush])

    try do
      DynamicSupervisor.terminate_child(state.supervisor, sup)
    catch
      :exit, _ -> :ok
    end

    :ok
  end
end
