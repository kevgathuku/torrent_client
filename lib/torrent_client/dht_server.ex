defmodule TorrentClient.DhtServer do
  @moduledoc """
  One DHT node per daemon: a long-lived UDP socket answering pings and
  routing queries, plus a table every lookup fans out from. Lookups run
  in caller-awaited tasks over throwaway sockets, so a slow crawl never
  stalls answers to the swarm.

  A leaf node by design: it routes others toward peers but never serves
  peer lists itself, and it ignores announce requests it cannot honor.
  """

  use GenServer

  alias TorrentClient.{Dht, DhtTable}

  @default_bootstrap [
    {"router.bittorrent.com", 6_881},
    {"router.utorrent.com", 6_881},
    {"dht.transmissionbt.com", 6_881},
    {"dht.libtorrent.org", 25_401}
  ]

  @closest_nodes 8

  @doc "Start the node. Opts: `:name`, `:port` (default 0), `:node_id`, `:bootstrap_nodes`, `:dht_cache_path` (nil disables persistence), `:udp` (datagram socket impl), `:clock` (monotonic-ms impl), `:disk` (cache file impl)."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  Find peers for `info_hash` without blocking the node: returns a task
  the caller awaits. Lookup failures read as empty, never raise.
  """
  @spec peers_for(GenServer.server(), binary(), keyword()) :: Task.t()
  def peers_for(server, info_hash, opts \\ []) when byte_size(info_hash) == 20 do
    snapshot = GenServer.call(server, {:snapshot, info_hash})

    Task.async(fn ->
      TorrentClient.DhtLookup.lookup(info_hash,
        node_id: snapshot.node_id,
        bootstrap: snapshot.bootstrap_nodes,
        table: snapshot.table_nodes,
        timeout_ms: Keyword.get(opts, :lookup_timeout, 15_000),
        udp: Keyword.get(opts, :udp, TorrentClient.Udp),
        clock: Keyword.get(opts, :clock, TorrentClient.Clock)
      )
    end)
  end

  @doc "Bound port (for logs and tests)."
  @spec port(GenServer.server()) :: {:ok, :inet.port_number()}
  def port(server) do
    GenServer.call(server, :port)
  end

  @impl true
  def init(opts) do
    # Supervised shutdown must run terminate/2 so the routing table
    # persists: without trapping, the exit signal kills the node with
    # an unwritten cache whenever fewer than 25 learns arrived.
    Process.flag(:trap_exit, true)

    port = Keyword.get(opts, :port, 0)
    node_id = Keyword.get(opts, :node_id, Dht.generate_id())
    cache_path = Keyword.get(opts, :dht_cache_path)
    udp = Keyword.get(opts, :udp, TorrentClient.Udp)
    clock = Keyword.get(opts, :clock, TorrentClient.Clock)
    disk = Keyword.get(opts, :disk, TorrentClient.Disk)

    {:ok, socket} = udp.open(port, [:binary, active: true])

    table =
      Enum.reduce(load_cache(disk, cache_path), DhtTable.new(node_id), fn node, table ->
        case DhtTable.insert(table, node) do
          {:ok, table} -> table
          {:full, table} -> table
        end
      end)

    {:ok,
     %{
       socket: socket,
       udp: udp,
       clock: clock,
       disk: disk,
       node_id: node_id,
       table: table,
       last_seen: %{},
       bootstrap_nodes: Keyword.get(opts, :bootstrap_nodes, @default_bootstrap),
       cache_path: cache_path,
       learned_since_save: 0
     }}
  end

  @impl true
  def handle_call({:snapshot, target}, _from, state) do
    {:reply,
     %{
       node_id: state.node_id,
       bootstrap_nodes: state.bootstrap_nodes,
       table_nodes: DhtTable.closest(state.table, target, 32)
     }, state}
  end

  def handle_call(:port, _from, state) do
    case state.udp.sockname(state.socket) do
      {:ok, {_ip, port}} -> {:reply, {:ok, port}, state}
      {:error, _} = err -> {:reply, err, state}
    end
  end

  # Failure reports carry the lookup's start time: drop an endpoint
  # unless it was seen alive after the lookup began. Unseen endpoints
  # drop too — a contact with no success evidence behind it is
  # exactly what ejection is for. Timestamps track retained contacts
  # only, so the map stays bounded by the table.
  @impl true
  def handle_cast({:learn, nodes, failed, started_at}, state)
      when is_list(nodes) and is_list(failed) and is_integer(started_at) do
    now = state.clock.monotonic_ms()

    {table, last_seen} =
      Enum.reduce(nodes, {state.table, state.last_seen}, fn node, {table, seen} ->
        track_learned(table, seen, state.node_id, node, now)
      end)

    to_drop =
      Enum.filter(failed, fn {ip, port} ->
        case Map.fetch(last_seen, {ip, port}) do
          {:ok, seen} -> seen < started_at
          :error -> true
        end
      end)

    table =
      Enum.reduce(to_drop, table, fn {ip, port}, table -> drop_endpoint(table, ip, port) end)

    last_seen = Map.drop(last_seen, to_drop)

    state = %{
      state
      | table: table,
        last_seen: last_seen,
        learned_since_save: state.learned_since_save + length(nodes)
    }

    {:noreply, maybe_save(state)}
  end

  @impl true
  def handle_cast({:learn, nodes, failed}, state)
      when is_list(nodes) and is_list(failed) do
    handle_cast({:learn, nodes, failed, 0}, state)
  end

  @impl true
  def handle_cast({:learn, nodes}, state) when is_list(nodes) do
    handle_cast({:learn, nodes, []}, state)
  end

  # Persisted nodes make the next boot warm: without a cache every
  # restart replays cold bootstrap against possibly-dead routers.
  @impl true
  def terminate(_reason, %{cache_path: nil}), do: :ok

  def terminate(_reason, state) do
    save_cache(state)
    :ok
  end

  @impl true
  def handle_info({:udp, _socket, ip, port, packet}, state) do
    {:noreply, answer(packet, ip, port, state)}
  end

  # Learned senders keep the table alive; full buckets drop quietly.
  defp answer(packet, ip, port, state) do
    case Dht.decode_packet(packet) do
      {:query, txid, "ping", %{"id" => id}} ->
        reply(state, ip, port, txid, %{"id" => state.node_id})
        learn(state, id, ip, port)

      {:query, txid, "find_node", %{"id" => id, "target" => target}}
      when is_binary(target) and byte_size(target) == 20 ->
        reply(state, ip, port, txid, %{
          "id" => state.node_id,
          "nodes" => nearby(state, target)
        })

        learn(state, id, ip, port)

      {:query, txid, "get_peers", %{"id" => id, "info_hash" => ih}}
      when is_binary(ih) and byte_size(ih) == 20 ->
        reply(state, ip, port, txid, %{
          "id" => state.node_id,
          "nodes" => nearby(state, ih)
        })

        learn(state, id, ip, port)

      {:query, txid, "announce_peer", _args} ->
        reply_error(state, ip, port, txid)

      _ ->
        state
    end
  end

  defp nearby(state, target) do
    state.table |> DhtTable.closest(target, @closest_nodes) |> Dht.encode_nodes()
  end

  defp reply(state, ip, port, txid, values) do
    state.udp.send(state.socket, ip, port, Dht.encode_response(txid, values))
    state
  end

  defp reply_error(state, ip, port, txid) do
    state.udp.send(state.socket, ip, port, Dht.encode_error(txid, 201, "not implemented"))
    state
  end

  defp learn(state, id, ip, port) when byte_size(id) == 20 do
    now = state.clock.monotonic_ms()

    {table, seen} =
      track_learned(state.table, state.last_seen, state.node_id, {:node, id, ip, port}, now)

    %{state | table: table, last_seen: seen}
  end

  defp learn(state, _id, _ip, _port), do: state

  # Learning timestamps only retained contacts: our own id never enters
  # the table, a rebind displaces the old endpoint (whose timestamp drops
  # alongside), and full-bucket rejects record nothing. So last_seen keys
  # stay a subset of table endpoints — bounded by the table, not traffic.
  defp track_learned(table, seen, node_id, {:node, id, _, _}, _now) when id == node_id do
    {table, seen}
  end

  defp track_learned(table, seen, _node_id, {:node, id, ip, port} = node, now) do
    old = DhtTable.member_endpoint(table, id)

    case DhtTable.insert(table, node) do
      {:ok, table} -> {table, retain_or_drop(seen, table, old, {ip, port}, now)}
      {:full, table} -> {table, seen}
    end
  end

  # A rebind displaces the old endpoint — unless another retained
  # contact still uses it (shared NAT endpoints keep their timestamp
  # for the contact that stayed, so failures still judge it by a real
  # sighting).
  defp retain_or_drop(seen, _table, :error, {ip, port}, now),
    do: Map.put(seen, {ip, port}, now)

  defp retain_or_drop(seen, table, {:ok, oip, oport}, {ip, port}, now) do
    seen =
      if DhtTable.ids_at_endpoint(table, oip, oport) == [] do
        Map.delete(seen, {oip, oport})
      else
        seen
      end

    Map.put(seen, {ip, port}, now)
  end

  # Throttled writes: a lookup can learn dozens of nodes at once.
  defp maybe_save(%{cache_path: nil} = state), do: state

  defp maybe_save(%{learned_since_save: n} = state) when n < 25, do: state

  defp maybe_save(state) do
    save_cache(state)
    %{state | learned_since_save: 0}
  end

  defp save_cache(%{disk: disk, cache_path: path, table: table}) do
    nodes =
      table
      |> DhtTable.closest(:binary.copy(<<255>>, 20), 200)
      |> Enum.map(fn {:node, id, ip, port} ->
        %{"id" => id, "ip" => to_string(:inet.ntoa(ip)), "port" => port}
      end)

    with :ok <- disk.mkdir_p(Path.dirname(path)),
         {:ok, bin} <- Bento.encode(%{"nodes" => nodes}) do
      disk.write(path, bin)
    else
      _ -> :ok
    end
  end

  defp load_cache(_disk, nil), do: []

  defp load_cache(disk, path) do
    with {:ok, bin} <- disk.read(path),
         {:ok, %{"nodes" => nodes}} <- Bento.decode(bin) do
      Enum.flat_map(nodes, &parse_cached/1)
    else
      _ -> []
    end
  end

  defp parse_cached(%{"id" => id, "ip" => ip, "port" => port})
       when byte_size(id) == 20 and is_binary(ip) and is_integer(port) do
    case :inet.parse_address(String.to_charlist(ip)) do
      {:ok, addr} -> [{:node, id, addr, port}]
      _ -> []
    end
  end

  defp parse_cached(_), do: []

  defp drop_endpoint(table, ip, port) do
    %{table | buckets: Enum.map(table.buckets, &drop_node(&1, ip, port))}
  end

  defp drop_node(%{nodes: nodes} = bucket, ip, port) do
    %{bucket | nodes: Enum.reject(nodes, &match?({:node, _, ^ip, ^port}, &1))}
  end
end
