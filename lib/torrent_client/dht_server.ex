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

  @doc "Start the node. Opts: `:name`, `:port` (default 0), `:node_id`, `:bootstrap_nodes`."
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
    snapshot = GenServer.call(server, :snapshot)

    Task.async(fn ->
      TorrentClient.DhtLookup.lookup(info_hash,
        node_id: snapshot.node_id,
        bootstrap: snapshot.bootstrap_nodes,
        table: snapshot.table_nodes,
        timeout_ms: Keyword.get(opts, :lookup_timeout, 15_000)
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
    port = Keyword.get(opts, :port, 0)
    node_id = Keyword.get(opts, :node_id, Dht.generate_id())

    {:ok, socket} = :gen_udp.open(port, [:binary, active: true])

    {:ok,
     %{
       socket: socket,
       node_id: node_id,
       table: DhtTable.new(node_id),
       bootstrap_nodes: Keyword.get(opts, :bootstrap_nodes, @default_bootstrap)
     }}
  end

  @impl true
  def handle_call(:snapshot, _from, state) do
    {:reply,
     %{
       node_id: state.node_id,
       bootstrap_nodes: state.bootstrap_nodes,
       table_nodes: DhtTable.closest(state.table, state.node_id, @closest_nodes)
     }, state}
  end

  def handle_call(:port, _from, state) do
    {:reply, :inet.port(state.socket), state}
  end

  @impl true
  def handle_cast({:learn, nodes}, state) when is_list(nodes) do
    {:noreply, %{state | table: Enum.reduce(nodes, state.table, &learn(&2, &1))}}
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

      {:query, txid, "find_node", %{"id" => id, "target" => target}} ->
        reply(state, ip, port, txid, %{
          "id" => state.node_id,
          "nodes" => nearby(state, target)
        })

        learn(state, id, ip, port)

      {:query, txid, "get_peers", %{"id" => id, "info_hash" => _ih}} ->
        reply(state, ip, port, txid, %{
          "id" => state.node_id,
          "nodes" => nearby(state, state.node_id)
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
    :gen_udp.send(state.socket, ip, port, Dht.encode_response(txid, values))
    state
  end

  defp reply_error(state, ip, port, txid) do
    :gen_udp.send(state.socket, ip, port, Dht.encode_error(txid, 201, "not implemented"))
    state
  end

  defp learn(state, id, ip, port) when byte_size(id) == 20 do
    case DhtTable.insert(state.table, {:node, id, ip, port}) do
      {:ok, table} -> %{state | table: table}
      {:full, table} -> %{state | table: table}
    end
  end

  defp learn(state, _id, _ip, _port), do: state

  defp learn(table, {:node, _id, _ip, _port} = node) do
    case DhtTable.insert(table, node) do
      {:ok, table} -> table
      {:full, table} -> table
    end
  end
end
