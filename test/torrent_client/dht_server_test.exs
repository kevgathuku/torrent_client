defmodule TorrentClient.DhtServerTest do
  @moduledoc """
  The DHT node against loopback scripted peers: answers pings and
  routing queries, learns senders, and completes iterative lookups that
  return usable peers.
  """

  use ExUnit.Case, async: true

  alias TorrentClient.{Dht, DhtServer}

  defp start_server(opts \\ []) do
    name = :"dht_#{:erlang.unique_integer([:positive])}"
    {:ok, _} = DhtServer.start_link([{:name, name} | opts])
    {:ok, port} = DhtServer.port(name)
    {name, port}
  end

  defp query(port, method, args, id \\ :binary.copy(<<"Q">>, 20)) do
    {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
    txid = :crypto.strong_rand_bytes(2)

    :ok =
      :gen_udp.send(
        sock,
        {127, 0, 0, 1},
        port,
        Dht.encode_query(txid, method, Map.put(args, "id", id))
      )

    result =
      case :gen_udp.recv(sock, 0, 2_000) do
        {:ok, {_, _, packet}} -> Dht.decode_packet(packet)
        {:error, reason} -> {:error, reason}
      end

    :gen_udp.close(sock)
    {txid, result}
  end

  test "ping answers with the node id" do
    {_name, port} = start_server()
    {txid, resp} = query(port, "ping", %{})
    assert {:response, ^txid, %{"id" => id}} = resp
    assert byte_size(id) == 20
  end

  test "find_node answers with known nodes" do
    {_name, port} = start_server()
    seeker = :binary.copy(<<"S">>, 20)

    # Become known: one ping registers the sender.
    {_, {:response, _, _}} = query(port, "ping", %{}, seeker)

    {txid, resp} =
      query(port, "find_node", %{"target" => Dht.generate_id()}, :binary.copy(<<"F">>, 20))

    assert {:response, ^txid, %{"nodes" => nodes}} = resp

    assert {:node, ^seeker, {127, 0, 0, 1}, _} =
             nodes |> Dht.decode_nodes() |> Enum.find(fn {:node, id, _, _} -> id == seeker end)
  end

  test "get_peers answers with nodes and announce_peer is refused" do
    {_name, port} = start_server()

    {txid, resp} = query(port, "get_peers", %{"info_hash" => :crypto.strong_rand_bytes(20)})
    assert {:response, ^txid, %{"nodes" => _}} = resp

    {txid2, resp2} = query(port, "announce_peer", %{"info_hash" => :crypto.strong_rand_bytes(20)})
    assert {:error_reply, ^txid2, 201, _} = resp2
  end

  test "peers_for completes a lookup through scripted nodes" do
    # TEST-NET-1: passes the usable filter but is never dialed here.
    seed = %Peer{ip_tuple: {192, 0, 2, 1}, port: 9}
    ih = :crypto.strong_rand_bytes(20)
    node_b_id = :binary.copy(<<"B">>, 20)

    {:ok, _, port_b} =
      DhtNet.start_link(id: node_b_id, values: %{ih => [seed]})

    node_a_id = :binary.copy(<<"A">>, 20)

    {:ok, _, _port_a} =
      DhtNet.start_link(
        id: node_a_id,
        nodes: [{:node, node_b_id, {127, 0, 0, 1}, port_b}]
      )

    {server, _} = start_server(bootstrap_nodes: [{{127, 0, 0, 1}, _port_a}])

    task = DhtServer.peers_for(server, ih, lookup_timeout: 5_000)
    assert {:ok, %{peers: peers}} = Task.await(task, 10_000)
    assert seed in peers
  end

  test "malformed find_node target neither replies nor crashes the node" do
    {server, port} = start_server()
    ref = Process.monitor(Process.whereis(server))

    {_txid, reply} = query(port, "find_node", %{"target" => "x"})
    assert {:error, :timeout} = reply

    refute_receive {:DOWN, ^ref, :process, _, _}, 500
    {_txid, {:response, _, %{"id" => _}}} = query(port, "ping", %{})
  end

  test "get_peers serves contacts closest to the requested hash" do
    # Server id is mid-range: nearest-self is B, nearest-zeros is A.
    {server, port} = start_server(node_id: :binary.copy(<<128>>, 20))
    ref = Process.monitor(Process.whereis(server))
    a = :binary.copy(<<0>>, 20)
    b = :binary.copy(<<255>>, 20)

    query(port, "ping", %{}, a)
    query(port, "ping", %{}, b)

    {_txid, {:response, _, %{"nodes" => nodes}}} =
      query(port, "get_peers", %{"info_hash" => :binary.copy(<<0>>, 20)})

    assert binary_part(nodes, 0, 20) == a
    refute_receive {:DOWN, ^ref, :process, _, _}, 100
  end

  test "a stale failure report cannot eject a refreshed node" do
    {server, port} = start_server()
    id = :crypto.strong_rand_bytes(20)
    ep = {{127, 0, 0, 1}, 9999}
    base = System.monotonic_time(:millisecond)

    # Fresh success, then a failure report from an older lookup.
    GenServer.cast(server, {:learn, [{:node, id, {127, 0, 0, 1}, 9999}], [], base})
    GenServer.cast(server, {:learn, [], [ep], base - 60_000})
    {:ok, _} = DhtServer.port(server)

    {_txid, {:response, _, %{"nodes" => nodes}}} =
      query(port, "find_node", %{"target" => id})

    assert Enum.any?(Dht.decode_nodes(nodes), fn
             {:node, got, {127, 0, 0, 1}, 9999} -> got == id
             _ -> false
           end)
  end

  test "a fresh failure report still ejects the endpoint" do
    {server, port} = start_server()
    id = :crypto.strong_rand_bytes(20)
    ep = {{127, 0, 0, 1}, 9998}
    base = System.monotonic_time(:millisecond)

    GenServer.cast(server, {:learn, [{:node, id, {127, 0, 0, 1}, 9998}], [], base})
    GenServer.cast(server, {:learn, [], [ep], base + 60_000})
    {:ok, _} = DhtServer.port(server)

    {_txid, {:response, _, %{"nodes" => nodes}}} =
      query(port, "find_node", %{"target" => id})

    assert Dht.decode_nodes(nodes) == []
  end

  test "supervised shutdown persists learned nodes" do
    dir = Path.join(System.tmp_dir(), "dht_sup_#{:erlang.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    cache = Path.join(dir, "dht.dat")

    name = :"dht_sup_#{:erlang.unique_integer([:positive])}"

    {:ok, sup} =
      Supervisor.start_link([{DhtServer, [name: name, port: 0, dht_cache_path: cache]}],
        strategy: :one_for_one
      )

    node = {:node, :crypto.strong_rand_bytes(20), {127, 0, 0, 1}, 9999}
    GenServer.cast(name, {:learn, [node], [], System.monotonic_time(:millisecond)})
    :ok = Supervisor.stop(sup)

    assert %{"nodes" => [%{"port" => 9999}]} = Bento.decode!(File.read!(cache))
  end

  test "peers_for reads empty when nobody answers" do
    {server, _} = start_server(bootstrap_nodes: [{{127, 0, 0, 1}, 1}])
    task = DhtServer.peers_for(server, :crypto.strong_rand_bytes(20), lookup_timeout: 1_000)
    assert {:ok, %{peers: []}} = Task.await(task, 5_000)
  end

  test "unanswered endpoints are reported for ejection" do
    {server, _} = start_server(bootstrap_nodes: [{{127, 0, 0, 1}, 1}])
    task = DhtServer.peers_for(server, :crypto.strong_rand_bytes(20), lookup_timeout: 1_000)
    assert {:ok, %{peers: [], failed: [{{127, 0, 0, 1}, 1}]}} = Task.await(task, 5_000)
  end

  test "learned nodes persist across restarts" do
    dir = Path.join(System.tmp_dir(), "dht_cache_#{:erlang.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    cache = Path.join(dir, "dht.dat")

    name1 = :"dht_c1_#{:erlang.unique_integer([:positive])}"
    {:ok, _} = DhtServer.start_link(name: name1, port: 0, dht_cache_path: cache)
    me = :binary.copy(<<"M">>, 20)

    nodes =
      for i <- 1..30 do
        {:node, :binary.copy(<<i>>, 20), {127, 0, 0, 1}, 6000 + i}
      end

    GenServer.cast(name1, {:learn, nodes})
    task = DhtServer.peers_for(name1, me, lookup_timeout: 100)
    Task.await(task, 5_000)
    GenServer.stop(name1)
    assert File.exists?(cache)

    name2 = :"dht_c2_#{:erlang.unique_integer([:positive])}"
    {:ok, _} = DhtServer.start_link(name: name2, port: 0, dht_cache_path: cache)
    {:ok, port} = DhtServer.port(name2)
    {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
    txid = :crypto.strong_rand_bytes(2)

    :ok =
      :gen_udp.send(
        sock,
        {127, 0, 0, 1},
        port,
        Dht.encode_query(txid, "find_node", %{"id" => me, "target" => me})
      )

    assert {:ok, {_, _, packet}} = :gen_udp.recv(sock, 0, 2_000)
    assert {:response, ^txid, %{"nodes" => bin}} = Dht.decode_packet(packet)
    assert byte_size(bin) > 0
  end
end
