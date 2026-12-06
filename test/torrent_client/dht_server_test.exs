defmodule TorrentClient.DhtServerTest do
  @moduledoc """
  The DHT node against scripted doubles: answers pings and routing
  queries, learns senders, persists the table through a scripted disk,
  and completes iterative lookups that return usable peers. No real
  UDP, no wall clock, no filesystem.
  """

  use ExUnit.Case, async: true

  import Mox
  setup :set_mox_private
  setup :verify_on_exit!

  alias TorrentClient.{ClockMock, Dht, DhtServer, DiskMock, UdpMock}

  defp virtual_clock(start \\ 0, step \\ 100) do
    {:ok, clock} = Agent.start_link(fn -> start end)
    stub(ClockMock, :monotonic_ms, fn -> Agent.get_and_update(clock, &{&1, &1 + step}) end)
  end

  defp scripted_fs(files \\ %{}) do
    {:ok, fs} = Agent.start_link(fn -> files end)

    stub(DiskMock, :mkdir_p, fn _path -> :ok end)
    stub(DiskMock, :read, fn path -> Agent.get(fs, &Map.fetch(&1, path)) end)

    stub(DiskMock, :write, fn path, data ->
      Agent.update(fs, &Map.put(&1, path, data))
      :ok
    end)

    fs
  end

  defp start_server(opts \\ []) do
    script = Keyword.get_lazy(opts, :script, fn -> DhtSocketScript.new() end)
    DhtSocketScript.attach(UdpMock, script)
    virtual_clock()

    name = :"dht_#{:erlang.unique_integer([:positive])}"

    server_opts =
      [
        name: name,
        port: 0,
        udp: UdpMock,
        clock: ClockMock,
        disk: DiskMock
      ] ++ Keyword.drop(opts, [:script])

    {:ok, pid} = DhtServer.start_link(server_opts)
    {name, pid, script}
  end

  # Ask the server as a remote node would, without any socket: drop the
  # query in its mailbox, sync the server past it with a port call, then
  # inspect only datagrams recorded after it. No polling, and an earlier
  # query's datagram can never match even on a transaction-id collision.
  defp query(server, script, method, args, id \\ :binary.copy(<<"Q">>, 20)) do
    txid = :crypto.strong_rand_bytes(2)
    before = length(DhtSocketScript.sent(script))

    send(
      server,
      {:udp, :fake_sock, {127, 0, 0, 1}, 9999,
       Dht.encode_query(txid, method, Map.put(args, "id", id))}
    )

    {:ok, _} = DhtServer.port(server)

    case script
         |> DhtSocketScript.sent()
         |> Enum.drop(before)
         |> Enum.find(&reply_for?(&1, txid)) do
      nil -> {:error, :timeout}
      {_ip, _port, _packet} = reply -> {:ok, reply}
    end
  end

  defp reply_for?({_ip, _port, packet}, txid) do
    case Dht.decode_packet(packet) do
      {:response, ^txid, _} -> true
      {:error_reply, ^txid, _, _} -> true
      _ -> false
    end
  end

  defp decode_reply({:ok, {_ip, _port, packet}}), do: Dht.decode_packet(packet)
  defp decode_reply({:error, reason}), do: {:error, reason}

  test "ping answers with the node id" do
    {server, _pid, script} = start_server()

    assert {:response, _txid, %{"id" => id}} =
             query(server, script, "ping", %{}) |> decode_reply()

    assert byte_size(id) == 20
  end

  test "find_node answers with known nodes" do
    {server, _pid, script} = start_server()
    seeker = :binary.copy(<<"S">>, 20)

    # Become known: one ping registers the sender.
    assert {:response, _, _} = query(server, script, "ping", %{}, seeker) |> decode_reply()

    assert {:response, _, %{"nodes" => nodes}} =
             query(
               server,
               script,
               "find_node",
               %{"target" => Dht.generate_id()},
               :binary.copy(<<"F">>, 20)
             )
             |> decode_reply()

    assert {:node, ^seeker, {127, 0, 0, 1}, 9999} =
             nodes |> Dht.decode_nodes() |> Enum.find(fn {:node, id, _, _} -> id == seeker end)
  end

  test "get_peers answers with nodes and announce_peer is refused" do
    {server, _pid, script} = start_server()

    assert {:response, _, %{"nodes" => _}} =
             query(server, script, "get_peers", %{"info_hash" => :crypto.strong_rand_bytes(20)})
             |> decode_reply()

    assert {:error_reply, _, 201, _} =
             query(server, script, "announce_peer", %{
               "info_hash" => :crypto.strong_rand_bytes(20)
             })
             |> decode_reply()
  end

  test "peers_for completes a lookup through scripted nodes" do
    # TEST-NET-1: passes the usable filter but is never dialed here.
    seed = %Peer{ip_tuple: {192, 0, 2, 1}, port: 9}
    ih = :crypto.strong_rand_bytes(20)

    script =
      DhtSocketScript.new(%{
        respond: %{ih => [Dht.encode_peers([seed])]}
      })

    {server, _pid, _script} =
      start_server(script: script, bootstrap_nodes: [{{127, 0, 0, 1}, 9_999}])

    task = DhtServer.peers_for(server, ih, lookup_timeout: 5_000, udp: UdpMock, clock: ClockMock)
    assert {:ok, %{peers: peers}} = Task.await(task, 10_000)
    assert seed in peers
  end

  test "malformed find_node target neither replies nor crashes the node" do
    {server, pid, script} = start_server()
    ref = Process.monitor(pid)

    assert {:error, :timeout} = query(server, script, "find_node", %{"target" => "x"})

    refute_receive {:DOWN, ^ref, :process, _, _}, 500
    assert {:response, _, %{"id" => _}} = query(server, script, "ping", %{}) |> decode_reply()
  end

  test "get_peers serves contacts closest to the requested hash" do
    # Server id is mid-range: nearest-self is B, nearest-zeros is A.
    {server, pid, script} =
      start_server(node_id: :binary.copy(<<128>>, 20))

    ref = Process.monitor(pid)
    a = :binary.copy(<<0>>, 20)
    b = :binary.copy(<<255>>, 20)

    query(server, script, "ping", %{}, a)
    query(server, script, "ping", %{}, b)

    assert {:response, _, %{"nodes" => nodes}} =
             query(server, script, "get_peers", %{"info_hash" => :binary.copy(<<0>>, 20)})
             |> decode_reply()

    assert binary_part(nodes, 0, 20) == a
    refute_receive {:DOWN, ^ref, :process, _, _}, 100
  end

  test "a stale failure report cannot eject a refreshed node" do
    {server, _pid, script} = start_server()
    id = :crypto.strong_rand_bytes(20)
    ep = {{127, 0, 0, 1}, 9999}

    # Fresh success, then a failure report from an older lookup.
    # Times are virtual-clock-relative: the server starts at 0.
    GenServer.cast(server, {:learn, [{:node, id, {127, 0, 0, 1}, 9999}], [], 1_000_000})
    GenServer.cast(server, {:learn, [], [ep], -1})
    {:ok, _} = DhtServer.port(server)

    assert {:response, _, %{"nodes" => nodes}} =
             query(server, script, "find_node", %{"target" => id}) |> decode_reply()

    assert Enum.any?(Dht.decode_nodes(nodes), fn
             {:node, got, {127, 0, 0, 1}, 9999} -> got == id
             _ -> false
           end)
  end

  test "a fresh failure report still ejects the endpoint" do
    {server, _pid, script} = start_server()
    id = :crypto.strong_rand_bytes(20)
    ep = {{127, 0, 0, 1}, 9998}

    GenServer.cast(server, {:learn, [{:node, id, {127, 0, 0, 1}, 9998}], [], 1_000_000})
    GenServer.cast(server, {:learn, [], [ep], 2_000_000})
    {:ok, _} = DhtServer.port(server)

    assert {:response, _, %{"nodes" => nodes}} =
             query(server, script, "find_node", %{"target" => id}) |> decode_reply()

    assert Dht.decode_nodes(nodes) == []
  end

  test "endpoints never seen alive are ejected on failure" do
    id = :crypto.strong_rand_bytes(20)

    {:ok, cache} =
      Bento.encode(%{
        "nodes" => [%{"id" => id, "ip" => "127.0.0.1", "port" => 9997}]
      })

    scripted_fs(%{"test/cold.dat" => cache})
    {server, _pid, script} = start_server(dht_cache_path: "test/cold.dat")
    # The cache gives the table a node the server never saw alive.
    assert :sys.get_state(server).last_seen == %{}

    GenServer.cast(server, {:learn, [], [{{127, 0, 0, 1}, 9997}], -1})
    {:ok, _} = DhtServer.port(server)

    assert {:response, _, %{"nodes" => nodes}} =
             query(server, script, "find_node", %{"target" => id}) |> decode_reply()

    assert Dht.decode_nodes(nodes) == []
  end

  test "a garbage cache file boots with an empty table" do
    scripted_fs(%{"test/cold.dat" => "not a term"})
    {server, _pid, _script} = start_server(dht_cache_path: "test/cold.dat")

    state = :sys.get_state(server)
    assert TorrentClient.DhtTable.size(state.table) == 0
    assert state.last_seen == %{}
  end

  test "a cache file with bad entries loads only the good ones" do
    good = :crypto.strong_rand_bytes(20)

    {:ok, cache} =
      Bento.encode(%{
        "nodes" => [
          %{"id" => good, "ip" => "127.0.0.1", "port" => 9991},
          %{"id" => good, "ip" => "not-an-ip", "port" => 9992},
          %{"id" => "short", "ip" => "127.0.0.1", "port" => 9993},
          "garbage"
        ]
      })

    scripted_fs(%{"test/cold.dat" => cache})
    {server, _pid, _script} = start_server(dht_cache_path: "test/cold.dat")

    assert TorrentClient.DhtTable.size(:sys.get_state(server).table) == 1
  end

  test "a cache larger than the table loads only what fits" do
    # A high node id keeps every low id in buckets far from our own,
    # which fill up and reject instead of splitting forever.
    own = :binary.copy(<<255>>, 20)

    nodes =
      for i <- 1..9, do: %{"id" => <<0::152>> <> <<i>>, "ip" => "127.0.0.1", "port" => 9_900 + i}

    {:ok, cache} = Bento.encode(%{"nodes" => nodes})
    scripted_fs(%{"test/cold.dat" => cache})
    {server, _pid, _script} = start_server(node_id: own, dht_cache_path: "test/cold.dat")

    assert TorrentClient.DhtTable.size(:sys.get_state(server).table) == 8
  end

  test "ejected endpoints leave no last_seen residue" do
    {server, _pid, _script} = start_server()
    id = :crypto.strong_rand_bytes(20)
    ep = {{127, 0, 0, 1}, 9996}

    GenServer.cast(server, {:learn, [{:node, id, {127, 0, 0, 1}, 9996}], [], 1_000_000})
    {:ok, _} = DhtServer.port(server)
    assert %{^ep => _} = :sys.get_state(server).last_seen

    GenServer.cast(server, {:learn, [], [ep], 2_000_000})
    {:ok, _} = DhtServer.port(server)
    assert :sys.get_state(server).last_seen == %{}
  end

  test "a lookup rebind drops the displaced endpoint's timestamp" do
    {server, _pid, _script} = start_server()
    id = :crypto.strong_rand_bytes(20)
    old_ep = {{127, 0, 0, 1}, 9995}
    new_ep = {{127, 0, 0, 1}, 9994}

    GenServer.cast(server, {:learn, [{:node, id, {127, 0, 0, 1}, 9995}], [], 1_000_000})
    {:ok, _} = DhtServer.port(server)
    assert %{^old_ep => _} = :sys.get_state(server).last_seen

    # Same id, new endpoint: the contact moves, the old timestamp must go.
    GenServer.cast(server, {:learn, [{:node, id, {127, 0, 0, 1}, 9994}], [], 2_000_000})
    {:ok, _} = DhtServer.port(server)
    assert %{^new_ep => _} = last = :sys.get_state(server).last_seen
    refute Map.has_key?(last, old_ep)
  end

  test "a lookup rebind keeps a still-shared endpoint's timestamp" do
    {server, _pid, _script} = start_server()
    a = :crypto.strong_rand_bytes(20)
    b = :crypto.strong_rand_bytes(20)
    ep = {{127, 0, 0, 1}, 9990}
    new_ep = {{127, 0, 0, 1}, 9989}

    GenServer.cast(
      server,
      {:learn, [{:node, a, {127, 0, 0, 1}, 9990}, {:node, b, {127, 0, 0, 1}, 9990}], [],
       1_000_000}
    )

    {:ok, _} = DhtServer.port(server)
    assert %{^ep => _} = :sys.get_state(server).last_seen

    GenServer.cast(server, {:learn, [{:node, a, {127, 0, 0, 1}, 9989}], [], 2_000_000})
    {:ok, _} = DhtServer.port(server)
    assert %{^ep => _, ^new_ep => _} = :sys.get_state(server).last_seen
  end

  test "a lookup report of our own id records nothing" do
    {server, _pid, _script} = start_server()
    own = :sys.get_state(server).node_id

    GenServer.cast(server, {:learn, [{:node, own, {127, 0, 0, 1}, 9993}], [], 1_000_000})
    {:ok, _} = DhtServer.port(server)
    assert :sys.get_state(server).last_seen == %{}
  end

  test "a ping rebind drops the displaced endpoint's timestamp" do
    {server, _pid, script} = start_server()
    id = :crypto.strong_rand_bytes(20)
    old_ep = {{127, 0, 0, 1}, 9992}
    new_ep = {{127, 0, 0, 1}, 9991}

    ping_from(script, server, {127, 0, 0, 1}, 9992, id)
    assert %{^old_ep => _} = :sys.get_state(server).last_seen

    ping_from(script, server, {127, 0, 0, 1}, 9991, id)
    assert %{^new_ep => _} = last = :sys.get_state(server).last_seen
    refute Map.has_key?(last, old_ep)
  end

  test "a ping rebind keeps a still-shared endpoint's timestamp" do
    {server, _pid, script} = start_server()
    a = :crypto.strong_rand_bytes(20)
    b = :crypto.strong_rand_bytes(20)
    ep = {{127, 0, 0, 1}, 9990}
    new_ep = {{127, 0, 0, 1}, 9989}

    ping_from(script, server, {127, 0, 0, 1}, 9990, a)
    ping_from(script, server, {127, 0, 0, 1}, 9990, b)
    assert %{^ep => _} = :sys.get_state(server).last_seen

    # Only a moves away: b still lives at the old endpoint, so its
    # timestamp must survive for failure-ejection to judge it fairly.
    ping_from(script, server, {127, 0, 0, 1}, 9989, a)
    assert %{^ep => _, ^new_ep => _} = :sys.get_state(server).last_seen
  end

  test "a ping with our own id records nothing" do
    {server, _pid, script} = start_server()
    own = :sys.get_state(server).node_id

    ping_from(script, server, {127, 0, 0, 1}, 9990, own)
    assert :sys.get_state(server).last_seen == %{}
  end

  # A raw inbound ping from an arbitrary endpoint (the query helper
  # always uses 9999). The port call syncs past the server's reply
  # and learn alike; only datagrams recorded after the ping can match.
  defp ping_from(script, server, ip, port, id) do
    txid = :crypto.strong_rand_bytes(2)
    before = length(DhtSocketScript.sent(script))
    send(server, {:udp, :fake_sock, ip, port, Dht.encode_query(txid, "ping", %{"id" => id})})
    {:ok, _} = DhtServer.port(server)

    assert Enum.any?(
             script |> DhtSocketScript.sent() |> Enum.drop(before),
             &reply_for?(&1, txid)
           )
  end

  test "supervised shutdown persists learned nodes" do
    fs = scripted_fs()
    name = :"dht_sup_#{:erlang.unique_integer([:positive])}"
    script = DhtSocketScript.new()
    DhtSocketScript.attach(UdpMock, script)
    virtual_clock()

    {:ok, sup} =
      Supervisor.start_link(
        [
          {DhtServer,
           [
             name: name,
             port: 0,
             dht_cache_path: "test/dht.dat",
             udp: UdpMock,
             clock: ClockMock,
             disk: DiskMock
           ]}
        ],
        strategy: :one_for_one
      )

    node = {:node, :crypto.strong_rand_bytes(20), {127, 0, 0, 1}, 9999}
    GenServer.cast(name, {:learn, [node], [], 1_000_000})
    # Sync past the queued learn before stopping: otherwise the
    # terminate runs first and there is nothing to persist.
    {:ok, _} = DhtServer.port(name)
    :ok = Supervisor.stop(sup)

    assert %{"nodes" => [%{"port" => 9999}]} =
             fs |> Agent.get(& &1) |> Map.fetch!("test/dht.dat") |> Bento.decode!()
  end

  test "peers_for reads empty when nobody answers" do
    {server, _pid, _script} = start_server()

    task =
      DhtServer.peers_for(server, :crypto.strong_rand_bytes(20),
        lookup_timeout: 1_000,
        udp: UdpMock,
        clock: ClockMock
      )

    assert {:ok, %{peers: []}} = Task.await(task, 5_000)
  end

  test "unanswered endpoints are reported for ejection" do
    # A numeric bootstrap endpoint needs no resolution, so the lookup
    # really queries it — and reports exactly it when nothing answers.
    {server, _pid, _script} = start_server(bootstrap_nodes: [{{127, 0, 0, 1}, 9_998}])

    task =
      DhtServer.peers_for(server, :crypto.strong_rand_bytes(20),
        lookup_timeout: 1_000,
        udp: UdpMock,
        clock: ClockMock
      )

    assert {:ok, %{peers: [], failed: [{{127, 0, 0, 1}, 9_998}]}} = Task.await(task, 5_000)
  end

  test "learned nodes persist across restarts" do
    fs = scripted_fs()
    cache = "test/roundtrip.dat"

    name1 = :"dht_c1_#{:erlang.unique_integer([:positive])}"
    script1 = DhtSocketScript.new()
    DhtSocketScript.attach(UdpMock, script1)
    virtual_clock()

    {:ok, _} =
      DhtServer.start_link(
        name: name1,
        port: 0,
        dht_cache_path: cache,
        udp: UdpMock,
        clock: ClockMock,
        disk: DiskMock
      )

    me = :binary.copy(<<"M">>, 20)

    nodes =
      for i <- 1..30 do
        {:node, :binary.copy(<<i>>, 20), {127, 0, 0, 1}, 6000 + i}
      end

    GenServer.cast(name1, {:learn, nodes})
    task = DhtServer.peers_for(name1, me, lookup_timeout: 100, udp: UdpMock, clock: ClockMock)
    Task.await(task, 5_000)
    GenServer.stop(name1)

    name2 = :"dht_c2_#{:erlang.unique_integer([:positive])}"
    script2 = DhtSocketScript.new()
    DhtSocketScript.attach(UdpMock, script2)
    virtual_clock()

    {:ok, _} =
      DhtServer.start_link(
        name: name2,
        port: 0,
        dht_cache_path: cache,
        udp: UdpMock,
        clock: ClockMock,
        disk: DiskMock
      )

    assert {:response, _, %{"nodes" => bin}} =
             query(name2, script2, "find_node", %{"target" => me}) |> decode_reply()

    assert byte_size(bin) > 0
    assert fs |> Agent.get(& &1) |> Map.has_key?(cache)
  end
end
