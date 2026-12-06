defmodule TorrentClient.DhtDiscoveryTest do
  @moduledoc """
  Peer discovery through DHT alone, end to end: the DHT socket is
  scripted and time is virtual, while the seed speaks real TCP. The
  coordinator needs no DHT branch — DHT peers arrive as plain peers
  through the shared announce path.
  """

  # The DHT announce worker is spawned unlinked, so private-mode test
  # doubles cannot see it through $callers; global mode makes the
  # scripted transport visible to the whole announce subtree. This
  # module runs synchronously (async: false), so its global stubs
  # cannot leak into concurrently running tests.
  use ExUnit.Case, async: false

  import Mox
  setup :set_mox_global
  setup :verify_on_exit!

  import TorrentSeeds,
    only: [craft: 4, craft: 5, craft_private: 4, seed_for: 2, await_status: 4]

  alias TorrentClient.{ClockMock, Dht, Session, UdpMock}

  setup do
    sup = start_supervised!({DynamicSupervisor, strategy: :one_for_one})
    name = :"dht_discover_#{:erlang.unique_integer([:positive])}"
    tmp = Path.join(System.tmp_dir(), "kog28-dht-#{:erlang.unique_integer([:positive])}")
    File.mkdir_p!(tmp)
    on_exit(fn -> File.rm_rf!(tmp) end)

    %{sup: sup, name: name, tmp: tmp}
  end

  defp virtual_clock(start \\ 0, step \\ 100) do
    {:ok, clock} = Agent.start_link(fn -> start end)
    stub(ClockMock, :monotonic_ms, fn -> Agent.get_and_update(clock, &{&1, &1 + step}) end)
  end

  # Scripted DHT transport for one session: values served for the
  # torrent's info-hash, trackers dead. Returns the script agent.
  defp scripted_dht(values) do
    virtual_clock()
    script = DhtSocketScript.new(%{respond: values})
    DhtSocketScript.attach(UdpMock, script)
    stub(UdpMock, :exchange, fn _, _, _, _, _ -> {:error, :no_tracker} end)
    script
  end

  defp start_session_with_dht(sup, name, tmp, cache, extra \\ []) do
    opts =
      Keyword.merge(
        [
          name: name,
          supervisor: sup,
          announce_timeout: 200,
          announce_retry_backoffs: [50, 50],
          dht: true,
          dht_name: :"#{name}_dht",
          dht_bootstrap_nodes: [{{127, 0, 0, 1}, 9_999}],
          dht_cache_path: Path.join(tmp, cache),
          udp: UdpMock,
          clock: ClockMock
        ],
        extra
      )

    start_supervised!(Supervisor.child_spec({Session, opts}, id: name))
  end

  test "many hanging trackers do not drop DHT peers", %{sup: sup, tmp: tmp} do
    tiers = [for(i <- 1..1_200, do: "udp://hang-#{i}.example:6881/announce")]

    {path, raw_info, data} =
      craft(tmp, "many", 1, "udp://127.0.0.1:9/announce", %{"announce-list" => tiers})

    base = Path.join(tmp, "many")
    seed = seed_for(raw_info, data)
    lan_seed = %{seed | ip_tuple: lan_ip()}
    ih = Torrent.info_hash(raw_info) |> Base.decode16!()

    scripted_dht(%{ih => [Dht.encode_peers([lan_seed])]})
    name = :"dht_many_#{:erlang.unique_integer([:positive])}"

    session =
      start_supervised!(
        Supervisor.child_spec(
          {Session,
           [
             name: name,
             supervisor: sup,
             announce_timeout: 50,
             announce_retry_backoffs: [],
             dht: true,
             dht_name: :"#{name}_dht",
             dht_bootstrap_nodes: [{{127, 0, 0, 1}, 9_999}],
             dht_cache_path: Path.join(tmp, "dht-many.dat"),
             udp: UdpMock,
             clock: ClockMock
           ]},
          id: name
        )
      )

    # Every tracker query hangs until the per-query timeout kills it:
    # 150 batches at 50 ms each outlast the old fixed wait, while DHT
    # peers (scripted, instant) must still land.
    stub(UdpMock, :exchange, fn _, _, _, _, _ -> Process.sleep(:infinity) end)

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :complete} = await_status(session, id, :complete, 30_000)
  end

  test "a private torrent ignores DHT peers", %{sup: sup, tmp: tmp} do
    {path, raw_info, data} = craft_private(tmp, "priv", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "priv")
    seed = seed_for(raw_info, data)
    lan_seed = %{seed | ip_tuple: lan_ip()}
    ih = Torrent.info_hash(raw_info) |> Base.decode16!()
    scripted_dht(%{ih => [Dht.encode_peers([lan_seed])]})
    name = :"dht_priv_#{:erlang.unique_integer([:positive])}"
    session = start_session_with_dht(sup, name, tmp, "dht-priv.dat", announce_retry_backoffs: [])

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :exhausted} = await_status(session, id, :exhausted, 15_000)
  end

  test "a trackerless torrent completes through DHT-discovered peers", %{
    sup: sup,
    name: name,
    tmp: tmp
  } do
    {path, raw_info, data} = craft(tmp, "dht", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "dht")
    seed = seed_for(raw_info, data)

    # DHT values must be dialable to complete: loopback is filtered by
    # design, so serve the seed on the LAN address (the seed listens
    # on all interfaces).
    lan = lan_ip()
    lan_seed = %{seed | ip_tuple: lan}
    ih = Torrent.info_hash(raw_info) |> Base.decode16!()
    scripted_dht(%{ih => [Dht.encode_peers([lan_seed])]})
    session = start_session_with_dht(sup, name, tmp, "dht-cache.dat")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :complete} = await_status(session, id, :complete, 15_000)
  end

  # First non-loopback IPv4: the only self-dialable address the DHT
  # filter lets through. Flunks loudly when the sandbox has none
  # instead of silently testing nothing.
  defp lan_ip do
    {:ok, ifaddrs} = :inet.getifaddrs()

    ifaddrs
    |> Enum.flat_map(fn {_, opts} -> Keyword.get_values(opts, :addr) end)
    |> Enum.find(fn
      {127, _, _, _} -> false
      {0, 0, 0, 0} -> false
      ip when tuple_size(ip) == 4 -> true
      _ -> false
    end)
    |> case do
      nil -> flunk("no non-loopback IPv4 interface for the DHT seed")
      ip -> ip
    end
  end
end
