defmodule TorrentClient.DhtDiscoveryTest do
  @moduledoc """
  Peer discovery through DHT alone: a dead tracker plus a loopback DHT
  node serving a real loopback seed still downloads to completion. The
  coordinator needs no DHT branch — DHT peers arrive as plain peers
  through the shared announce path.
  """

  use ExUnit.Case, async: true

  import Mox
  setup :set_mox_private
  setup :verify_on_exit!

  import TorrentSeeds,
    only: [craft: 4, craft: 5, craft_private: 4, seed_for: 2, await_status: 4]

  alias TorrentClient.Session

  setup do
    sup = start_supervised!({DynamicSupervisor, strategy: :one_for_one})
    name = :"dht_discover_#{:erlang.unique_integer([:positive])}"
    tmp = Path.join(System.tmp_dir(), "kog28-dht-#{:erlang.unique_integer([:positive])}")
    File.mkdir_p!(tmp)
    on_exit(fn -> File.rm_rf!(tmp) end)

    %{sup: sup, name: name, tmp: tmp}
  end

  test "many hanging trackers do not drop DHT peers", %{sup: sup, tmp: tmp} do
    ports = hang_trackers(1_200)
    tiers = [Enum.map(ports, &"udp://127.0.0.1:#{&1}/announce")]

    {path, raw_info, data} =
      craft(tmp, "many", 1, "udp://127.0.0.1:9/announce", %{"announce-list" => tiers})

    base = Path.join(tmp, "many")
    seed = seed_for(raw_info, data)
    lan_seed = %{seed | ip_tuple: lan_ip()}
    ih = Torrent.info_hash(raw_info) |> Base.decode16!()
    {:ok, _, dht_port} = DhtNet.start_link(values: %{ih => [lan_seed]})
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
             dht_bootstrap_nodes: [{{127, 0, 0, 1}, dht_port}],
             dht_cache_path: Path.join(tmp, "dht-many.dat")
           ]},
          id: name
        )
      )

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :complete} = await_status(session, id, :complete, 30_000)
  end

  test "a private torrent ignores DHT peers", %{sup: sup, tmp: tmp} do
    {path, raw_info, data} = craft_private(tmp, "priv", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "priv")
    seed = seed_for(raw_info, data)
    lan_seed = %{seed | ip_tuple: lan_ip()}
    ih = Torrent.info_hash(raw_info) |> Base.decode16!()
    {:ok, _, dht_port} = DhtNet.start_link(values: %{ih => [lan_seed]})
    name = :"dht_priv_#{:erlang.unique_integer([:positive])}"

    session =
      start_supervised!(
        Supervisor.child_spec(
          {Session,
           [
             name: name,
             supervisor: sup,
             announce_timeout: 200,
             announce_retry_backoffs: [],
             dht: true,
             dht_name: :"#{name}_dht",
             dht_bootstrap_nodes: [{{127, 0, 0, 1}, dht_port}],
             dht_cache_path: Path.join(tmp, "dht-priv.dat")
           ]},
          id: name
        )
      )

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

    {:ok, _, dht_port} =
      DhtNet.start_link(
        values: %{(Torrent.info_hash(raw_info) |> Base.decode16!()) => [lan_seed]}
      )

    session =
      start_supervised!(
        Supervisor.child_spec(
          {Session,
           [
             name: name,
             supervisor: sup,
             announce_timeout: 200,
             announce_retry_backoffs: [50, 50],
             dht: true,
             dht_name: :"#{name}_dht",
             dht_bootstrap_nodes: [{{127, 0, 0, 1}, dht_port}],
             dht_cache_path: Path.join(tmp, "dht-cache.dat")
           ]},
          id: name
        )
      )

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :complete} = await_status(session, id, :complete, 15_000)
  end

  # Sockets that accept datagrams and never answer: every query
  # burns its full timeout, so the fan-out spans many batches.
  defp hang_trackers(n) do
    for _ <- 1..n do
      {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
      {:ok, port} = :inet.port(sock)
      {sock, port}
    end
    |> Enum.map(fn {sock, port} ->
      spawn_link(fn -> hang_loop(sock) end)
      port
    end)
  end

  defp hang_loop(sock) do
    case :gen_udp.recv(sock, 0, 10_000) do
      {:ok, _} -> hang_loop(sock)
      {:error, _} -> hang_loop(sock)
    end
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
