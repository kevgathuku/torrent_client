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

  import TorrentSeeds, only: [craft: 4, seed_for: 2, await_status: 4]

  alias TorrentClient.Session

  setup do
    sup = start_supervised!({DynamicSupervisor, strategy: :one_for_one})
    name = :"dht_discover_#{:erlang.unique_integer([:positive])}"
    tmp = Path.join(System.tmp_dir(), "kog28-dht-#{:erlang.unique_integer([:positive])}")
    File.mkdir_p!(tmp)
    on_exit(fn -> File.rm_rf!(tmp) end)

    %{sup: sup, name: name, tmp: tmp}
  end

  test "a trackerless torrent completes through DHT-discovered peers", %{
    sup: sup,
    name: name,
    tmp: tmp
  } do
    {path, raw_info, data} = craft(tmp, "dht", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "dht")
    seed = seed_for(raw_info, data)

    {:ok, _, dht_port} =
      DhtNet.start_link(values: %{(Torrent.info_hash(raw_info) |> Base.decode16!()) => [seed]})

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
end
