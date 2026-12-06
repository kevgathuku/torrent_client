defmodule TorrentClient.DhtLookupTest do
  @moduledoc """
  Lookup robustness against hostile networks: flooding peers and
  malformed responses must not wedge or crash the crawl. Everything
  runs on a scripted socket with virtual time — no real UDP, no
  wall-clock waits.
  """
  use ExUnit.Case, async: true

  import Mox
  setup :set_mox_private
  setup :verify_on_exit!

  alias TorrentClient.{ClockMock, Dht, DhtLookup, UdpMock}

  defp virtual_clock(start \\ 0, step \\ 100) do
    {:ok, clock} = Agent.start_link(fn -> start end)
    stub(ClockMock, :monotonic_ms, fn -> Agent.get_and_update(clock, &{&1, &1 + step}) end)
  end

  test "a flooding peer cannot wedge the lookup past its deadline" do
    virtual_clock()
    script = DhtSocketScript.new(%{fallback: {:ok, {{127, 0, 0, 1}, 1, :binary.copy(<<9>>, 40)}}})
    DhtSocketScript.attach(UdpMock, script)
    ih = :crypto.strong_rand_bytes(20)

    task =
      Task.async(fn ->
        DhtLookup.lookup(ih,
          node_id: :crypto.strong_rand_bytes(20),
          bootstrap: [{{127, 0, 0, 1}, 9_999}],
          table: [],
          timeout_ms: 1_000,
          udp: UdpMock,
          clock: ClockMock
        )
      end)

    # Instant: virtual time passes the deadline after a few collects
    # while the chatter never stops. Unfixed code spins here forever.
    assert {:ok, %{peers: []}} = Task.await(task, 5_000)
  end

  test "non-binary values entries are dropped without crashing" do
    virtual_clock()
    ih = :crypto.strong_rand_bytes(20)
    good = %Peer{ip_tuple: {1, 2, 3, 4}, port: 6881}
    bad = %Peer{ip_tuple: {0, 0, 0, 0}, port: 0}

    script =
      DhtSocketScript.new(%{
        respond: %{ih => [300, Dht.encode_peers([bad, good])]}
      })

    DhtSocketScript.attach(UdpMock, script)

    assert {:ok, %{peers: [^good], failed: []}} =
             DhtLookup.lookup(ih,
               node_id: :crypto.strong_rand_bytes(20),
               bootstrap: [{{127, 0, 0, 1}, 9_999}],
               table: [],
               timeout_ms: 2_000,
               udp: UdpMock,
               clock: ClockMock
             )
  end

  test "a peer split across values does not reassemble into a ghost" do
    virtual_clock()
    ih = :crypto.strong_rand_bytes(20)
    good = %Peer{ip_tuple: {1, 2, 3, 4}, port: 6881}
    <<head::binary-size(4), tail::binary-size(2)>> = Dht.encode_peers([good])

    script = DhtSocketScript.new(%{respond: %{ih => [head, tail]}})
    DhtSocketScript.attach(UdpMock, script)

    # Concatenating first would decode the 4+2 split as the good peer;
    # each value parses alone, so both misaligned halves drop and no
    # ghost peer enters the table.
    assert {:ok, %{peers: []}} =
             DhtLookup.lookup(ih,
               node_id: :crypto.strong_rand_bytes(20),
               bootstrap: [{{127, 0, 0, 1}, 9_999}],
               table: [],
               timeout_ms: 2_000,
               udp: UdpMock,
               clock: ClockMock
             )
  end

  test "hostnames resolve through the socket seam" do
    virtual_clock()
    script = DhtSocketScript.new()
    DhtSocketScript.attach(UdpMock, script)
    stub(UdpMock, :resolve, fn "router.example" -> {:ok, {127, 0, 0, 1}} end)
    ih = :crypto.strong_rand_bytes(20)

    assert {:ok, %{failed: [{{127, 0, 0, 1}, 6_881}]}} =
             DhtLookup.lookup(ih,
               node_id: :crypto.strong_rand_bytes(20),
               bootstrap: [{"router.example", 6_881}],
               table: [],
               timeout_ms: 500,
               udp: UdpMock,
               clock: ClockMock
             )

    assert [{_, _, query}] = DhtSocketScript.sent(script) |> Enum.take(-1)
    assert {:query, _, "get_peers", _} = Dht.decode_packet(query)
  end
end
