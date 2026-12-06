defmodule TorrentClient.DhtLookupTest do
  @moduledoc """
  Lookup robustness against hostile networks: flooding peers and
  malformed responses must not wedge or crash the crawl.
  """
  # Sync module by design: the flood test saturates schedulers, which
  # would starve co-running async tests' timeouts.
  use ExUnit.Case, async: false

  alias TorrentClient.{Dht, DhtLookup}
  alias DhtNet

  @moduletag :capture_log

  test "non-binary values entries are dropped without crashing" do
    ih = :crypto.strong_rand_bytes(20)
    good = %Peer{ip_tuple: {1, 2, 3, 4}, port: 6881}
    bad = %Peer{ip_tuple: {0, 0, 0, 0}, port: 0}

    {:ok, _pid, port} =
      DhtNet.start_link(raw_values: %{ih => [300, Dht.encode_peers([bad, good])]})

    assert {:ok, %{peers: [^good]}} =
             DhtLookup.lookup(ih,
               node_id: :crypto.strong_rand_bytes(20),
               bootstrap: [{{127, 0, 0, 1}, port}],
               table: [],
               timeout_ms: 2_000
             )
  end

  test "a flooding peer cannot wedge the lookup past its deadline" do
    {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
    {:ok, port} = :inet.port(sock)
    ih = :crypto.strong_rand_bytes(20)
    test = self()

    # One sprayer only matches the consumer's pace (the queue random-
    # walks empty); oversubscribing the schedulers with a sprayer pool
    # keeps the queue behind the drops full, so a deadline-blind
    # collect would spin until the spray stops.
    spawn(fn -> spotter(sock, test, 4_000) end)

    t0 = System.monotonic_time(:millisecond)

    task =
      Task.async(fn ->
        DhtLookup.lookup(ih,
          node_id: :crypto.strong_rand_bytes(20),
          bootstrap: [{{127, 0, 0, 1}, port}],
          table: [],
          timeout_ms: 1_000
        )
      end)

    assert_receive :flooding, 5_000
    assert {:ok, %{peers: []}} = Task.await(task, 15_000)
    assert System.monotonic_time(:millisecond) - t0 < 3_500
  end

  # Learn the lookup's address from its first query, then spray noise
  # at it from a pool for the whole window: every packet decodes to
  # nothing, so a deadline-blind collect would spin until the spray
  # stops.
  defp spotter(sock, test, window_ms) do
    {:ok, {ip, port, _}} = :gen_udp.recv(sock, 0, 5_000)
    send(test, :flooding)
    deadline = System.monotonic_time(:millisecond) + window_ms

    # One socket serializes all senders on its port lock, so a shared
    # socket caps the pool at one sender's rate: each sprayer sends on
    # its own socket to actually outproduce the consumer.
    for _ <- 1..6 do
      spawn(fn ->
        {:ok, ssock} = :gen_udp.open(0, [:binary, active: false])
        spray(ssock, ip, port, deadline)
      end)
    end
  end

  defp spray(sock, ip, port, deadline) do
    if System.monotonic_time(:millisecond) < deadline do
      # Outrunning the consumer fills the buffer; dropped sends are
      # fine, the queue behind them stays full.
      _ = :gen_udp.send(sock, ip, port, :crypto.strong_rand_bytes(40))
      spray(sock, ip, port, deadline)
    end
  end
end
