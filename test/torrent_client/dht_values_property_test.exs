defmodule TorrentClient.DhtValuesPropertyTest do
  @moduledoc """
  Split-value properties for DHT `get_peers` decoding. Each `values`
  entry parses as its own compact-peer blob: the encoding side is built
  with plain bitstring syntax in the test, independently of `Dht`, so a
  concatenation-then-parse implementation genuinely fails these.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  import Mox
  setup :set_mox_private
  setup :verify_on_exit!

  alias TorrentClient.{ClockMock, Dht, DhtLookup, UdpMock}

  defp virtual_clock(start \\ 0, step \\ 100) do
    {:ok, clock} = Agent.start_link(fn -> start end)
    stub(ClockMock, :monotonic_ms, fn -> Agent.get_and_update(clock, &{&1, &1 + step}) end)
  end

  # Always dialable: first octet outside loopback, link-local pair,
  # and multicast, so merged peers survive the usability filter and a
  # ghost would actually surface in the lookup result.
  defp usable_peer_gen do
    gen all(
          a <- integer(11..99),
          b <- integer(0..255),
          c <- integer(0..255),
          d <- integer(0..255),
          port <- integer(1..65_535)
        ) do
      {{a, b, c, d}, port}
    end
  end

  defp peer_gen do
    gen all(
          a <- integer(0..255),
          b <- integer(0..255),
          c <- integer(0..255),
          d <- integer(0..255),
          port <- integer(0..65_535)
        ) do
      {{a, b, c, d}, port}
    end
  end

  defp encode_peer({{a, b, c, d}, port}), do: <<a, b, c, d, port::16-big>>

  property "a peer split across values never reassembles" do
    check all({{a, b, c, d}, port} <- peer_gen(), k <- integer(1..5)) do
      {head, tail} = :erlang.split_binary(encode_peer({{a, b, c, d}, port}), k)

      # Concatenating first would decode the misaligned halves as the
      # peer; parsing each value alone drops both halves instead.
      assert {:error, _} = Dht.decode_peers(head)
      assert {:error, _} = Dht.decode_peers(tail)
    end
  end

  property "one peer per value round-trips" do
    check all(peers <- list_of(peer_gen(), min_length: 1, max_length: 10)) do
      blobs = Enum.map(peers, &encode_peer/1)

      decoded =
        Enum.flat_map(blobs, fn blob ->
          case Dht.decode_peers(blob) do
            {:ok, found} -> found
            {:error, _} -> []
          end
        end)

      expected = Enum.map(peers, fn {ip, port} -> %Peer{ip_tuple: ip, port: port} end)
      assert decoded == expected
    end
  end

  property "split values yield no peers through a real lookup" do
    check all(
            {{a, b, c, d}, port} <- usable_peer_gen(),
            k <- integer(1..5),
            max_runs: 25
          ) do
      virtual_clock()
      ih = :crypto.strong_rand_bytes(20)
      {head, tail} = :erlang.split_binary(encode_peer({{a, b, c, d}, port}), k)

      script = DhtSocketScript.new(%{respond: %{ih => [head, tail]}})
      DhtSocketScript.attach(UdpMock, script)

      # End to end through the merge path: concatenating first would
      # surface the cross-boundary peer; per-value parsing drops both
      # halves, so the lookup finds nothing.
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
  end

  property "a single value caps at fifty peers" do
    check all(peers <- list_of(peer_gen(), min_length: 51, max_length: 70)) do
      blob = Enum.map_join(peers, &encode_peer/1)

      assert {:ok, found} = Dht.decode_peers(blob)
      assert length(found) == 50
    end
  end
end
