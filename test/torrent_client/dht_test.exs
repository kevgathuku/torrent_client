defmodule TorrentClient.DhtTest do
  @moduledoc """
  BEP-5 wire codec: KRPC round-trips, compact node lists, and distance
  ordering — all pure, all hostile-input safe.
  """

  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TorrentClient.Dht

  test "query round-trips" do
    id = Dht.generate_id()
    packet = Dht.encode_query(<<1, 2>>, "ping", %{"id" => id})
    assert {:query, <<1, 2>>, "ping", %{"id" => ^id}} = Dht.decode_packet(packet)
  end

  test "response round-trips" do
    packet = Dht.encode_response(<<3, 4>>, %{"id" => Dht.generate_id(), "nodes" => <<>>})
    assert {:response, <<3, 4>>, %{"id" => _}} = Dht.decode_packet(packet)
  end

  test "error round-trips" do
    packet = Dht.encode_error(<<5, 6>>, 201, "nope")
    assert {:error_reply, <<5, 6>>, 201, "nope"} = Dht.decode_packet(packet)
  end

  test "garbage fails closed" do
    assert {:error, _} = Dht.decode_packet(<<"not bencoded">>)
    assert {:error, _} = Dht.decode_packet(<<>>)
    assert {:error, _} = Dht.decode_packet("d1:y1:qe")
    assert {:error, _} = Dht.decode_packet(Bento.encode!(%{"y" => "q"}))
    assert {:error, _} = Dht.decode_packet(:not_a_binary)
  end

  test "compact nodes round-trip; truncated tails are ignored" do
    nodes = [
      {:node, Dht.generate_id(), {1, 2, 3, 4}, 6_881},
      {:node, Dht.generate_id(), {5, 6, 7, 8}, 51_413}
    ]

    assert ^nodes = nodes |> Dht.encode_nodes() |> Dht.decode_nodes()
    assert [_] = Dht.decode_nodes(Dht.encode_nodes(Enum.take(nodes, 1)) <> <<1, 2, 3>>)
    assert [] = Dht.decode_nodes(<<1, 2, 3>>)
  end

  test "compact peers round-trip through the shared parser" do
    peers = [%Peer{ip_tuple: {9, 9, 9, 9}, port: 6_881}]
    assert {:ok, ^peers} = peers |> Dht.encode_peers() |> Dht.decode_peers()
    assert {:error, _} = Dht.decode_peers(<<1, 2, 3>>)
  end

  test "distance orders nodes toward the target" do
    target = :binary.copy(<<0>>, 20)
    near = :binary.copy(<<0>>, 19) <> <<1>>
    far = :binary.copy(<<255>>, 20)

    assert Dht.distance(near, target) < Dht.distance(far, target)
    assert Dht.distance(target, target) == 0
  end

  test "closest returns the nearest N" do
    target = :binary.copy(<<0>>, 20)

    nodes =
      for i <- [200, 3, 100, 1] do
        {:node, :binary.copy(<<i>>, 20), {127, 0, 0, 1}, i}
      end

    one = :binary.copy(<<1>>, 20)
    three = :binary.copy(<<3>>, 20)
    assert [{:node, ^one, _, _}, {:node, ^three, _, _}] = Dht.closest(nodes, target, 2)
  end

  property "every encoded query decodes back" do
    check all(
            txid <- binary(length: 2),
            method <- member_of(["ping", "find_node", "get_peers"]),
            id <- binary(length: 20)
          ) do
      packet = Dht.encode_query(txid, method, %{"id" => id})
      assert {:query, ^txid, ^method, %{"id" => ^id}} = Dht.decode_packet(packet)
    end
  end
end
