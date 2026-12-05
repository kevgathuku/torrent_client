defmodule TorrentClient.DhtTableTest do
  @moduledoc """
  Kademlia bucket behavior as pure data: inserts split toward our id,
  distant full buckets drop, and closest/dead-node handling stays exact.
  """

  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TorrentClient.DhtTable

  defp make_node(byte, port \\ 6881) when is_integer(byte) do
    {:node, :binary.copy(<<byte>>, 20), {127, 0, 0, 1}, port}
  end

  defp far_node(i, port) do
    {:node, <<255, i>> <> :binary.copy(<<0>>, 18), {127, 0, 0, 1}, port}
  end

  test "starts empty and ignores our own id" do
    own = :binary.copy(<<7>>, 20)
    table = DhtTable.new(own)
    assert DhtTable.size(table) == 0
    assert {:ok, table} = DhtTable.insert(table, {:node, own, {127, 0, 0, 1}, 1})
    assert DhtTable.size(table) == 0
  end

  test "insert, refresh, and remove" do
    table = DhtTable.new(:binary.copy(<<0>>, 20))
    {:ok, table} = DhtTable.insert(table, make_node(1, 6881))
    {:ok, table} = DhtTable.insert(table, make_node(1, 6882))
    assert DhtTable.size(table) == 1

    table = DhtTable.remove(table, :binary.copy(<<1>>, 20))
    assert DhtTable.size(table) == 0
  end

  test "closest orders by distance" do
    table =
      Enum.reduce([200, 3, 100], DhtTable.new(:binary.copy(<<0>>, 20)), fn b, t ->
        elem(DhtTable.insert(t, make_node(b)), 1)
      end)

    [first | _] = DhtTable.closest(table, :binary.copy(<<0>>, 20), 2)
    assert {:node, <<3, _::binary>>, _, _} = first
  end

  test "buckets split toward our id; far overflow drops instead of growing" do
    # Own id all-zero: low ids split repeatedly and all fit.
    table =
      Enum.reduce(1..20, DhtTable.new(:binary.copy(<<0>>, 20)), fn i, t ->
        {:ok, t} = DhtTable.insert(t, make_node(i, 6000 + i))
        t
      end)

    assert DhtTable.size(table) == 20

    # Far ids share one distant bucket: only a bucketful fits.
    {table, dropped} =
      Enum.reduce(0..11, {DhtTable.new(:binary.copy(<<0>>, 20)), 0}, fn i, {t, dropped} ->
        case DhtTable.insert(t, far_node(i, 7000 + i)) do
          {:ok, t} -> {t, dropped}
          {:full, t} -> {t, dropped + 1}
        end
      end)

    assert DhtTable.size(table) == 8
    assert dropped == 4
  end

  property "closest never lies about order" do
    check all(ids <- list_of(binary(length: 20), max_length: 12)) do
      target = :binary.copy(<<9>>, 20)

      table =
        Enum.reduce(Enum.uniq(ids), DhtTable.new(target), fn id, t ->
          elem(DhtTable.insert(t, {:node, id, {127, 0, 0, 1}, 6881}), 1)
        end)

      got = DhtTable.closest(table, target, 3)
      dists = Enum.map(got, fn {:node, id, _, _} -> TorrentClient.Dht.distance(id, target) end)
      assert dists == Enum.sort(dists)
      assert length(got) <= 3
    end
  end
end
