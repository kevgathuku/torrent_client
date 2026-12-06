defmodule TorrentClient.SessionLookupTest do
  @moduledoc """
  Addressing over a torrents map: exact hex id, unique prefix, path
  fallback — all without a running session.
  """

  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TorrentClient.SessionLookup

  defp entry(raw, path), do: %{raw: raw, id: Base.encode16(raw), path: path}

  setup do
    # Fixed first bytes: ids start "01…" and "02…", so "0" is ambiguous
    # and "01" is unique, deterministically.
    a = entry(<<1>> <> :binary.copy(<<0>>, 19), "a.torrent")
    b = entry(<<2>> <> :binary.copy(<<0>>, 19), "b.torrent")

    %{a: a, b: b, torrents: %{a.raw => a, b.raw => b}}
  end

  test "exact hex id resolves", %{torrents: torrents, a: a} do
    assert {:ok, raw, ^a} = SessionLookup.find(torrents, a.id)
    assert raw == a.raw
  end

  test "a unique id prefix resolves", %{torrents: torrents, a: a} do
    assert {:ok, raw, ^a} = SessionLookup.find(torrents, "01")
    assert raw == a.raw
  end

  test "an ambiguous prefix fails closed", %{torrents: torrents} do
    assert {:error, :not_found} = SessionLookup.find(torrents, "0")
  end

  test "torrent path is the fallback", %{torrents: torrents, b: b} do
    assert {:ok, raw, ^b} = SessionLookup.find(torrents, "b.torrent")
    assert raw == b.raw
  end

  test "unknown id, unknown path, and empty table fail closed", %{a: a} do
    torrents = %{a.raw => a}
    assert {:error, :not_found} = SessionLookup.find(torrents, "ZZZ-not-an-id")
    assert {:error, :not_found} = SessionLookup.find(torrents, "missing.torrent")
    assert {:error, :not_found} = SessionLookup.find(%{}, a.id)
  end

  test "non-binary input fails closed", %{torrents: torrents} do
    assert {:error, :not_found} = SessionLookup.find(torrents, :atom)
    assert {:error, :not_found} = SessionLookup.find(torrents, 123)
    assert {:error, :not_found} = SessionLookup.find(torrents, nil)
  end

  property "exact ids always resolve" do
    check all(raws <- list_of(binary(length: 20), min_length: 1, max_length: 8)) do
      raws = Enum.uniq(raws)
      torrents = Map.new(raws, fn raw -> {raw, entry(raw, "p.torrent-#{Base.encode16(raw)}")} end)

      for raw <- raws do
        assert {:ok, ^raw, _} = SessionLookup.find(torrents, Base.encode16(raw))
      end
    end
  end

  property "shared prefixes fail closed" do
    check all(
            head <- binary(length: 1),
            tail_a <- binary(length: 19),
            tail_b <- binary(length: 19)
          ) do
      a_raw = head <> tail_a
      b_raw = head <> tail_b

      if a_raw != b_raw do
        prefix = String.slice(Base.encode16(head), 0, 2)
        torrents = %{a_raw => entry(a_raw, "a.torrent"), b_raw => entry(b_raw, "b.torrent")}
        assert {:error, :not_found} = SessionLookup.find(torrents, prefix)
      end
    end
  end
end
