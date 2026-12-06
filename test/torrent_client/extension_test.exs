defmodule TorrentClient.ExtensionTest do
  use ExUnit.Case, async: true

  alias TorrentClient.Extension

  test "handshake id is BEP-10's zero" do
    assert Extension.handshake_id() == 0
  end

  test "encodes our extension map under m" do
    assert {:ok, bin} = Extension.encode_handshake(%{"ut_pex" => 2})
    assert {:ok, %{"m" => %{"ut_pex" => 2}}} = Bento.decode(bin)
  end

  test "zero ids encode as disabled, not omitted silently" do
    assert {:ok, bin} = Extension.encode_handshake(%{"ut_pex" => 0})
    assert {:ok, %{"m" => %{"ut_pex" => 0}}} = Bento.decode(bin)
  end

  test "decodes the peer map, ignoring unrelated keys" do
    payload = Bento.encode!(%{"m" => %{"ut_pex" => 2}, "p" => 6881, "v" => "Transmission 4.0"})
    assert Extension.decode_handshake(payload) == {:ok, %{"ut_pex" => 2}}
  end

  test "missing m decodes to no extensions" do
    assert Extension.decode_handshake(Bento.encode!(%{"p" => 6881})) == {:ok, %{}}
  end

  test "zero ids decode as disable markers for the merge" do
    payload = Bento.encode!(%{"m" => %{"ut_pex" => 0, "ut_metadata" => 1}})
    assert Extension.decode_handshake(payload) == {:ok, %{"ut_pex" => 0, "ut_metadata" => 1}}
  end

  test "out-of-range ids are dropped, valid ones kept" do
    payload = Bento.encode!(%{"m" => %{"ok" => 3, "big" => 256, "neg" => -1}})
    assert Extension.decode_handshake(payload) == {:ok, %{"ok" => 3}}
  end

  test "garbage entries are dropped, valid ones kept" do
    payload = Bento.encode!(%{"m" => %{"ok" => 3, "bad" => "x", "also-bad" => [1]}})
    assert Extension.decode_handshake(payload) == {:ok, %{"ok" => 3}}
  end

  test "non-bencoded payload is not an extension handshake" do
    assert Extension.decode_handshake("not bencoded") == {:ok, %{}}
  end

  test "non-binary input is rejected" do
    assert Extension.decode_handshake(nil) == {:error, :bad_ext_handshake}
  end
end
