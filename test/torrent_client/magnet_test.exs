defmodule TorrentClient.MagnetTest do
  use ExUnit.Case, async: true

  alias TorrentClient.Magnet

  @hex_hash "2fee37827d0b6dc81372a7affcd1e3dcb4110e64"
  @hash_bytes Base.decode16!(@hex_hash, case: :lower)

  test "parses a full magnet link" do
    uri =
      "magnet:?xt=urn:btih:#{@hex_hash}&dn=mint&tr=https://t.example/announce&tr=https://u.example/announce"

    assert Magnet.parse(uri) ==
             {:ok,
              %{
                info_hash: @hash_bytes,
                name: "mint",
                trackers: ["https://t.example/announce", "https://u.example/announce"]
              }}
  end

  test "accepts 32-char base32 info hashes" do
    b32 = Base.encode32(@hash_bytes, padding: false)

    assert Magnet.parse("magnet:?xt=urn:btih:#{b32}") ==
             {:ok, %{info_hash: @hash_bytes, name: nil, trackers: []}}
  end

  test "missing xt is an error" do
    assert Magnet.parse("magnet:?dn=mint") == {:error, :missing_xt}
  end

  test "a non-magnet URI is an error" do
    assert Magnet.parse("https://example.com/x.torrent") == {:error, :bad_magnet}
  end

  test "a malformed info hash is an error" do
    assert Magnet.parse("magnet:?xt=urn:btih:zzz") == {:error, :bad_info_hash}
  end
end
