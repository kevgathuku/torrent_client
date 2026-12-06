defmodule HandshakeTest do
  use ExUnit.Case

  # Our reserved bits: BEP-10 extension and BEP-6 fast bits, like every serialize.
  @extensions <<0, 0, 0, 0, 0, 0x10, 0, 0x04>>

  test "correctly serializes the handshake" do
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"
    h = Handshake.init(info_hash, peer_id)
    assert Handshake.serialize(h) |> byte_size == 68
  end

  test "serializes BEP-3's exact protocol identifier" do
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"
    h = Handshake.init(info_hash, peer_id)
    # Lowercase 'p': strict peers drop anything else, so the bytes
    # themselves are asserted, not just the length.
    assert Handshake.serialize(h) ==
             <<19>> <> "BitTorrent protocol" <> @extensions <> info_hash <> peer_id
  end

  test "correctly deserializes a stream" do
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"
    # Zeroed peer bits: a legacy client with no extensions.
    peer_reserved = <<0, 0, 0, 0, 0, 0, 0, 0>>

    result =
      <<19, 66, 105, 116, 84, 111, 114, 114, 101, 110, 116, 32, 112, 114, 111, 116, 111, 99, 111,
        108>> <> peer_reserved <> info_hash <> peer_id

    assert Handshake.deserialize(result) ==
             {:ok, %Handshake{info_hash: info_hash, peer_id: peer_id, reserved: peer_reserved}}
  end

  test "returns error given an invalid stream" do
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"

    result =
      <<19, 66, 105, 116, 84, 111, 114, 114, 101, 110, 116, 32, 112, 114, 111, 116, 111, 99, 111,
        108>> <> @extensions <> info_hash <> peer_id <> peer_id

    assert Handshake.deserialize(result) == {:error, :invalid_byte_size}
  end

  test "advertises extension-protocol support in the reserved bits" do
    # BEP-10: bit 20 from the right, i.e. reserved_byte[5] & 0x10.
    # BEP-6 fast: third least significant bit of the last byte.
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"
    bytes = Handshake.init(info_hash, peer_id) |> Handshake.serialize()
    <<19, _::binary-size(19), reserved::binary-size(8), _::binary>> = bytes
    assert reserved == <<0, 0, 0, 0, 0, 0x10, 0, 0x04>>
  end

  test "exposes the peer's fast-extension bit" do
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"
    reserved = <<0, 0, 0, 0, 0, 0x10, 0, 0x04>>

    result =
      <<19>> <> "BitTorrent protocol" <> reserved <> info_hash <> peer_id

    assert {:ok, hs} = Handshake.deserialize(result)
    assert Handshake.supports_fast?(hs)
    refute Handshake.supports_fast?(%Handshake{info_hash: info_hash, peer_id: peer_id})
  end

  test "exposes the peer's reserved bits" do
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"
    reserved = <<0, 0, 0, 0, 0, 0x10, 0, 0>>

    result =
      <<19>> <> "BitTorrent protocol" <> reserved <> info_hash <> peer_id

    assert {:ok, hs} = Handshake.deserialize(result)
    assert hs.reserved == reserved
    assert Handshake.supports_extensions?(hs)
  end

  test "a peer without the bit has no extension support" do
    peer_id = "ffffffffffffffffffff"
    info_hash = "eeeeeeeeeeeeeeeeeeee"
    peer_reserved = <<0, 0, 0, 0, 0, 0, 0, 0>>

    result =
      <<19>> <> "BitTorrent protocol" <> peer_reserved <> info_hash <> peer_id

    assert {:ok, hs} = Handshake.deserialize(result)
    refute Handshake.supports_extensions?(hs)
  end

  test "rejects a bogus length prefix instead of crashing" do
    # pstrlen 0 in a 68-byte stream: the old match would raise MatchError.
    assert Handshake.deserialize(<<0>> <> :binary.copy(<<0>>, 67)) ==
             {:error, :bad_handshake}
  end
end
