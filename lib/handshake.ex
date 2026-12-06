defmodule Handshake do
  @moduledoc """
  BEP-3 handshake codec: 68-byte greeting with the peer's info-hash.
  """

  # BEP-3's exact identifier: lowercase 'p'. Strict peers (Transmission)
  # drop the handshake otherwise; our own seeds accept anything, which
  # is why only a real client caught this.
  @protocol "BitTorrent protocol"
  # Our reserved bits, always advertised: BEP-10 extension protocol,
  # bit 20 from the right (reserved_byte[5] & 0x10), and BEP-6 fast
  # extension, third least significant bit of the last byte.
  @capabilities <<0, 0, 0, 0, 0, 0x10, 0, 0x04>>
  @extension_bit_mask 0x10
  @extension_bit_byte 5
  @fast_bit_mask 0x04
  @fast_bit_byte 7

  @protocol_length byte_size(@protocol)

  @enforce_keys [:info_hash, :peer_id]
  defstruct [:info_hash, :peer_id, reserved: <<0, 0, 0, 0, 0, 0, 0, 0>>]

  @doc "Whether the peer's handshake advertised BEP-10 support."
  def supports_extensions?(%__MODULE__{reserved: reserved}) do
    :binary.at(reserved, @extension_bit_byte) |> Bitwise.band(@extension_bit_mask) != 0
  end

  @doc "Whether the peer's handshake advertised BEP-6 fast support."
  def supports_fast?(%__MODULE__{reserved: reserved}) do
    :binary.at(reserved, @fast_bit_byte) |> Bitwise.band(@fast_bit_mask) != 0
  end

  def init(info_hash, peer_id) do
    %Handshake{info_hash: info_hash, peer_id: peer_id}
  end

  @doc """
  Generate a handshake message to send to peers
  """
  def serialize(%__MODULE__{info_hash: info_hash, peer_id: peer_id})
      when byte_size(info_hash) == 20 and byte_size(peer_id) == 20 do
    <<@protocol_length>> <> @protocol <> @capabilities <> info_hash <> peer_id
  end

  @doc """
  Parses a handshake from a stream
  """
  def deserialize(<<plen::8, rest::binary>>) when byte_size(rest) == 67 do
    if plen == @protocol_length do
      <<_protocol::binary-size(^plen), reserved::binary-size(8), info_hash::binary-size(20),
        peer_id::binary-size(20)>> = rest

      {:ok, %Handshake{info_hash: info_hash, peer_id: peer_id, reserved: reserved}}
    else
      {:error, :bad_handshake}
    end
  end

  def deserialize(_stream) do
    {:error, :invalid_byte_size}
  end
end
