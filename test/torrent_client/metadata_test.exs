defmodule TorrentClient.MetadataTest do
  use ExUnit.Case, async: true

  alias TorrentClient.Metadata

  test "request encodes piece index" do
    assert Metadata.request(0) == Bento.encode!(%{"msg_type" => 0, "piece" => 0})
    assert {:request, 2} = Metadata.parse(Metadata.request(2))
  end

  test "data splits the dict from the trailing piece bytes" do
    bytes = :crypto.strong_rand_bytes(100)
    payload = Metadata.data(0, 100, bytes)

    assert {:data, 0, 100, ^bytes} = Metadata.parse(payload)
  end

  test "data validates the trailing length against the piece grid" do
    # Declared total 100 but carries 200 bytes: reject.
    bad =
      Bento.encode!(%{"msg_type" => 1, "piece" => 0, "total_size" => 100}) <>
        :binary.copy(<<0>>, 200)

    assert {:error, _} = Metadata.parse(bad)

    # Piece past the end of the metadata.
    past = Bento.encode!(%{"msg_type" => 1, "piece" => 5, "total_size" => 100}) <> <<0>>
    assert {:error, _} = Metadata.parse(past)
  end

  test "reject encodes piece index" do
    assert Metadata.reject(1) == Bento.encode!(%{"msg_type" => 2, "piece" => 1})
    assert {:reject, 1} = Metadata.parse(Metadata.reject(1))
  end

  test "garbage payloads are errors, never raises" do
    assert {:error, _} = Metadata.parse(<<"junk">>)
    assert {:error, _} = Metadata.parse(Bento.encode!(%{"msg_type" => 9, "piece" => 0}))
    assert {:error, _} = Metadata.parse(Bento.encode!(%{"msg_type" => 0}))
  end

  test "piece_count rounds the last short piece up" do
    assert Metadata.piece_count(32_769) == 3
    assert Metadata.piece_count(16_384) == 1
  end

  test "parse_handshake extracts the peer's metadata offer" do
    payload = Bento.encode!(%{"m" => %{"ut_metadata" => 3}, "metadata_size" => 25_000})
    assert Metadata.parse_handshake(payload) == {:ok, %{id: 3, size: 25_000}}

    assert Metadata.parse_handshake(Bento.encode!(%{"m" => %{}})) ==
             {:ok, %{id: nil, size: nil}}

    assert {:error, _} = Metadata.parse_handshake(<<"junk">>)
  end

  test "verify checks the sha1 against the info hash" do
    bytes = :crypto.strong_rand_bytes(100)
    hash = :crypto.hash(:sha, bytes)

    assert Metadata.verify(bytes, hash) == :ok
    assert {:error, :hash_mismatch} = Metadata.verify(bytes, :binary.copy(<<0>>, 20))
  end
end
