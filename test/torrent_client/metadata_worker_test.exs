defmodule TorrentClient.MetadataWorkerTest do
  use ExUnit.Case, async: true

  alias TorrentClient.MetadataWorker

  @peer_id String.duplicate("T", 20)
  @fake_id String.duplicate("F", 20)

  setup do
    %{info_hash: :crypto.strong_rand_bytes(20)}
  end

  test "fetches pieces and reports verified metadata", _ctx do
    metadata = :crypto.strong_rand_bytes(20_000)
    info_hash = :crypto.hash(:sha, metadata)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
      {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
      :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
      {:ok, %PeerMessage.Interested{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.Unchoke{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.HaveNone{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.Extended{ext_id: 0, payload: ours}, <<>>} = recv_frame(sock)
      {:ok, %{"m" => %{}}} = Bento.decode(ours)

      {:ok, payload} =
        Bento.encode!(%{"m" => %{"ut_metadata" => 3}, "metadata_size" => byte_size(metadata)})
        |> then(&{:ok, &1})

      send_message(sock, %PeerMessage.Extended{ext_id: 0, payload: payload})
      serve_metadata(sock, metadata, 3)
      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      send(parent, :seed_done)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      MetadataWorker.start_link(
        peer: %Peer{ip_tuple: {127, 0, 0, 1}, port: port},
        info_hash: info_hash,
        recv_timeout: 2_000,
        report_to: parent
      )

    assert_receive {:metadata_complete, ^pid, ^metadata}, 5_000
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :seed_done, 5_000
  end

  test "wrong peer info-hash stops without requesting", %{info_hash: _info_hash} do
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, _} = :gen_tcp.recv(sock, 68, 5_000)

      :ok =
        :gen_tcp.send(
          sock,
          Handshake.init(:crypto.strong_rand_bytes(20), @fake_id) |> Handshake.serialize()
        )

      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      MetadataWorker.start_link(
        peer: %Peer{ip_tuple: {127, 0, 0, 1}, port: port},
        info_hash: :crypto.strong_rand_bytes(20),
        recv_timeout: 2_000
      )

    assert_receive {:EXIT, ^pid, :info_hash_mismatch}, 5_000
  end

  test "reject stops for a fresh peer", %{info_hash: info_hash} do
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, _} = :gen_tcp.recv(sock, 68, 5_000)
      :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
      {:ok, %PeerMessage.Interested{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.Unchoke{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.HaveNone{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.Extended{}, <<>>} = recv_frame(sock)

      {:ok, payload} =
        Bento.encode!(%{"m" => %{"ut_metadata" => 3}, "metadata_size" => 100})
        |> then(&{:ok, &1})

      send_message(sock, %PeerMessage.Extended{ext_id: 0, payload: payload})
      {:ok, %PeerMessage.Extended{ext_id: 3, payload: req}, <<>>} = recv_frame(sock)
      {:request, 0} = TorrentClient.Metadata.parse(req)

      send_message(sock, %PeerMessage.Extended{
        ext_id: 3,
        payload: TorrentClient.Metadata.reject(0)
      })

      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      MetadataWorker.start_link(
        peer: %Peer{ip_tuple: {127, 0, 0, 1}, port: port},
        info_hash: info_hash,
        recv_timeout: 2_000
      )

    assert_receive {:EXIT, ^pid, :metadata_reject}, 5_000
  end

  test "a peer without the extension exits before requesting", %{info_hash: info_hash} do
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, _} = :gen_tcp.recv(sock, 68, 5_000)
      :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
      {:ok, %PeerMessage.Interested{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.Unchoke{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.HaveNone{}, <<>>} = recv_frame(sock)
      {:ok, %PeerMessage.Extended{}, <<>>} = recv_frame(sock)

      {:ok, payload} = Bento.encode!(%{"m" => %{}}) |> then(&{:ok, &1})
      send_message(sock, %PeerMessage.Extended{ext_id: 0, payload: payload})
      # No metadata request may follow: the worker must be gone.
      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      MetadataWorker.start_link(
        peer: %Peer{ip_tuple: {127, 0, 0, 1}, port: port},
        info_hash: info_hash,
        recv_timeout: 2_000
      )

    assert_receive {:EXIT, ^pid, :no_metadata_extension}, 5_000
  end

  defp listen! do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    {listen, port}
  end

  defp recv_frame(sock) do
    {:ok, <<length::32-big>>} = :gen_tcp.recv(sock, 4, 5_000)
    {:ok, bytes} = :gen_tcp.recv(sock, length, 5_000)
    PeerMessage.decode(<<length::32-big>> <> bytes)
  end

  defp send_message(sock, message) do
    {:ok, bytes} = PeerMessage.encode(message)
    :ok = :gen_tcp.send(sock, bytes)
  end

  defp serve_metadata(sock, metadata, ext_id) do
    Stream.iterate(0, &(&1 + 1))
    |> Enum.reduce_while(:ok, fn piece, :ok ->
      serve_metadata_piece(sock, metadata, ext_id, piece)
    end)
  end

  defp serve_metadata_piece(sock, metadata, ext_id, piece) do
    total = byte_size(metadata)

    case recv_frame(sock) do
      {:ok, %PeerMessage.Extended{ext_id: ^ext_id, payload: req}, <<>>} ->
        {:request, ^piece} = TorrentClient.Metadata.parse(req)
        first = piece * TorrentClient.Metadata.piece_size()

        bytes =
          binary_part(metadata, first, min(TorrentClient.Metadata.piece_size(), total - first))

        send_message(sock, %PeerMessage.Extended{
          ext_id: ext_id,
          payload: TorrentClient.Metadata.data(piece, total, bytes)
        })

        if first + byte_size(bytes) >= total, do: {:halt, :ok}, else: {:cont, :ok}

      other ->
        {:halt, other}
    end
  end
end
