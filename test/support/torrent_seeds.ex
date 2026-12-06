defmodule TorrentSeeds do
  @moduledoc """
  Test-only loopback swarm: craft minimal `.torrent` files around random
  data and serve them over real TCP. Shared by session and CLI tests so
  neither duplicates the seed doubles.
  """

  alias PeerMessage.{
    AllowedFast,
    Bitfield,
    Extended,
    HaveNone,
    Interested,
    Piece,
    Request,
    Unchoke
  }

  @piece_length 16_384
  @seed_id String.duplicate("S", 20)

  def piece_length, do: @piece_length

  # Magnet seed: the first connection fetches metadata (BEP-9), later
  # ones serve pieces. The fetch must finish before the coordinator
  # dials, so connection order is deterministic. Returns the port.
  def seed_magnet(info_hash, metadata, data) do
    {listen, port} = listen!()
    spawn(fn -> magnet_loop(listen, info_hash, metadata, data, 1) end)
    port
  end

  # Reject-only metadata seed: offers the extension, then rejects
  # every request. Handshake carries the extension bit but not the
  # fast bit, so no HaveNone may arrive either.
  def seed_magnet_reject(info_hash) do
    {listen, port} = listen!()
    spawn(fn -> reject_loop(listen, info_hash) end)
    port
  end

  defp reject_loop(listen, info_hash) do
    {:ok, sock} = :gen_tcp.accept(listen, 10_000)
    reject_serve(sock, info_hash)
    reject_loop(listen, info_hash)
  end

  defp reject_serve(sock, info_hash) do
    {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
    {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)

    :ok =
      :gen_tcp.send(
        sock,
        <<19>> <> "BitTorrent protocol" <> <<0, 0, 0, 0, 0, 0x10, 0, 0>> <> info_hash <> @seed_id
      )

    {:ok, %Interested{}, <<>>} = magnet_recv(sock)
    {:ok, %Unchoke{}, <<>>} = magnet_recv(sock)
    {:ok, %Extended{ext_id: 0, payload: ours}, <<>>} = magnet_recv(sock)
    {:ok, %{"m" => %{"ut_metadata" => our_id}}} = Bento.decode(ours)

    {:ok, payload} =
      Bento.encode!(%{"m" => %{"ut_metadata" => 3}, "metadata_size" => 100})
      |> then(&{:ok, &1})

    :ok = magnet_send(sock, %Extended{ext_id: 0, payload: payload})
    # Nothing held: peers see the empty set and reroute at once.
    # No Unchoke follows, so piece requests never legally start.
    :ok = magnet_send(sock, %Bitfield{bits: <<>>})
    reject_drain(sock, our_id)
  end

  defp reject_drain(sock, our_id) do
    case magnet_recv(sock) do
      {:ok, %Extended{ext_id: 3, payload: req}, <<>>} ->
        {:request, 0} = TorrentClient.Metadata.parse(req)

        :ok =
          magnet_send(sock, %Extended{ext_id: our_id, payload: TorrentClient.Metadata.reject(0)})

        :gen_tcp.close(sock)

      {:ok, _other, <<>>} ->
        reject_drain(sock, our_id)

      {:error, _} ->
        :gen_tcp.close(sock)
    end
  end

  defp magnet_loop(listen, info_hash, metadata, data, n) do
    {:ok, sock} = :gen_tcp.accept(listen, 10_000)

    if n == 1 do
      magnet_metadata_seed(sock, info_hash, metadata)
    else
      magnet_piece_seed(sock, info_hash, data)
    end

    magnet_loop(listen, info_hash, metadata, data, n + 1)
  end

  defp magnet_metadata_seed(sock, info_hash, metadata) do
    {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
    {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
    :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @seed_id) |> Handshake.serialize())
    {:ok, %Interested{}, <<>>} = magnet_recv(sock)
    {:ok, %Unchoke{}, <<>>} = magnet_recv(sock)
    {:ok, %HaveNone{}, <<>>} = magnet_recv(sock)
    {:ok, %Extended{ext_id: 0, payload: ours}, <<>>} = magnet_recv(sock)
    {:ok, %{"m" => %{"ut_metadata" => our_id}}} = Bento.decode(ours)

    {:ok, payload} =
      Bento.encode!(%{"m" => %{"ut_metadata" => 3}, "metadata_size" => byte_size(metadata)})
      |> then(&{:ok, &1})

    :ok = magnet_send(sock, %Extended{ext_id: 0, payload: payload})
    magnet_serve_metadata(sock, metadata, 3, our_id)
  end

  defp magnet_serve_metadata(sock, metadata, req_id, resp_id) do
    Stream.iterate(0, &(&1 + 1))
    |> Enum.reduce_while(:ok, fn piece, :ok ->
      magnet_serve_piece(sock, metadata, req_id, resp_id, piece)
    end)
  end

  defp magnet_serve_piece(sock, metadata, req_id, resp_id, piece) do
    total = byte_size(metadata)

    case magnet_recv(sock) do
      {:ok, %Extended{ext_id: ^req_id, payload: req}, <<>>} ->
        {:request, ^piece} = TorrentClient.Metadata.parse(req)
        first = piece * TorrentClient.Metadata.piece_size()

        bytes =
          binary_part(metadata, first, min(TorrentClient.Metadata.piece_size(), total - first))

        :ok =
          magnet_send(sock, %Extended{
            ext_id: resp_id,
            payload: TorrentClient.Metadata.data(piece, total, bytes)
          })

        if first + byte_size(bytes) >= total, do: {:halt, :ok}, else: {:cont, :ok}

      _other ->
        {:halt, :ok}
    end
  end

  defp magnet_piece_seed(sock, info_hash, data) do
    {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
    {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
    :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @seed_id) |> Handshake.serialize())
    {:ok, %Interested{}, <<>>} = magnet_recv(sock)
    {:ok, %Unchoke{}, <<>>} = magnet_recv(sock)
    {:ok, %Extended{}, <<>>} = magnet_recv(sock)
    # The worker offers its canonical set: drain exactly those frames.
    Enum.each(
      TorrentClient.FastSet.generate({127, 0, 0, 1}, info_hash, length(data)),
      fn _ -> {:ok, %AllowedFast{}, <<>>} = magnet_recv(sock) end
    )

    total = length(data)
    :ok = magnet_send(sock, %Bitfield{bits: full_bits(total)})
    :ok = magnet_send(sock, %Unchoke{})
    magnet_serve_pieces(sock, data)
  end

  defp magnet_serve_pieces(sock, data) do
    case magnet_recv(sock) do
      {:ok, %Request{index: index, begin: begin, length: length}, <<>>} ->
        :ok =
          magnet_send(sock, %Piece{
            index: index,
            begin: begin,
            block: binary_part(Enum.at(data, index), begin, length)
          })

        magnet_serve_pieces(sock, data)

      {:error, _} ->
        :ok
    end
  end

  defp magnet_recv(sock) do
    with {:ok, <<length::32-big>>} <- :gen_tcp.recv(sock, 4, 5_000),
         {:ok, payload} <- :gen_tcp.recv(sock, length, 5_000) do
      PeerMessage.decode(<<length::32-big, payload::binary>>)
    end
  end

  defp magnet_send(sock, message) do
    {:ok, bytes} = PeerMessage.encode(message)
    :gen_tcp.send(sock, bytes)
  end

  # Minimal single-file .torrent around random data. `extra` merges
  # additional top-level keys (e.g. `%{"url-list" => [...]}` for webseed
  # torrents) without touching the info dict the hash covers.
  def craft(tmp, tag, pieces, announce \\ "http://127.0.0.1:9/announce", extra \\ %{}) do
    data = for _ <- 1..pieces, do: :crypto.strong_rand_bytes(@piece_length)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))

    raw_info = %{
      "piece length" => @piece_length,
      "name" => "#{tag}.bin",
      "length" => pieces * @piece_length,
      "pieces" => Enum.join(hashes)
    }

    bytes = Bento.encode!(Map.merge(%{"announce" => announce, "info" => raw_info}, extra))
    path = Path.join(tmp, "#{tag}.torrent")
    File.write!(path, bytes)
    {path, raw_info, data}
  end

  def info_hash(raw_info), do: raw_info |> Torrent.info_hash() |> Base.decode16!()

  # Same shape with the BEP-27 private flag set: tracker-only swarm.
  def craft_private(tmp, tag, pieces, announce \\ "http://127.0.0.1:9/announce") do
    {path, raw_info, data} = craft(tmp, tag, pieces, announce)
    private_info = Map.put(raw_info, "private", 1)
    bytes = Bento.encode!(%{"announce" => announce, "info" => private_info})
    File.write!(path, bytes)
    {path, private_info, data}
  end

  # Full seed: serves every piece on every connection.
  def seed_for(raw_info, data) do
    {listen, port} = listen!()
    spawn(fn -> seed_loop(listen, raw_info, data) end)
    %Peer{ip_tuple: {127, 0, 0, 1}, port: port}
  end

  # Accept-and-hang: the torrent stays downloading without completing.
  def blackhole do
    {listen, port} = listen!()

    spawn(fn ->
      case :gen_tcp.accept(listen, 10_000) do
        {:ok, sock} -> :gen_tcp.recv(sock, 0, 30_000)
        {:error, _} -> :ok
      end
    end)

    %Peer{ip_tuple: {127, 0, 0, 1}, port: port}
  end

  # Poll `Session.status/1` until `id` reaches `want`.
  def await_status(session, id, want, timeout \\ 15_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    poll_status(session, id, want, deadline)
  end

  defp poll_status(session, id, want, deadline) do
    found = Enum.find(TorrentClient.Session.status(session), &(&1.id == id))

    cond do
      found != nil and found.status == want ->
        found

      System.monotonic_time(:millisecond) > deadline ->
        raise "timed out waiting for #{want}: #{inspect(TorrentClient.Session.status(session))}"

      true ->
        Process.sleep(100)
        poll_status(session, id, want, deadline)
    end
  end

  defp listen! do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    {listen, port}
  end

  defp seed_loop(listen, raw_info, data) do
    case :gen_tcp.accept(listen, 10_000) do
      {:ok, sock} ->
        spawn(fn ->
          {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
          {:ok, %Handshake{info_hash: info_hash}} = Handshake.deserialize(bytes)
          true = info_hash == info_hash(raw_info)
          :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @seed_id) |> Handshake.serialize())
          {:ok, %Interested{}, <<>>} = recv_frame(sock)
          {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
          send_message(sock, %Bitfield{bits: full_bits(length(data))})
          send_message(sock, %Unchoke{})
          serve_all(sock, data)
        end)

        seed_loop(listen, raw_info, data)

      {:error, _} ->
        :ok
    end
  end

  defp recv_frame(sock) do
    with {:ok, <<length::32-big>>} <- :gen_tcp.recv(sock, 4, 5_000),
         {:ok, payload} <- :gen_tcp.recv(sock, length, 5_000) do
      PeerMessage.decode(<<length::32-big, payload::binary>>)
    end
  end

  defp send_message(sock, message) do
    {:ok, bytes} = PeerMessage.encode(message)
    :ok = :gen_tcp.send(sock, bytes)
  end

  defp full_bits(total), do: :binary.copy(<<0>>, div(total + 7, 8)) |> set_all(total)

  defp set_all(bits, total) do
    for i <- 0..(total - 1), reduce: bits do
      acc ->
        {head, tail} = :erlang.split_binary(acc, div(i, 8))
        <<byte, rest::binary>> = tail
        head <> <<Bitwise.bor(byte, Bitwise.bsr(0b10000000, rem(i, 8)))>> <> rest
    end
  end

  defp serve_all(sock, data) do
    case recv_frame(sock) do
      {:ok, %Request{} = request, <<>>} ->
        send_message(sock, %Piece{
          index: request.index,
          begin: request.begin,
          block: binary_part(Enum.at(data, request.index), request.begin, request.length)
        })

        serve_all(sock, data)

      # BEP-10 handshakes and other non-requests are not this seed's
      # business; the worker's exact sends are pinned in peer_worker_test.
      {:ok, _other, <<>>} ->
        serve_all(sock, data)

      {:error, _} ->
        :ok
    end
  end
end
