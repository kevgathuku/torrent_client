defmodule TorrentClient.MetadataWorker do
  @moduledoc """
  Fetches torrent metadata (BEP-9) from one peer over a short-lived
  plaintext connection: handshake, extension handshake, then sequential
  metadata-piece requests until the advertised size assembles and the
  SHA-1 matches the info hash.

  Reports `{:metadata_complete, pid, bytes}` and stops `:normal`.
  Anything else — reject, timeout, a peer without the extension, a
  hash mismatch — stops with a reason so the coordinator tries the
  next peer.

  Plaintext only: metadata is kilobytes fetched once, and the piece
  workers that follow negotiate MSE. A peer that requires encryption
  for metadata simply fails this worker and is retried by another.
  """

  use GenServer

  alias PeerMessage.{Bitfield, Extended, HaveAll, HaveNone, Interested, Unchoke}
  alias TorrentClient.{Extension, Metadata}

  @handshake_size 68
  @max_frame_size Metadata.piece_size() + 512
  @max_skips 10
  # Our receive id: ids are per-sender namespaces, so requests ride
  # the peer's advertised id while responses arrive on ours.
  @our_ut_metadata_id 1
  # Info dicts are kilobytes; 16 MiB (1024 pieces) is generous. Bounds
  # the piece grid before any list is built from a hostile size.
  @max_metadata_size 16_777_216

  @doc "Starts a metadata fetch. `report_to` gets the completion message."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  # Temporary: a failed fetch never restarts, the session tries the
  # next peer instead.
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :temporary
    }
  end

  @impl true
  def init(opts) do
    report_to = Keyword.get(opts, :report_to)

    state = %{
      peer: Keyword.fetch!(opts, :peer),
      info_hash: Keyword.fetch!(opts, :info_hash),
      recv_timeout: Keyword.get(opts, :recv_timeout, 5_000),
      report_to: report_to,
      owner_mon: if(is_pid(report_to), do: Process.monitor(report_to)),
      socket: nil,
      ext_id: nil,
      total: nil,
      pieces: %{}
    }

    {:ok, state, {:continue, :connect}}
  end

  # The owner (session) may die any way, including :kill which
  # skips terminate: its death stops the fetch wherever it waits.
  @impl true
  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{owner_mon: ref} = state) do
    {:stop, :normal, state}
  end

  @impl true
  def handle_continue(:connect, state) do
    with {:ok, sock} <- connect(state),
         state = %{state | socket: sock},
         {:ok, peer_hs} <- greet(state),
         {:ok, offer} <- ext_handshake(state, peer_hs),
         {:ok, state} <- fetch_all(%{state | ext_id: offer.id, total: offer.size}) do
      {:stop, :normal, state}
    else
      {:stop, reason, state} -> {:stop, reason, state}
      {:error, reason} -> {:stop, reason, state}
    end
  end

  # Both Peer.ip_tuple shapes; v6 needs the inet6 flag or connect
  # fails closed below instead of crashing on the match.
  defp connect(%{peer: %Peer{ip_tuple: {a, b, c, d}, port: port}} = state) do
    :gen_tcp.connect({a, b, c, d}, port, [:binary, active: false], state.recv_timeout)
  end

  defp connect(%{peer: %Peer{ip_tuple: {_, _, _, _, _, _, _, _} = ip6, port: port}} = state) do
    :gen_tcp.connect(ip6, port, [:binary, :inet6, {:active, false}], state.recv_timeout)
  end

  @impl true
  def terminate(_reason, %{socket: nil}), do: :ok
  def terminate(_reason, %{socket: sock}), do: :gen_tcp.close(sock)

  # Standard greeting; HaveNone goes only to fast peers (a legacy
  # peer must close on it, per BEP-6) and returns the peer handshake
  # for the negotiations below.
  defp greet(state) do
    hs = Handshake.init(state.info_hash, peer_id())

    with :ok <- :gen_tcp.send(state.socket, Handshake.serialize(hs)),
         {:ok, bytes} <- :gen_tcp.recv(state.socket, @handshake_size, state.recv_timeout),
         {:ok, %Handshake{info_hash: info_hash} = peer_hs} <- Handshake.deserialize(bytes),
         true <- info_hash == state.info_hash,
         :ok <- send_message(state, %Interested{}),
         :ok <- send_message(state, %Unchoke{}),
         :ok <- maybe_send_have_none(state, peer_hs) do
      {:ok, peer_hs}
    else
      false -> {:error, :info_hash_mismatch}
      {:error, reason} -> {:error, reason}
    end
  end

  defp maybe_send_have_none(state, peer_hs) do
    if Handshake.supports_fast?(peer_hs) do
      send_message(state, %HaveNone{})
    else
      :ok
    end
  end

  # We fetch only, but responses need an address: advertise our
  # receive id. The peer's offer carries the id our requests ride
  # plus the total size; without the extension bit there is no fetch.
  defp ext_handshake(state, peer_hs) do
    if Handshake.supports_extensions?(peer_hs) do
      with {:ok, payload} <-
             {:ok, elem(Extension.encode_handshake(%{"ut_metadata" => @our_ut_metadata_id}), 1)},
           :ok <-
             send_message(state, %Extended{ext_id: Extension.handshake_id(), payload: payload}),
           {:ok, %Extended{ext_id: 0, payload: peer_payload}} <- recv_ext_handshake(state, 0),
           {:ok, %{id: id, size: size}} <- Metadata.parse_handshake(peer_payload),
           true <- is_integer(id) do
        {:ok, %{id: id, size: size}}
      else
        false -> {:stop, :no_metadata_extension, state}
        {:error, reason} -> {:stop, reason, state}
        {:ok, _other} -> {:stop, :bad_ext_handshake, state}
      end
    else
      {:stop, :no_metadata_extension, state}
    end
  end

  # Fast peers state availability before extending; the fetch wants
  # only the handshake, so posture frames are skipped until it
  # arrives. Anything else is a violation, and endless chatter
  # degrades to too-chatty instead of looping forever.
  defp recv_ext_handshake(state, skips) when skips <= @max_skips do
    case recv_message(state) do
      {:ok, %Extended{ext_id: 0} = hs} -> {:ok, hs}
      {:ok, %HaveAll{}} -> recv_ext_handshake(state, skips + 1)
      {:ok, %HaveNone{}} -> recv_ext_handshake(state, skips + 1)
      {:ok, %Bitfield{}} -> recv_ext_handshake(state, skips + 1)
      {:ok, _other} -> {:error, :bad_ext_handshake}
      {:error, reason} -> {:error, reason}
    end
  end

  defp recv_ext_handshake(state, _skips), do: {:stop, :too_chatty, state}

  defp fetch_all(%{total: nil} = state) do
    # Size unknown until the first data lands: request piece 0 blind.
    case request_piece(state, 0) do
      {:ok, {_n, total, bytes}, state} -> fetch_rest(%{state | total: total}, %{0 => bytes})
      {:stop, reason, state} -> {:stop, reason, state}
    end
  end

  defp fetch_all(%{total: total} = state) when is_integer(total), do: fetch_rest(state, %{})

  defp fetch_rest(%{total: total} = state, _pieces) when total > @max_metadata_size do
    {:stop, :metadata_too_large, state}
  end

  defp fetch_rest(state, pieces) do
    case first_missing(Metadata.piece_count(state.total), pieces) do
      nil -> finish(state, pieces)
      n -> fetch_next(state, pieces, n)
    end
  end

  # No grid is ever built: the total is capped above, and the scan
  # stops at the first gap.
  defp first_missing(count, pieces) do
    Enum.find(0..(count - 1)//1, &(not Map.has_key?(pieces, &1)))
  end

  defp fetch_next(state, pieces, n) do
    case request_piece(state, n) do
      {:ok, {^n, _total, bytes}, state} -> fetch_rest(state, Map.put(pieces, n, bytes))
      {:stop, reason, state} -> {:stop, reason, state}
    end
  end

  defp finish(state, pieces) do
    bytes =
      pieces |> Enum.sort_by(&elem(&1, 0)) |> Enum.map_join("", &elem(&1, 1))

    case Metadata.verify(bytes, state.info_hash) do
      :ok ->
        report(state, {:metadata_complete, self(), bytes})
        {:ok, state}

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  defp request_piece(state, n) do
    with :ok <- send_message(state, %Extended{ext_id: state.ext_id, payload: Metadata.request(n)}),
         do: await_piece(state, n, 0)
  end

  defp await_piece(state, n, skips) when skips <= @max_skips do
    case recv_message(state) do
      {:ok, %Extended{ext_id: @our_ut_metadata_id, payload: payload}} ->
        case Metadata.parse(payload) do
          {:data, ^n, total, bytes} -> {:ok, {n, total, bytes}, state}
          {:reject, ^n} -> {:stop, :metadata_reject, state}
          _other -> await_piece(state, n, skips + 1)
        end

      {:ok, _other} ->
        await_piece(state, n, skips + 1)

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  defp await_piece(state, _n, _skips), do: {:stop, :too_chatty, state}

  defp recv_message(state) do
    with {:ok, <<length::32-big>>} <- :gen_tcp.recv(state.socket, 4, state.recv_timeout),
         true <- length >= 1 and length <= @max_frame_size,
         {:ok, bytes} <- :gen_tcp.recv(state.socket, length, state.recv_timeout) do
      case PeerMessage.decode(<<length::32-big>> <> bytes) do
        {:ok, message, <<>>} -> {:ok, message}
        {:ok, _message, _rest} -> {:error, :trailing_bytes}
        {:error, reason} -> {:error, reason}
      end
    else
      false -> {:error, :oversize_frame}
      {:error, reason} -> {:error, reason}
    end
  end

  defp send_message(state, message) do
    with {:ok, bytes} <- PeerMessage.encode(message) do
      :gen_tcp.send(state.socket, bytes)
    end
  end

  defp report(%{report_to: nil}, _message), do: :ok
  defp report(%{report_to: pid}, message), do: send(pid, message)

  defp peer_id, do: String.duplicate("T", 20)
end
