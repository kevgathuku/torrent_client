defmodule TorrentClient.Metadata do
  @moduledoc """
  BEP-9 metadata exchange codec (pure).

  `request/1` and `reject/1` render bencoded dicts; `data/3` appends
  the raw piece bytes after the dict, length prefix included by the
  caller. `parse/1` splits them back: the data dict's keys sort
  (`msg_type` < `piece` < `total_size`), so its prefix shape is fixed
  and anything else — garbage, unknown types, short or past-the-end
  trailing bytes — is an error, never a crash.
  """

  @piece_size 16_384

  @doc "Metadata piece size in bytes."
  @spec piece_size() :: 16_384
  def piece_size, do: @piece_size

  @doc "Renders a metadata request for piece `piece`."
  @spec request(non_neg_integer()) :: binary()
  def request(piece), do: Bento.encode!(%{"msg_type" => 0, "piece" => piece})

  @doc "Renders a metadata reject for piece `piece`."
  @spec reject(non_neg_integer()) :: binary()
  def reject(piece), do: Bento.encode!(%{"msg_type" => 2, "piece" => piece})

  @doc "Renders a data message: dict plus the raw piece bytes."
  @spec data(non_neg_integer(), pos_integer(), binary()) :: binary()
  def data(piece, total, bytes) do
    Bento.encode!(%{"msg_type" => 1, "piece" => piece, "total_size" => total}) <> bytes
  end

  @doc "Parses an extension payload into a metadata message."
  @spec parse(binary()) ::
          {:request, non_neg_integer()}
          | {:data, non_neg_integer(), pos_integer(), binary()}
          | {:reject, non_neg_integer()}
          | {:error, term()}
  def parse(payload) when is_binary(payload) do
    case Regex.run(~r/\Ad8:msg_typei(\d+)e5:piecei(\d+)e(.*)\z/s, payload) do
      [_, "0", piece, "e"] ->
        {:request, String.to_integer(piece)}

      [_, "2", piece, "e"] ->
        {:reject, String.to_integer(piece)}

      [_, "1", piece, tail] ->
        split_data(payload, tail, String.to_integer(piece))

      _ ->
        {:error, :bad_metadata}
    end
  end

  def parse(_payload), do: {:error, :bad_metadata}

  defp split_data(_payload, tail, piece) do
    case Regex.run(~r/\A10:total_sizei(\d+)ee(.*)\z/s, tail) do
      [_, total, bytes] ->
        check_data(piece, String.to_integer(total), bytes)

      _ ->
        {:error, :bad_metadata}
    end
  end

  defp check_data(piece, total, bytes) when total > 0 do
    first = piece * @piece_size

    if first < total and byte_size(bytes) == min(@piece_size, total - first) do
      {:data, piece, total, bytes}
    else
      {:error, :bad_metadata}
    end
  end

  defp check_data(_piece, _total, _bytes), do: {:error, :bad_metadata}

  @doc "Piece count for `total` metadata bytes, last short piece up."
  @spec piece_count(pos_integer()) :: pos_integer()
  def piece_count(total), do: div(total + @piece_size - 1, @piece_size)

  @doc """
  Extracts the peer's metadata offer from its extension handshake:
  our per-peer message id plus the total size, each nil when absent.
  Anything unparseable is an error; out-of-range values are dropped.
  """
  @spec parse_handshake(binary()) ::
          {:ok, %{id: 1..255 | nil, size: pos_integer() | nil}} | {:error, term()}
  def parse_handshake(payload) when is_binary(payload) do
    case Bento.decode(payload) do
      {:ok, %{"m" => m} = hs} when is_map(m) ->
        {:ok, %{id: offer_id(m), size: offer_size(hs)}}

      {:ok, _} ->
        {:ok, %{id: nil, size: nil}}

      {:error, _} ->
        {:error, :bad_ext_handshake}
    end
  end

  def parse_handshake(_payload), do: {:error, :bad_ext_handshake}

  defp offer_id(%{"ut_metadata" => id}) when is_integer(id) and id in 1..255, do: id
  defp offer_id(_m), do: nil

  defp offer_size(%{"metadata_size" => size}) when is_integer(size) and size > 0, do: size
  defp offer_size(_hs), do: nil

  @doc "SHA-1 check of assembled metadata against the info hash."
  @spec verify(binary(), binary()) :: :ok | {:error, :hash_mismatch}
  def verify(bytes, info_hash) do
    if :crypto.hash(:sha, bytes) == info_hash, do: :ok, else: {:error, :hash_mismatch}
  end
end
