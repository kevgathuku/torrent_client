defmodule TorrentClient.Magnet do
  @moduledoc """
  BEP-9 magnet link parser (pure).

  Accepts `magnet:?xt=urn:btih:<info-hash>` with a 40-char hex or
  32-char base32 hash, plus optional `dn` display name and repeated
  `tr` tracker URLs. `xt` is the only mandatory parameter.
  """

  @type t :: %{info_hash: binary(), name: binary() | nil, trackers: [binary()]}

  @doc "Parses a magnet URI into its info hash, name, and trackers."
  @spec parse(binary()) :: {:ok, t()} | {:error, atom()}
  def parse("magnet:?" <> query) do
    params = decode_pairs(query)

    case :proplists.get_value("xt", params) do
      :undefined -> {:error, :missing_xt}
      xt -> parse_xt(xt, params)
    end
  end

  def parse(_uri), do: {:error, :bad_magnet}

  defp parse_xt("urn:btih:" <> hash, params) do
    case decode_hash(hash) do
      {:ok, info_hash} ->
        {:ok,
         %{
           info_hash: info_hash,
           name: :proplists.get_value("dn", params, nil),
           trackers: for({"tr", url} <- params, do: url)
         }}

      {:error, _} ->
        {:error, :bad_info_hash}
    end
  end

  defp parse_xt(_xt, _params), do: {:error, :missing_xt}

  defp decode_hash(hash) when byte_size(hash) == 40 do
    case Base.decode16(hash, case: :mixed) do
      {:ok, bytes} when byte_size(bytes) == 20 -> {:ok, bytes}
      _ -> {:error, :bad_info_hash}
    end
  end

  defp decode_hash(hash) when byte_size(hash) == 32 do
    case Base.decode32(String.upcase(hash), padding: false) do
      {:ok, bytes} when byte_size(bytes) == 20 -> {:ok, bytes}
      _ -> {:error, :bad_info_hash}
    end
  end

  defp decode_hash(_hash), do: {:error, :bad_info_hash}

  # Split manually: URI.decode_query/1 keeps only the last of
  # repeated keys, and magnets repeat tr.
  defp decode_pairs(query) do
    for part <- String.split(query, "&", trim: true),
        [key, value] <- [String.split(part, "=", parts: 2)],
        do: {URI.decode(key), URI.decode(value)}
  end
end
