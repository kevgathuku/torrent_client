defmodule TorrentClient.Extension do
  @moduledoc """
  BEP-10 extension-protocol handshake codec (pure).

  The bus every extension rides: after the BEP-3 handshake, peers that
  set the extension bit exchange a bencoded dict mapping extension
  names to their per-peer message IDs (`m`). IDs are local to the
  sender — each side keeps the other's map — `0` disables an
  extension, and later handshakes merge additively. Unknown dict keys
  and garbage entries are ignored, never fatal: a broken optional
  extension must not cost a working peer.
  """

  @handshake_id 0

  @doc "BEP-10's extended-message ID for the handshake."
  @spec handshake_id() :: 0
  def handshake_id, do: @handshake_id

  @doc "Renders our extension map as the handshake payload."
  @spec encode_handshake(%{String.t() => integer()}) :: {:ok, binary()}
  def encode_handshake(exts) when is_map(exts) do
    {:ok, Bento.encode!(%{"m" => exts})}
  end

  @doc """
  Extracts the peer's extension map. Zero ids are retained as disable
  markers for the worker's merge; anything unparseable or malformed
  yields no extensions — the data path never depends on it.
  """
  @spec decode_handshake(binary()) :: {:ok, %{String.t() => 0..255}} | {:error, term()}
  def decode_handshake(payload) when is_binary(payload) do
    case Bento.decode(payload) do
      {:ok, %{"m" => m}} when is_map(m) -> {:ok, enabled(m)}
      {:ok, _} -> {:ok, %{}}
      {:error, _} -> {:ok, %{}}
    end
  end

  def decode_handshake(_payload), do: {:error, :bad_ext_handshake}

  # Extension ids ride one byte; zeros disable at merge time.
  defp enabled(m) do
    Map.take(m, for({k, v} <- m, is_binary(k) and is_integer(v) and v in 0..255, do: k))
  end
end
