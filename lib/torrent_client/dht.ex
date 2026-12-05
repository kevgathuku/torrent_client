defmodule TorrentClient.Dht do
  @moduledoc """
  Pure BEP-5 wire codec: KRPC messages, compact node lists, and XOR
  distance. No sockets, no processes — parsing only, so hostile bytes
  fail closed before reaching any effect.
  """

  @node_id_bytes 20
  @max_peers_per_response 50

  @doc "Fresh random 160-bit node id."
  @spec generate_id() :: binary()
  def generate_id, do: :crypto.strong_rand_bytes(@node_id_bytes)

  @doc "XOR distance between two node ids, as an integer."
  @spec distance(binary(), binary()) :: non_neg_integer()
  def distance(a, b) when byte_size(a) == 20 and byte_size(b) == 20 do
    :crypto.exor(a, b) |> :binary.decode_unsigned(:big)
  end

  @doc "Up to `n` nodes closest to `target`."
  @spec closest([tuple()], binary(), pos_integer()) :: [tuple()]
  def closest(nodes, target, n) when is_list(nodes) and is_integer(n) and n > 0 do
    nodes
    |> Enum.sort_by(fn {:node, id, _, _} -> distance(id, target) end)
    |> Enum.take(n)
  end

  @doc "Encode a KRPC query."
  @spec encode_query(binary(), binary(), map()) :: binary()
  def encode_query(txid, method, args)
      when is_binary(txid) and is_binary(method) and is_map(args) do
    Bento.encode!(%{"t" => txid, "y" => "q", "q" => method, "a" => args})
  end

  @doc "Encode a KRPC success response."
  @spec encode_response(binary(), map()) :: binary()
  def encode_response(txid, values) when is_binary(txid) and is_map(values) do
    Bento.encode!(%{"t" => txid, "y" => "r", "r" => values})
  end

  @doc "Encode a KRPC error response."
  @spec encode_error(binary(), integer(), binary()) :: binary()
  def encode_error(txid, code, message)
      when is_binary(txid) and is_integer(code) and is_binary(message) do
    Bento.encode!(%{"t" => txid, "y" => "e", "e" => [code, message]})
  end

  @doc """
  Decode one KRPC packet. Queries, responses, and errors share the
  transaction id echo; anything else is `{:error, reason}`, never a
  crash.
  """
  @spec decode_packet(binary()) ::
          {:query, binary(), binary(), map()}
          | {:response, binary(), map()}
          | {:error_reply, binary(), integer(), binary()}
          | {:error, term()}
  def decode_packet(packet) when is_binary(packet) do
    case Bento.decode(packet) do
      {:ok, decoded} -> decode_message(decoded)
      {:error, _} -> {:error, :malformed_krpc_message}
    end
  end

  def decode_packet(_), do: {:error, :malformed_krpc_message}

  defp decode_message(%{"y" => "q", "t" => txid, "q" => method, "a" => args})
       when is_binary(txid) and is_binary(method) and is_map(args) do
    {:query, txid, method, args}
  end

  defp decode_message(%{"y" => "r", "t" => txid, "r" => values})
       when is_binary(txid) and is_map(values) do
    {:response, txid, values}
  end

  defp decode_message(%{"y" => "e", "t" => txid, "e" => [code, message]})
       when is_binary(txid) and is_integer(code) and is_binary(message) do
    {:error_reply, txid, code, message}
  end

  defp decode_message(_), do: {:error, :unknown_krpc_message}

  @doc "Encode nodes in 26-byte compact form (id, IPv4, port)."
  @spec encode_nodes([{binary(), :inet.ip_address(), :inet.port_number()}]) :: binary()
  def encode_nodes(nodes) when is_list(nodes) do
    for {:node, id, {a, b, c, d}, port} <- nodes, into: <<>> do
      <<id::binary-size(20), a, b, c, d, port::16-big>>
    end
  end

  @doc """
  Decode a compact node list. Only complete 26-byte entries parse; a
  truncated tail is ignored rather than failing the whole table refill.
  """
  @spec decode_nodes(binary()) :: [{binary(), :inet.ip_address(), :inet.port_number()}]
  def decode_nodes(bin) when is_binary(bin), do: decode_nodes(bin, [])

  defp decode_nodes(<<id::binary-20, a, b, c, d, port::16-big, rest::binary>>, acc) do
    decode_nodes(rest, [{:node, id, {a, b, c, d}, port} | acc])
  end

  defp decode_nodes(_, acc), do: Enum.reverse(acc)

  @doc "Encode peers in 6-byte compact form."
  @spec encode_peers([Peer.t()]) :: binary()
  def encode_peers(peers) when is_list(peers) do
    for %Peer{ip_tuple: {a, b, c, d}, port: port} <- peers, into: <<>> do
      <<a, b, c, d, port::16-big>>
    end
  end

  @doc "Decode 6-byte compact peers, failing closed on truncation."
  @spec decode_peers(binary()) :: {:ok, [Peer.t()]} | {:error, term()}
  def decode_peers(bin) when is_binary(bin) do
    case Peer.parse_compact(bin, :ipv4) do
      {:ok, peers} -> {:ok, Enum.take(peers, @max_peers_per_response)}
      {:error, _} = err -> err
    end
  end

  def decode_peers(_), do: {:error, :malformed_peers}
end
