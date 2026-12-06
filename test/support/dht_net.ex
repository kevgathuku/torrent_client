defmodule DhtNet do
  @moduledoc """
  Scripted loopback DHT responder for server and lookup tests: answers
  pings, serves configured nodes/values, and counts queries. Real UDP,
  no internet.
  """

  alias TorrentClient.Dht

  @doc """
  Start the responder. Opts: `:id` (20 bytes), `:values`
  (`%{info_hash => [%Peer{}]}`), `:raw_values` (`%{info_hash => list}`
  sent verbatim — hostile shapes the codec must survive), `:nodes`
  (for find_node and unknown get_peers), `:counter` (Agent counting
  queries, optional).
  Returns `{:ok, pid, port}`.
  """
  def start_link(opts \\ []) do
    {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
    {:ok, port} = :inet.port(sock)

    state = %{
      sock: sock,
      id: Keyword.get(opts, :id, :binary.copy(<<"N">>, 20)),
      values: Keyword.get(opts, :values, %{}),
      raw_values: Keyword.get(opts, :raw_values, %{}),
      nodes: Keyword.get(opts, :nodes, []),
      counter: Keyword.get(opts, :counter, nil)
    }

    pid = spawn_link(fn -> loop(state) end)
    {:ok, pid, port}
  end

  defp loop(%{sock: sock} = state) do
    case :gen_udp.recv(sock, 0, 5_000) do
      {:ok, {ip, port, packet}} ->
        loop(serve(state, ip, port, packet))

      {:error, :timeout} ->
        loop(state)

      {:error, _} ->
        :ok
    end
  end

  defp serve(state, ip, port, packet) do
    case Dht.decode_packet(packet) do
      {:query, txid, method, args} ->
        if state.counter, do: Agent.update(state.counter, &(&1 + 1))
        answer(state, ip, port, txid, method, args)
        state

      _ ->
        state
    end
  end

  defp answer(state, ip, port, txid, "ping", _args) do
    reply(state, ip, port, txid, %{"id" => state.id})
  end

  defp answer(state, ip, port, txid, "find_node", _args) do
    reply(state, ip, port, txid, %{"id" => state.id, "nodes" => Dht.encode_nodes(state.nodes)})
  end

  defp answer(state, ip, port, txid, "get_peers", %{"info_hash" => ih}) do
    case Map.fetch(state.raw_values, ih) do
      {:ok, raw} ->
        reply(state, ip, port, txid, %{
          "id" => state.id,
          "token" => "tok",
          "values" => raw
        })

      :error ->
        case Map.fetch(state.values, ih) do
          {:ok, peers} ->
            reply(state, ip, port, txid, %{
              "id" => state.id,
              "token" => "tok",
              "values" => Enum.map(peers, &Dht.encode_peers([&1]))
            })

          :error ->
            reply(state, ip, port, txid, %{
              "id" => state.id,
              "nodes" => Dht.encode_nodes(state.nodes),
              "token" => "tok"
            })
        end
    end
  end

  defp answer(state, ip, port, txid, "announce_peer", _args) do
    :gen_udp.send(state.sock, ip, port, Dht.encode_error(txid, 201, "not implemented"))
  end

  defp answer(state, ip, port, txid, _method, _args) do
    :gen_udp.send(state.sock, ip, port, Dht.encode_error(txid, 204, "unknown method"))
  end

  defp reply(state, ip, port, txid, values) do
    :gen_udp.send(state.sock, ip, port, Dht.encode_response(txid, values))
  end
end
