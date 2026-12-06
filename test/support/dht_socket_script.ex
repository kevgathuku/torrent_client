defmodule DhtSocketScript do
  @moduledoc """
  In-process scripted datagram endpoint for DHT tests: no real UDP, no
  wall clock. Tests install it through Mox stubs that close over the
  script Agent, so spawned lookups and servers share the script without
  any process-dictionary plumbing.

  The script maps `get_peers` info-hashes to KRPC `values` payloads.
  Outbound queries are recorded, and matching queries get an automatic
  reply reusing the query's own transaction id — so tests never need
  to predict random txids. Anything unscripted reads as silence
  (`{:error, :timeout}`), and `fallback: {:ok, packet}` replays one
  packet forever for chatter tests.
  """

  alias TorrentClient.Dht

  def new(script \\ %{}) do
    {:ok, agent} =
      Agent.start_link(fn ->
        %{inbound: [], outbound: [], respond: %{}, fallback: {:error, :timeout}}
        |> Map.merge(script)
      end)

    agent
  end

  @doc "Install open/send/recv/close/resolve/sockname stubs closing over `agent`."
  def attach(mock, agent) do
    Mox.stub(mock, :open, fn _port, _opts -> {:ok, :fake_sock} end)
    Mox.stub(mock, :close, fn _sock -> :ok end)
    Mox.stub(mock, :sockname, fn :fake_sock -> {:ok, {{127, 0, 0, 1}, 9_999}} end)
    Mox.stub(mock, :resolve, fn _host -> {:error, :unresolvable} end)

    Mox.stub(mock, :send, fn _sock, ip, port, data ->
      Agent.update(agent, fn s -> %{s | outbound: [{ip, port, data} | s.outbound]} end)
      auto_respond(agent, ip, port, data)
      :ok
    end)

    Mox.stub(mock, :recv, fn _sock, _length, _timeout ->
      Agent.get_and_update(agent, fn
        %{inbound: [next | rest]} = s -> {next, %{s | inbound: rest}}
        %{fallback: fallback} = s -> {fallback, s}
      end)
    end)

    :ok
  end

  @doc "Outbound datagrams oldest-first, for reply assertions."
  def sent(agent) do
    Agent.get(agent, fn %{outbound: outbound} -> Enum.reverse(outbound) end)
  end

  defp auto_respond(agent, ip, port, data) do
    case Dht.decode_packet(data) do
      {:query, txid, "get_peers", %{"id" => id, "info_hash" => ih}} ->
        Agent.update(agent, &enqueue_reply(&1, ip, port, txid, id, ih))

      _ ->
        :ok
    end
  end

  defp enqueue_reply(%{respond: respond} = s, ip, port, txid, id, ih) do
    case Map.fetch(respond, ih) do
      {:ok, {:response, r}} ->
        enqueue_raw(s, ip, port, Dht.encode_response(txid, Map.put_new(r, "id", id)))

      {:ok, {:response, r, txid_override}} ->
        enqueue_raw(s, ip, port, Dht.encode_response(txid_override, Map.put_new(r, "id", id)))

      {:ok, values} when is_list(values) ->
        enqueue_raw(
          s,
          ip,
          port,
          Dht.encode_response(txid, %{"id" => id, "values" => values})
        )

      _ ->
        s
    end
  end

  defp enqueue_raw(s, ip, port, packet) do
    %{s | inbound: s.inbound ++ [{:ok, {ip, port, packet}}]}
  end
end
