defmodule TorrentClient.DhtLookup do
  @moduledoc """
  Iterative BEP-5 `get_peers` lookup over a throwaway UDP socket: seed
  from bootstrap nodes plus the server's table snapshot, fan out to the
  closest unqueried nodes, and collect compact peers until enough arrive
  or the budget runs out. The socket closes with the caller, so nothing
  leaks when the caller goes away first.

  Sockets, clock, and transaction ids arrive through opts (`:udp`,
  `:clock`, `:txid`), so tests script the network and time instead of
  racing them; production defaults use the real edge.
  """

  alias TorrentClient.Dht

  @default_alpha 3
  @default_max_rounds 8
  @default_timeout_ms 15_000
  @round_recv_ms 2_000
  @target_peers 20

  @doc """
  Find peers for `info_hash` (20 bytes). Options: `:node_id`,
  `:bootstrap` (`[{host_or_ip, port}]`), `:table` (known nodes),
  `:timeout_ms`, `:alpha`, `:max_rounds`, `:udp` (datagram socket impl),
  `:clock` (monotonic-ms impl), `:txid` (transaction-id fun). Always
  returns peers plus the nodes learned along the way (for the server
  table); empty on total failure, never a crash.
  """
  @spec lookup(binary(), keyword()) ::
          {:ok, %{started_at: integer(), peers: [Peer.t()], nodes: [tuple()], failed: [tuple()]}}
  def lookup(info_hash, opts \\ []) when byte_size(info_hash) == 20 do
    node_id = Keyword.get(opts, :node_id, Dht.generate_id())
    timeout = Keyword.get(opts, :timeout_ms, @default_timeout_ms)
    alpha = Keyword.get(opts, :alpha, @default_alpha)
    max_rounds = Keyword.get(opts, :max_rounds, @default_max_rounds)
    udp = Keyword.get(opts, :udp, TorrentClient.Udp)
    clock = Keyword.get(opts, :clock, TorrentClient.Clock)
    new_txid = Keyword.get(opts, :txid, fn -> :crypto.strong_rand_bytes(2) end)

    case udp.open(0, [:binary, active: false]) do
      {:ok, sock} ->
        seeds = resolve_all(Keyword.get(opts, :bootstrap, []), udp)
        cands = index_by_endpoint(seeds ++ Keyword.get(opts, :table, []))
        started_at = clock.monotonic_ms()
        deadline = started_at + timeout

        ctx = %{
          sock: sock,
          udp: udp,
          clock: clock,
          txid: new_txid,
          node_id: node_id,
          ih: info_hash,
          deadline: deadline,
          alpha: alpha,
          max_rounds: max_rounds
        }

        {peers, learned, failed} =
          walk(ctx, cands, MapSet.new(), [], [], [], 0)

        udp.close(sock)

        {:ok,
         %{
           started_at: started_at,
           peers: peers,
           nodes: learned,
           failed: failed
         }}

      {:error, _} ->
        {:ok, %{started_at: 0, peers: [], nodes: [], failed: []}}
    end
  end

  # Candidates keyed by endpoint; fresh bootstraps carry :unknown ids
  # that sharpen when the node answers.
  defp index_by_endpoint(nodes) do
    Map.new(nodes, fn {:node, id, ip, port} -> {{ip, port}, id} end)
  end

  defp walk(ctx, cands, queried, peers, learned, failed, rounds) do
    cond do
      rounds >= ctx.max_rounds ->
        {peers, learned, failed}

      ctx.clock.monotonic_ms() >= ctx.deadline ->
        {peers, learned, failed}

      length(peers) >= @target_peers ->
        {peers, learned, failed}

      true ->
        case take_closest(cands, queried, ctx.ih, ctx.alpha) do
          [] ->
            {peers, learned, failed}

          next ->
            {cands, queried, peers, learned, round_failed} =
              round(ctx, next, cands, queried, peers, learned)

            walk(
              ctx,
              cands,
              queried,
              peers,
              learned,
              failed ++ round_failed,
              rounds + 1
            )
        end
    end
  end

  # Closest known nodes first, unknowns filling the leftover slots:
  # bootstraps always get probed, but learned leads are never starved
  # behind a long unknown list.
  defp take_closest(cands, queried, ih, alpha) do
    {unknown, known} =
      cands
      |> Enum.reject(fn {endpoint, _} -> MapSet.member?(queried, endpoint) end)
      |> Enum.split_with(fn {_endpoint, id} -> id == :unknown end)

    picked_known =
      known |> Enum.sort_by(fn {_endpoint, id} -> Dht.distance(id, ih) end) |> Enum.take(alpha)

    (picked_known ++ Enum.take(unknown, alpha - length(picked_known)))
    |> Enum.map(fn {endpoint, _} -> endpoint end)
  end

  defp round(ctx, endpoints, cands, queried, peers, learned) do
    pending =
      Map.new(endpoints, fn {ip, port} = endpoint ->
        txid = ctx.txid.()

        ctx.udp.send(
          ctx.sock,
          ip,
          port,
          Dht.encode_query(txid, "get_peers", %{"id" => ctx.node_id, "info_hash" => ctx.ih})
        )

        {txid, endpoint}
      end)

    queried = Enum.reduce(endpoints, queried, &MapSet.put(&2, &1))

    {cands, peers, learned, pending} =
      collect(
        ctx,
        pending,
        cands,
        peers,
        learned,
        min(ctx.deadline, ctx.clock.monotonic_ms() + @round_recv_ms)
      )

    {cands, queried, peers, learned, Map.values(pending)}
  end

  defp collect(_ctx, pending, cands, peers, learned, _deadline) when map_size(pending) == 0 do
    {cands, peers, learned, pending}
  end

  defp collect(ctx, pending, cands, peers, learned, deadline) do
    # A queued packet with an expired deadline must not buy another
    # round: chatter past the deadline would otherwise spin forever.
    if ctx.clock.monotonic_ms() >= deadline do
      {cands, peers, learned, pending}
    else
      wait = max(deadline - ctx.clock.monotonic_ms(), 0)

      case ctx.udp.recv(ctx.sock, 0, wait) do
        {:ok, {ip, port, packet}} ->
          {pending, cands, peers, learned} =
            handle_packet(packet, {ip, port}, pending, cands, peers, learned)

          collect(ctx, pending, cands, peers, learned, deadline)

        {:error, _} ->
          {cands, peers, learned, pending}
      end
    end
  end

  defp handle_packet(packet, endpoint, pending, cands, peers, learned) do
    case Dht.decode_packet(packet) do
      {:response, txid, r} ->
        if Map.has_key?(pending, txid) do
          pending = Map.delete(pending, txid)
          cands = sharpen(cands, endpoint, Map.get(r, "id"))
          learned = learn_sender(learned, r, endpoint)
          cands = merge_nodes(cands, Map.get(r, "nodes", <<>>))
          peers = merge_peers(peers, Map.get(r, "values"))
          {pending, cands, peers, learned}
        else
          {pending, cands, peers, learned}
        end

      _ ->
        {pending, cands, peers, learned}
    end
  end

  defp sharpen(cands, {ip, port}, id) when byte_size(id) == 20 do
    Map.put(cands, {ip, port}, id)
  end

  defp sharpen(cands, _endpoint, _id), do: cands

  defp learn_sender(learned, %{"id" => id}, {ip, port}) when byte_size(id) == 20 do
    node = {:node, id, ip, port}
    if node in learned, do: learned, else: [node | learned]
  end

  defp learn_sender(learned, _r, _endpoint), do: learned

  defp merge_nodes(cands, bin) when is_binary(bin) do
    Enum.reduce(Dht.decode_nodes(bin), cands, fn {:node, id, ip, port}, acc ->
      Map.put(acc, {ip, port}, id)
    end)
  end

  defp merge_nodes(cands, _), do: cands

  defp merge_peers(peers, values) when is_list(values) do
    # Hostile nodes send non-binaries (ints, nested lists): only
    # binaries reach the compact parser, the rest drop silently. Each
    # value parses on its own: concatenating first would let a peer
    # split across two values dodge the alignment check. Peers enter
    # the table filtered, like every other source: trackers would never
    # hand the coordinator an undialable address.
    found =
      values
      |> Enum.filter(&is_binary/1)
      |> Enum.flat_map(fn bin ->
        case Dht.decode_peers(bin) do
          {:ok, decoded} -> decoded
          {:error, _} -> []
        end
      end)
      |> then(&Enum.uniq(Peer.filter_usable(&1)))
      |> Enum.take(50)

    peers ++ (found -- peers)
  end

  defp merge_peers(peers, _), do: peers

  defp resolve_all(bootstrap, udp) do
    Enum.flat_map(bootstrap, &resolve_one(&1, udp))
  end

  defp resolve_one({:node, _id, _ip, _port} = node, _udp), do: [node]

  defp resolve_one({ip, port}, _udp) when is_tuple(ip) and is_integer(port) do
    [{:node, :unknown, ip, port}]
  end

  defp resolve_one({host, port}, udp) when is_integer(port) do
    case udp.resolve(to_string(host)) do
      {:ok, ip} -> [{:node, :unknown, ip, port}]
      _ -> []
    end
  end

  defp resolve_one(_, _), do: []
end
