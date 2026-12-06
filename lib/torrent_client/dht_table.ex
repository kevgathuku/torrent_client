defmodule TorrentClient.DhtTable do
  @moduledoc """
  Pure Kademlia routing table: k-buckets over the 160-bit id space.
  Buckets split while they still contain our own id; full distant
  buckets drop newcomers instead of growing without bound. Dead nodes
  are removed outright — liveness probing belongs to the server, not
  to stored data.
  """

  @bucket_size 8
  @id_bits 160

  import Bitwise

  @type node_entry :: {:node, binary(), :inet.ip_address(), :inet.port_number()}
  @type t :: %__MODULE__{own_id: binary(), buckets: [bucket()]}
  @type bucket :: %{low: non_neg_integer(), high: non_neg_integer(), nodes: [node_entry()]}

  defstruct [:own_id, buckets: []]

  @doc "Empty table for `own_id`."
  @spec new(binary()) :: t()
  def new(own_id) when byte_size(own_id) == 20 do
    %__MODULE__{own_id: own_id, buckets: [%{low: 0, high: 1 <<< @id_bits, nodes: []}]}
  end

  @doc "Total stored nodes."
  @spec size(t()) :: non_neg_integer()
  def size(%__MODULE__{buckets: buckets}) do
    Enum.sum(Enum.map(buckets, fn %{nodes: nodes} -> length(nodes) end))
  end

  @doc """
  Insert a node. Duplicate ids refresh to the front; a full bucket
  splits only while it still contains our own id, otherwise the
  newcomer is dropped (`{:full, table}`).
  """
  @spec insert(t(), node_entry()) :: {:ok, t()} | {:full, t()}
  def insert(%__MODULE__{} = table, {:node, id, _ip, _port} = node)
      when byte_size(id) == 20 do
    if id == table.own_id do
      {:ok, table}
    else
      do_insert(table, node)
    end
  end

  @doc "Remove a node by id (dead nodes never linger)."
  @spec remove(t(), binary()) :: t()
  def remove(%__MODULE__{} = table, id) when byte_size(id) == 20 do
    %{table | buckets: Enum.map(table.buckets, &drop_from(&1, id))}
  end

  @doc "Endpoint currently stored for `id`, if any (a rebind displaces it)."
  @spec member_endpoint(t(), binary()) ::
          {:ok, :inet.ip_address(), :inet.port_number()} | :error
  def member_endpoint(%__MODULE__{buckets: buckets}, id) when byte_size(id) == 20 do
    buckets
    |> Enum.flat_map(& &1.nodes)
    |> Enum.find_value(:error, fn
      {:node, ^id, ip, port} -> {:ok, ip, port}
      _ -> nil
    end)
  end

  @doc "Ids currently stored at `endpoint` (several ids may share one)."
  @spec ids_at_endpoint(t(), :inet.ip_address(), :inet.port_number()) :: [binary()]
  def ids_at_endpoint(%__MODULE__{buckets: buckets}, ip, port) do
    for %{nodes: nodes} <- buckets,
        {:node, id, ^ip, ^port} <- nodes,
        do: id
  end

  @doc "Up to `n` known nodes closest to `target`."
  @spec closest(t(), binary(), pos_integer()) :: [node_entry()]
  def closest(%__MODULE__{buckets: buckets}, target, n)
      when byte_size(target) == 20 and is_integer(n) and n > 0 do
    buckets
    |> Enum.flat_map(& &1.nodes)
    |> TorrentClient.Dht.closest(target, n)
  end

  defp do_insert(%__MODULE__{buckets: buckets} = table, {:node, id, _, _} = node) do
    key = :binary.decode_unsigned(id, :big)
    {before, [bucket | rest]} = Enum.split_while(buckets, &(&1.high <= key))

    cond do
      Enum.any?(bucket.nodes, &match?({:node, ^id, _, _}, &1)) ->
        {:ok, %{table | buckets: before ++ [refresh(bucket, id, node)] ++ rest}}

      length(bucket.nodes) < @bucket_size ->
        {:ok, %{table | buckets: before ++ [%{bucket | nodes: [node | bucket.nodes]}] ++ rest}}

      contains_own?(table, bucket) and bucket.high - bucket.low > 1 ->
        table |> split(bucket, before, rest) |> do_insert(node)

      true ->
        {:full, table}
    end
  end

  defp refresh(bucket, id, node) do
    %{bucket | nodes: [node | Enum.reject(bucket.nodes, &match?({:node, ^id, _, _}, &1))]}
  end

  defp drop_from(bucket, id) do
    %{bucket | nodes: Enum.reject(bucket.nodes, &match?({:node, ^id, _, _}, &1))}
  end

  defp contains_own?(%__MODULE__{own_id: own}, %{low: low, high: high}) do
    key = :binary.decode_unsigned(own, :big)
    low <= key and key < high
  end

  defp split(%__MODULE__{} = table, bucket, before, rest) do
    mid = div(bucket.low + bucket.high, 2)
    {los, his} = Enum.split_with(bucket.nodes, &(node_key(&1) < mid))

    %{
      table
      | buckets:
          before ++
            [
              %{low: bucket.low, high: mid, nodes: los},
              %{low: mid, high: bucket.high, nodes: his}
            ] ++ rest
    }
  end

  defp node_key({:node, id, _, _}), do: :binary.decode_unsigned(id, :big)
end
