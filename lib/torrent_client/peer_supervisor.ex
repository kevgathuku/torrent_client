defmodule TorrentClient.PeerSupervisor do
  @moduledoc """
  One-for-one owner of `TorrentClient.PeerWorker` processes.

  Children are temporary: a finished or crashed worker is never
  restarted here. Retry belongs to the coordinator, which requeues the
  piece and reassigns within its own failure budgets — so dead-peer
  churn on public swarms never escalates into a supervisor shutdown.
  """

  use DynamicSupervisor

  @doc "Start the supervisor. Pass `name:` to register it."
  def start_link(opts \\ []) do
    DynamicSupervisor.start_link(__MODULE__, :ok, opts)
  end

  @doc "Start one unnamed worker under `supervisor`."
  def start_peer(supervisor, opts) do
    DynamicSupervisor.start_child(supervisor, {TorrentClient.PeerWorker, opts})
  end

  @impl true
  def init(:ok) do
    DynamicSupervisor.init(strategy: :one_for_one, max_restarts: 3, max_seconds: 10)
  end
end
