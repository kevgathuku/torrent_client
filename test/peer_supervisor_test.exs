defmodule PeerSupervisorTest do
  @moduledoc """
  The peer supervisor through the real supervisor: unnamed children,
  crashed workers stay down, and crash storms never take the supervisor
  down.
  """
  use ExUnit.Case, async: true

  import Mox

  setup :set_mox_private
  setup :verify_on_exit!

  alias TorrentClient.PeerSupervisor

  defp worker_opts(extra \\ []) do
    Keyword.merge(
      [
        peer: %Peer{ip_tuple: {127, 0, 0, 1}, port: 1},
        info_hash: :crypto.strong_rand_bytes(20),
        peer_id: String.duplicate("T", 20),
        info: %{:"piece length" => 16_384, name: "f.bin", length: 16_384},
        piece_index: 0,
        piece_hash: :crypto.hash(:sha, :binary.copy(<<0>>, 16_384)),
        base_dir: System.tmp_dir!(),
        network: TorrentClient.NetworkMock
      ],
      extra
    )
  end

  defp child_pid(supervisor) do
    [{_, pid, _, _}] = DynamicSupervisor.which_children(supervisor)
    pid
  end

  test "starts unnamed workers" do
    stub(TorrentClient.NetworkMock, :connect, fn _peer ->
      receive do
      after
        5_000 -> {:error, :hang}
      end
    end)

    supervisor = start_supervised!(PeerSupervisor)
    {:ok, pid} = PeerSupervisor.start_peer(supervisor, worker_opts())

    assert Process.info(pid, :registered_name) == {:registered_name, []}
    assert child_pid(supervisor) == pid
  end

  test "crashed workers stay down; the supervisor stays up" do
    stub(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, :bogus} end)

    supervisor = start_supervised!(PeerSupervisor)
    {:ok, pid} = PeerSupervisor.start_peer(supervisor, worker_opts())
    ref = Process.monitor(pid)

    assert_receive {:DOWN, ^ref, :process, ^pid, {:send_failed, :badarg}}, 2_000
    Process.sleep(100)

    assert DynamicSupervisor.which_children(supervisor) == []
    assert Process.alive?(supervisor)
  end

  test "crash storms never take the supervisor down" do
    stub(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, :bogus} end)

    supervisor = start_supervised!(PeerSupervisor)

    for _ <- 1..10 do
      {:ok, _pid} = PeerSupervisor.start_peer(supervisor, worker_opts())
    end

    Process.sleep(500)

    assert DynamicSupervisor.which_children(supervisor) == []
    assert Process.alive?(supervisor)
  end
end
