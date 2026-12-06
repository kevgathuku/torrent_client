defmodule TorrentClient.SessionTest do
  @moduledoc """
  The multi-torrent session against loopback seeds (real TCP, no
  internet): concurrent torrents, pause/resume/stop addressing, restart
  from resume bytes, distrusted resume, and listen-port selection.
  Seeds and torrent crafting live in `TorrentSeeds`.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  import ExUnit.CaptureLog
  import Mox

  setup :set_mox_private
  setup :verify_on_exit!

  alias Peer
  alias TorrentClient.{Disk, Session}

  import TorrentSeeds,
    only: [
      craft: 3,
      craft: 4,
      craft: 5,
      craft_private: 3,
      craft_private: 4,
      seed_for: 2,
      seed_magnet: 3,
      seed_magnet_reject: 1,
      blackhole: 0,
      await_status: 3,
      await_status: 4
    ]

  defmodule FailingUdp do
    @moduledoc false
    @behaviour TorrentClient.UdpBehaviour
    def open(_port, _opts), do: {:error, :eaddrinuse}
    def send(_socket, _ip, _port, _data), do: {:error, :closed}
    def recv(_socket, _length, _timeout), do: {:error, :timeout}
    def close(_socket), do: :ok
    def sockname(_socket), do: {:error, :closed}
    def resolve(_host), do: {:error, :unresolvable}
  end

  setup do
    sup = start_supervised!({DynamicSupervisor, strategy: :one_for_one})
    name = :"session_#{:erlang.unique_integer([:positive])}"
    tmp = Path.join(System.tmp_dir(), "kog10-session-#{:erlang.unique_integer([:positive])}")
    File.mkdir_p!(tmp)
    on_exit(fn -> File.rm_rf!(tmp) end)

    opts = [
      name: name,
      supervisor: sup,
      announce_timeout: 200,
      max_peers: 2,
      recv_timeout: 2_000,
      piece_timeout: 10_000,
      watchdog_timeout: 5_000,
      # Hermetic: a real DHT node would dial public routers and write
      # the developer's live routing-table cache from the suite.
      dht: false
    ]

    session = start_supervised!(Supervisor.child_spec({Session, opts}, id: name))

    %{sup: sup, session: session, tmp: tmp}
  end

  defp start_session(sup, extra \\ []) do
    name = :"session_#{:erlang.unique_integer([:positive])}"

    opts =
      Keyword.merge(
        [
          name: name,
          supervisor: sup,
          announce_timeout: 200,
          max_peers: 2,
          recv_timeout: 2_000,
          piece_timeout: 10_000,
          watchdog_timeout: 5_000,
          # Hermetic by default: DHT tests opt in explicitly with
          # loopback bootstrap nodes.
          dht: false
        ],
        extra
      )

    # Unique child id: the default (the module) collides on the second session.
    start_supervised!(Supervisor.child_spec({Session, opts}, id: name))
  end

  # -- acceptance --------------------------------------------------------------

  test "repeated subtree crash then give-up reports published progress", %{
    sup: sup,
    tmp: tmp
  } do
    {path, _info, [d0 | _]} = craft(tmp, "cg", 2)
    base = Path.join(tmp, "cg")
    session = start_session(sup, watchdog_timeout: 200)

    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)

    raw = Base.decode16!(id)
    assert %{status: :downloading} = await_status(session, id, :downloading, 5_000)

    # First incarnation verifies piece 0 and publishes it, then crashes.
    pid = await_coordinator(raw)
    :ok = Disk.write_piece(base, :sys.get_state(pid).info, 0, d0)
    send(pid, {:piece_complete, self(), 0})
    assert %{download: %{verified: verified}} = :sys.get_state(pid)
    assert MapSet.member?(verified, 0)

    restarted = crash(raw, pid)
    assert {:ok, %{verified: [0]}} = read_resume(base)
    refute requests?(restarted, 0)

    # A second crash must not regress either: every restart reseeds from
    # the published file rather than its stale start opts.
    again = crash(raw, restarted)
    assert MapSet.member?(:sys.get_state(again).download.verified, 0)
    refute requests?(again, 0)

    # The hung swarm stalls out; the exhausted-facing report carries the
    # progress verified before the crashes, surfaced on the entry.
    assert %{status: :stalled, verified: 1, total: 2} =
             await_status(session, id, :stalled, 10_000)

    assert {:ok, %{verified: [0]}} = read_resume(base)
  end

  # Kill the coordinator (the supervisor restarts it) and wait for the
  # successor incarnation.
  defp crash(raw, pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 5_000
    await_coordinator(raw, pid)
  end

  defp await_coordinator(raw, old \\ nil, tries \\ 200) do
    case Registry.lookup(TorrentClient.Registry, {raw, :coordinator}) do
      [{pid, _}] when pid != old ->
        pid

      _ when tries > 0 ->
        Process.sleep(20)
        await_coordinator(raw, old, tries - 1)

      _ ->
        flunk("coordinator did not start")
    end
  end

  defp requests?(pid, index) do
    Enum.any?(:sys.get_state(pid).workers, fn {_, %{index: got}} -> got == index end)
  end

  defp read_resume(base) do
    with {:ok, bytes} <- Disk.read(Disk.resume_path(base)) do
      Disk.decode_resume(bytes)
    end
  end

  # -- subtree supervisor deaths (torrent_client-y4i) ------------------------

  test "subtree death restarts from published progress", %{sup: sup, tmp: tmp} do
    {path, _info, [d0 | _]} = craft(tmp, "sd", 2)
    base = Path.join(tmp, "sd")
    session = start_session(sup, watchdog_timeout: 30_000)

    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, peers: [hung_peer()]], session)

    raw = Base.decode16!(id)
    assert %{status: :downloading} = await_status(session, id, :downloading, 5_000)

    pid = await_coordinator(raw)
    :ok = Disk.write_piece(base, :sys.get_state(pid).info, 0, d0)
    send(pid, {:piece_complete, self(), 0})
    assert %{download: %{verified: verified}} = :sys.get_state(pid)
    assert MapSet.member?(verified, 0)
    assert {:ok, %{verified: [0]}} = read_resume(base)

    old_sup = kill_subtree(sup)
    _new_sup = await_subtree_sup(sup, old_sup)

    # The session tracks the restarted subtree: still downloading,
    # progress kept, piece 0 not re-requested.
    assert %{status: :downloading} = await_status(session, id, :downloading, 5_000)
    restarted = await_coordinator(raw, pid)
    assert MapSet.member?(:sys.get_state(restarted).download.verified, 0)
    refute requests?(restarted, 0)

    # Pause stops the restarted subtree, not the dead pid: no orphan left.
    assert {:ok, _} = Session.pause(id, session)
    assert_no_subtrees(sup)
  end

  test "a subtree that keeps dying lands a terminal exhausted entry", %{
    sup: sup,
    tmp: tmp
  } do
    {path, _info, [d0 | _]} = craft(tmp, "sk", 2)
    base = Path.join(tmp, "sk")
    session = start_session(sup, watchdog_timeout: 30_000)

    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, peers: [hung_peer()]], session)

    raw = Base.decode16!(id)
    assert %{status: :downloading} = await_status(session, id, :downloading, 5_000)

    pid = await_coordinator(raw)
    :ok = Disk.write_piece(base, :sys.get_state(pid).info, 0, d0)
    send(pid, {:piece_complete, self(), 0})
    assert %{download: %{verified: verified}} = :sys.get_state(pid)
    assert MapSet.member?(verified, 0)
    assert {:ok, %{verified: [0]}} = read_resume(base)

    # Three deaths restart; the fourth exhausts (budget of 3 restarts).
    new = await_subtree_sup(sup, kill_subtree(sup))
    new = await_subtree_sup(sup, kill_pid(new))
    new = await_subtree_sup(sup, kill_pid(new))
    kill_pid(new)

    assert %{status: :exhausted, verified: 1, total: 2} =
             await_status(session, id, :exhausted, 10_000)

    assert_no_subtrees(sup)
    assert {:ok, %{verified: [0]}} = read_resume(base)
  end

  test "a torrent owned by a live subtree waits out the conflict", %{sup: sup, tmp: tmp} do
    {path, _info, _data} = craft(tmp, "cf", 1)
    session_a = start_session(sup, watchdog_timeout: 30_000)
    session_b = start_session(sup, watchdog_timeout: 30_000)

    assert {:ok, _id} =
             Session.add_torrent(
               path,
               [base_dir: Path.join(tmp, "cf-a"), peers: [blackhole()]],
               session_a
             )

    # Same torrent under a second session: its Registry names belong to
    # a live subtree, so the start retries until the deadline and then
    # reports the conflict instead of succeeding or failing instantly.
    started = System.monotonic_time(:millisecond)

    assert {:error, _} =
             Session.add_torrent(
               path,
               [base_dir: Path.join(tmp, "cf-b"), peers: [blackhole()]],
               session_b
             )

    assert System.monotonic_time(:millisecond) - started >= 4_000
  end

  defp kill_pid(pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 5_000
    pid
  end

  # Kill the torrent subtree supervisor (never auto-restarted: the
  # session owns the restart decision) and return the dead pid.
  # No torrent subtrees left running: the daemon-wide DHT node is a
  # permanent sibling and does not count.
  defp assert_no_subtrees(sup) do
    assert [] =
             Enum.filter(
               DynamicSupervisor.which_children(sup),
               &match?({_, _, _, [TorrentClient.TorrentSupervisor]}, &1)
             )
  end

  # Dynamic children always report id :undefined, so match the modules.
  defp kill_subtree(sup) do
    [{_, old, _, [TorrentClient.TorrentSupervisor]}] =
      Enum.filter(
        DynamicSupervisor.which_children(sup),
        &match?({_, _, _, [TorrentClient.TorrentSupervisor]}, &1)
      )

    kill_pid(old)
  end

  defp await_subtree_sup(sup, old, tries \\ 200) do
    found =
      Enum.find(DynamicSupervisor.which_children(sup), fn
        {_, pid, _, [TorrentClient.TorrentSupervisor]} when pid != old -> true
        _ -> false
      end)

    case found do
      {_, pid, _, _} ->
        pid

      _ when tries > 0 ->
        Process.sleep(20)
        await_subtree_sup(sup, old, tries - 1)

      _ ->
        flunk("subtree did not restart")
    end
  end

  # Accept-and-hang on every connection: dials never fail, so the swarm
  # stays quiet (no give-up race) while the test kills subtrees.
  defp hung_peer do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    spawn(fn -> accept_hang(listen) end)
    %Peer{ip_tuple: {127, 0, 0, 1}, port: port}
  end

  defp accept_hang(listen) do
    case :gen_tcp.accept(listen, 10_000) do
      {:ok, sock} ->
        spawn(fn -> :gen_tcp.recv(sock, 0, 60_000) end)
        accept_hang(listen)

      {:error, _} ->
        :ok
    end
  end

  test "two torrents run concurrently", %{session: session, tmp: tmp} do
    {path_a, info_a, data_a} = craft(tmp, "a", 1)
    {path_b, info_b, data_b} = craft(tmp, "b", 1)
    peer_a = seed_for(info_a, data_a)
    peer_b = seed_for(info_b, data_b)

    assert {:ok, id_a} =
             Session.add_torrent(
               path_a,
               [base_dir: Path.join(tmp, "a"), peers: [peer_a]],
               session
             )

    assert {:ok, id_b} =
             Session.add_torrent(
               path_b,
               [base_dir: Path.join(tmp, "b"), peers: [peer_b]],
               session
             )

    assert id_a != id_b
    await_status(session, id_a, :complete)
    await_status(session, id_b, :complete)

    plen = TorrentSeeds.piece_length()
    layout = %{:"piece length" => plen, name: "a.bin", length: plen}
    expected = Enum.at(data_a, 0)
    assert {:ok, ^expected} = Disk.read_piece(Path.join(tmp, "a"), layout, 0)
  end

  test "restart resumes without re-verified loss", %{sup: sup, tmp: tmp} do
    {path, raw_info, data} = craft(tmp, "r", 2)
    base = Path.join(tmp, "r")
    peer = seed_for(raw_info, data)

    # Phase 1: a full download publishes every verified piece to .resume.
    s1 = start_session(sup)
    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [peer]], s1)
    await_status(s1, id, :complete)

    assert {:ok, resume} = Disk.read(Disk.resume_path(base))
    assert {:ok, %{verified: [0, 1], total: 2}} = Disk.decode_resume(resume)

    # Phase 2: a fresh session over the same dir completes with zero
    # peers — nothing is re-downloaded, the resume seeds everything.
    s2 = start_session(sup)
    assert {:ok, ^id} = Session.add_torrent(path, [base_dir: base, peers: []], s2)
    assert %{status: :complete} = await_status(s2, id, :complete, 5_000)
  end

  # -- lifecycle -------------------------------------------------------------

  test "pause stops the subtree and resume restarts it", %{session: session, tmp: tmp} do
    {path, _info, _data} = craft(tmp, "p", 1)
    base = Path.join(tmp, "p")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)
    assert %{status: :downloading} = await_status(session, id, :downloading, 5_000)

    assert {:ok, ^id} = Session.pause(id, session)
    assert %{status: :paused} = await_status(session, id, :paused, 5_000)

    assert {:ok, ^id} = Session.resume(id, session)
    assert %{status: :downloading} = await_status(session, id, :downloading, 5_000)

    assert {:error, :already_running} = Session.resume(id, session)

    assert {:ok, ^id} = Session.forget(id, session)
    assert [] = Session.status(session)
  end

  test "addressing falls back from exact id to prefix to path", %{session: session, tmp: tmp} do
    {path, _info, _data} = craft(tmp, "q", 1)
    base = Path.join(tmp, "q")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)
    prefix = String.slice(id, 0, 8)

    assert {:ok, ^id} = Session.pause(prefix, session)
    assert %{status: :paused} = await_status(session, id, :paused, 5_000)

    assert {:ok, ^id} = Session.resume(path, session)
    assert %{status: :downloading} = await_status(session, id, :downloading, 5_000)

    assert {:error, :already_added} =
             Session.add_torrent(path, [base_dir: base, peers: []], session)

    assert {:error, :not_found} = Session.pause("nope", session)
    assert {:error, :not_found} = Session.resume("nope", session)
    assert {:error, :not_found} = Session.forget("nope", session)
  end

  test "resume on a complete torrent is a no-op", %{session: session, tmp: tmp} do
    {path, raw_info, data} = craft(tmp, "c", 1)
    base = Path.join(tmp, "c")

    assert {:ok, id} =
             Session.add_torrent(
               path,
               [base_dir: base, peers: [seed_for(raw_info, data)]],
               session
             )

    await_status(session, id, :complete)
    assert {:ok, ^id} = Session.resume(id, session)
    assert {:ok, ^id} = Session.pause(id, session)
    assert %{status: :complete} = await_status(session, id, :complete, 5_000)
  end

  test "unreachable trackers retry, then wait exhausted", %{sup: sup, tmp: tmp} do
    # UDP bypasses the test env's HTTP announce stub, so the dead port
    # exercises the real all-trackers-failed path. Short backoffs stand in
    # for the production schedule; the add itself never fails.
    session = start_session(sup, announce_retry_backoffs: [100, 100])
    {path, _info, _data} = craft(tmp, "e", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "e")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :downloading} = Enum.find(Session.status(session), &(&1.id == id))
    assert %{status: :exhausted} = await_status(session, id, :exhausted, 5_000)
  end

  test "pause and resume during an announce does not strand the torrent", %{
    sup: sup,
    tmp: tmp
  } do
    # Both announces park at their connects: pausing then resuming with
    # the first still unanswered, and answering it only after the second
    # parks too, strands the entry on the old code (the stale landing
    # wipes the replacement ref, leaving :downloading with no timer and
    # no workers). No sleeps anywhere: every step gates on a message.
    test = self()
    session = start_session(sup, announce_retry_backoffs: [], announce_timeout: 30_000)
    {gate_port, gate} = gate_tracker(test)
    {path, _info, _data} = craft(tmp, "race", 1, "udp://127.0.0.1:#{gate_port}/announce")
    base = Path.join(tmp, "race")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    raw = Base.decode16!(id)
    assert_receive {:held, ep1}, 5_000

    assert {:ok, ^id} = Session.pause(id, session)
    assert {:ok, ^id} = Session.resume(id, session)
    %{torrents: %{^raw => %{announce_ref: live}}} = :sys.get_state(session)
    assert_receive {:held, ep2}, 5_000

    # Release the first announce and wait for its (stale) landing: the
    # replacement ref must still be present and unchanged afterwards.
    send(gate, {:release, ep1})
    assert_receive {:announced, ^ep1}, 5_000
    await_stale_landed(session, raw)
    assert %{torrents: %{^raw => %{announce_ref: ^live}}} = :sys.get_state(session)

    # Release the replacement: it lands with no peers and, with no
    # retries armed, the entry goes terminal instead of stranding.
    send(gate, {:release, ep2})
    assert_receive {:announced, ^ep2}, 5_000
    assert %{status: :exhausted} = await_status(session, id, :exhausted, 25_000)
  end

  # The stale landing is processed once only the replacement announce
  # remains pending; the entry must still name it.
  defp await_stale_landed(session, raw, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 25_000
    %{torrents: torrents, pending: pending} = :sys.get_state(session)

    settled? =
      case Map.fetch(torrents, raw) do
        {:ok, %{announce_ref: ref}} when is_reference(ref) ->
          map_size(pending) == 1 and Map.has_key?(pending, ref)

        _ ->
          # No ref stored: the stale landing wiped the replacement (the
          # bug) — never settled, so the deadline reports it.
          false
      end

    cond do
      settled? -> :ok
      System.monotonic_time(:millisecond) > deadline -> raise "stale announce never landed"
      true -> Process.sleep(20) && await_stale_landed(session, raw, deadline)
    end
  end

  test "a DOWN for an unknown monitor is ignored", %{session: session} do
    send(session, {:DOWN, make_ref(), self(), :normal})
    assert is_list(Session.status(session))
  end

  test "an announce landing for an unknown ref is ignored", %{session: session} do
    send(session, {:announced, make_ref(), []})
    assert is_list(Session.status(session))
  end

  test "an announce landing on a dead supervisor exhausts the entry", %{tmp: tmp} do
    {:ok, mysup} = DynamicSupervisor.start_link(strategy: :one_for_one)
    Process.unlink(mysup)
    on_exit(fn -> if Process.alive?(mysup), do: Supervisor.stop(mysup) end)

    # The mock HTTP tier answers instantly while the dead UDP tier holds
    # the fan-out open ~200 ms: the landing carries peers (so it reaches
    # subtree start) but cannot resolve before the kill below.
    session = start_session(mysup, announce_retry_backoffs: [])

    {path, _info, _data} =
      craft(tmp, "ds", 1, "http://127.0.0.1:9/announce", %{
        "announce-list" => [["udp://127.0.0.1:9/announce", "http://127.0.0.1:9/announce"]]
      })

    base = Path.join(tmp, "ds")

    log =
      capture_log(fn ->
        assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
        Process.exit(mysup, :kill)
        assert %{status: :exhausted} = await_status(session, id, :exhausted, 25_000)
      end)

    # The error log proves the landing took the start-failure branch
    # (an empty swarm would exhaust silently through the retry timer).
    assert log =~ "announced subtree start failed"
  end

  test "a DHT that fails to start degrades to tracker-only discovery", %{sup: sup, tmp: tmp} do
    dht_name = :"dhtfail_#{:erlang.unique_integer([:positive])}"

    # The DHT starts with the session, so the failure warning lands
    # before any torrent exists: capture the boot, not the add.
    log =
      capture_log(fn ->
        send(
          self(),
          {:session,
           start_session(sup,
             udp: FailingUdp,
             announce_retry_backoffs: [],
             dht: true,
             dht_name: dht_name
           )}
        )
      end)

    assert_received {:session, session}
    assert log =~ "DHT node failed to start"

    {path, _info, _data} = craft(tmp, "nd", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "nd")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert :sys.get_state(session).dht == nil
    assert %{status: :exhausted} = await_status(session, id, :exhausted, 25_000)
  end

  test "an unreadable config file fails session boot", %{sup: sup, tmp: tmp} do
    path = Path.join(tmp, "bad.conf")
    File.write!(path, "not a config\n")
    name = :"badcfg_#{:erlang.unique_integer([:positive])}"

    # start_link links: trap exits so the init raise reads as a return
    # instead of killing the test (proc_lib unlinks on failure, so no
    # EXIT message follows).
    Process.flag(:trap_exit, true)

    assert {:error, {%RuntimeError{message: message}, _}} =
             Session.start_link(name: name, supervisor: sup, config_path: path)

    assert message =~ "invalid config"
  end

  # Every op settles synchronously (pause/resume/forget reply after
  # applying), so the invariant below holds on every observation with
  # no sleeps: announcements landing concurrently only move the entry
  # between consistent states, never through an inconsistent one.
  property "announce refs always resolve against pending announces", %{sup: sup, tmp: tmp} do
    check all(
            ops <- list_of(member_of([:pause, :resume]), min_length: 1, max_length: 6),
            max_runs: 8
          ) do
      name = "ops_#{:erlang.unique_integer([:positive])}"
      # Dead-port UDP announces cannot resolve inside the 200 ms fan-out
      # budget, so back-to-back ops interleave with in-flight announces —
      # the stale-landing shape, on every random sequence.
      session = start_session(sup, announce_retry_backoffs: [100])
      {path, _info, _data} = craft(tmp, name, 1, "udp://127.0.0.1:9/announce")

      {:ok, id} = Session.add_torrent(path, [base_dir: Path.join(tmp, name)], session)
      assert_announce_refs_resolve(session)

      Enum.each(ops, fn
        :pause -> Session.pause(id, session)
        :resume -> Session.resume(id, session)
      end)

      assert_announce_refs_resolve(session)
    end
  end

  property "every announce carries the entry's stable key", %{sup: sup, tmp: tmp} do
    check all(
            ops <- list_of(member_of([:pause, :resume]), min_length: 1, max_length: 4),
            max_runs: 8
          ) do
      test = self()
      name = "key_#{:erlang.unique_integer([:positive])}"
      # No retries: the mailbox holds exactly the announces this run
      # caused, so draining proves every one of them, not a stale one.
      session = start_session(sup, announce_retry_backoffs: [])
      track_port = start_tracker(test)
      {path, _info, _data} = craft(tmp, name, 1, "udp://127.0.0.1:#{track_port}/announce")

      {:ok, id} = Session.add_torrent(path, [base_dir: Path.join(tmp, name)], session)
      raw = Base.decode16!(id)

      Enum.each(ops, fn
        :pause -> Session.pause(id, session)
        :resume -> Session.resume(id, session)
      end)

      # Quiescence is status-independent: no pending announce and no
      # stored ref means every announce this run caused has fully
      # landed — and each one's key message precedes its landing.
      await_announces_settled(session, raw)

      %{torrents: %{^raw => %{key: key}}} = :sys.get_state(session)
      keys = drain_announce_keys()
      assert keys != []
      assert Enum.all?(keys, &(&1 == key))
    end
  end

  # No announce in flight and none stored: every announce so far has
  # landed, so its tracker-side effects (key messages) all happened.
  defp await_announces_settled(session, raw, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 25_000

    settled? =
      case :sys.get_state(session) do
        %{torrents: %{^raw => entry}, pending: pending} ->
          pending == %{} and not Map.has_key?(entry, :announce_ref)

        _ ->
          false
      end

    cond do
      settled? ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        raise "announces never settled"

      true ->
        Process.sleep(20) && await_announces_settled(session, raw, deadline)
    end
  end

  # A stored announce ref must name a live pending announce: the ref
  # and the pending entry are written and cleared together.
  defp assert_announce_refs_resolve(session) do
    %{torrents: torrents, pending: pending} = :sys.get_state(session)

    Enum.each(torrents, fn {_raw, entry} ->
      case Map.fetch(entry, :announce_ref) do
        {:ok, ref} -> assert Map.has_key?(pending, ref)
        :error -> :ok
      end
    end)
  end

  # Every announce key sent so far, oldest first; the caller establishes
  # completion first, so a quiet mailbox means drained, not slow.
  defp drain_announce_keys(acc \\ []) do
    receive do
      {:announce_key, k} -> drain_announce_keys([k | acc])
    after
      100 -> Enum.reverse(acc)
    end
  end

  test "lifecycle transitions are logged", %{session: session, tmp: tmp} do
    {path, _info, _data} = craft(tmp, "logged", 1)
    base = Path.join(tmp, "logged")

    log =
      capture_log(fn ->
        {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)
        assert {:ok, ^id} = Session.pause(id, session)
      end)

    assert log =~ "added"
    assert log =~ "paused"
  end

  test "garbage and foreign resume bytes are ignored", %{session: session, tmp: tmp} do
    {path, raw_info, data} = craft(tmp, "g", 1)
    base = Path.join(tmp, "g")
    File.mkdir_p!(base)

    File.write!(Disk.resume_path(base), "not a term")
    peer = seed_for(raw_info, data)
    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [peer]], session)
    await_status(session, id, :complete)

    {:ok, foreign} =
      Disk.encode_resume(%{
        info_hash: :crypto.strong_rand_bytes(20),
        verified: [0],
        total: 1,
        piece_length: TorrentSeeds.piece_length()
      })

    {path2, raw_info2, data2} = craft(tmp, "g2", 1)
    base2 = Path.join(tmp, "g2")
    File.mkdir_p!(base2)
    File.write!(Disk.resume_path(base2), foreign)

    assert {:ok, id2} =
             Session.add_torrent(
               path2,
               [base_dir: base2, peers: [seed_for(raw_info2, data2)]],
               session
             )

    await_status(session, id2, :complete)

    # A directory at the resume path fails the read itself: foreign
    # dotfiles must not break the add either.
    {path3, raw_info3, data3} = craft(tmp, "g3", 1)
    base3 = Path.join(tmp, "g3")
    File.mkdir_p!(base3)
    File.mkdir_p!(Disk.resume_path(base3))

    assert {:ok, id3} =
             Session.add_torrent(
               path3,
               [base_dir: base3, peers: [seed_for(raw_info3, data3)]],
               session
             )

    await_status(session, id3, :complete)
  end

  # -- ports -----------------------------------------------------------------

  test "explicit port is honored and an occupied one falls back", %{sup: sup} do
    {:ok, occupied_sock} = :gen_tcp.listen(0, [])
    {:ok, occupied} = :inet.port(occupied_sock)

    taken = start_session(sup, port: occupied)
    assert Session.port(taken) != occupied

    {:ok, free_sock} = :gen_tcp.listen(0, [])
    {:ok, free} = :inet.port(free_sock)
    :gen_tcp.close(free_sock)

    honored = start_session(sup, port: free)
    assert Session.port(honored) == free

    # The default server is the app session itself.
    assert is_integer(Session.port())

    :gen_tcp.close(occupied_sock)
  end

  # -- remove (kog.25) ---------------------------------------------------------

  test "dry-run lists targets without deleting", %{session: session, tmp: tmp} do
    {path, raw_info, data} = craft(tmp, "d", 1)
    base = Path.join(tmp, "d")

    assert {:ok, id} =
             Session.add_torrent(
               path,
               [base_dir: base, peers: [seed_for(raw_info, data)]],
               session
             )

    await_status(session, id, :complete)
    layout_file = Path.join(base, "d.bin")

    assert {:ok, ^id, targets} = Session.remove(id, [dry_run: true], session)
    assert Disk.resume_path(base) in targets
    assert layout_file in targets
    assert File.exists?(layout_file)
    assert [%{status: :complete}] = Session.status(session)
  end

  # Residue: the remove layout-failure arms (handler reply plus entry
  # log) are uncovered on purpose — entries always carry a valid
  # bento.info, so Torrent.layout/1 cannot fail here; the arms are
  # fail-closed insurance against deleting blind if that invariant
  # ever breaks.
  test "remove deletes layout files and resume but keeps strangers", %{session: session, tmp: tmp} do
    {path, raw_info, data} = craft(tmp, "x", 1)
    base = Path.join(tmp, "x")

    assert {:ok, id} =
             Session.add_torrent(
               path,
               [base_dir: base, peers: [seed_for(raw_info, data)]],
               session
             )

    await_status(session, id, :complete)
    stray = Path.join(base, "stray.txt")
    File.write!(stray, "not ours")

    assert {:ok, ^id, _files} = Session.remove(id, [], session)
    assert [] = Session.status(session)
    refute File.exists?(Path.join(base, "x.bin"))
    refute File.exists?(Disk.resume_path(base))
    assert File.exists?(stray)
    assert File.dir?(base)
  end

  test "remove of an unknown torrent fails", %{session: session} do
    assert {:error, :not_found} = Session.remove("nope", [], session)
  end

  test "per-add announce timeout bounds a hanging tracker", %{sup: sup, tmp: tmp} do
    {:ok, hang} = :gen_udp.open(0, [:binary])
    {:ok, hang_port} = :inet.port(hang)
    on_exit(fn -> :gen_udp.close(hang) end)

    # No session-level timeout: the 10 s default would apply without the fix.
    name = :"timeout_#{:erlang.unique_integer([:positive])}"

    session =
      start_supervised!(
        Supervisor.child_spec(
          {Session,
           [
             name: name,
             supervisor: sup,
             max_peers: 2,
             announce_retry_backoffs: [100, 100],
             dht: false
           ]},
          id: name
        )
      )

    {path, _info, _data} = craft(tmp, "hto", 1, "udp://127.0.0.1:#{hang_port}/announce")
    base = Path.join(tmp, "hto")
    started = System.monotonic_time(:millisecond)

    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, announce_timeout: 50], session)

    assert %{status: :exhausted} = TorrentSeeds.await_status(session, id, :exhausted, 5_000)
    assert System.monotonic_time(:millisecond) - started < 4_000
  end

  test "terminal reports stop the subtree and update status; unknown and skipped reports are ignored",
       %{sup: sup, tmp: tmp} do
    session = start_session(sup, announce_retry_backoffs: [100, 100])
    {path, _info, _data} = craft(tmp, "rep", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "rep")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)
    raw = Base.decode16!(id)

    send(session, {:peer_skipped, {{1, 2, 3, 4}, 5}})
    assert %{status: :downloading} = TorrentSeeds.await_status(session, id, :downloading, 5_000)

    # A zero-progress give-up re-announces instead of going terminal: the
    # entry stays downloading, then exhausts once retries run out.
    send(session, {:download_stalled, raw})
    assert %{status: :downloading} = Enum.find(Session.status(session), &(&1.id == id))
    assert %{status: :exhausted} = TorrentSeeds.await_status(session, id, :exhausted, 5_000)
    # The lingering supervisor is gone: names freed, nothing dialing.
    assert_no_subtrees(sup)
    assert [] = Registry.lookup(TorrentClient.Registry, {raw, :coordinator})
    assert [] = Registry.lookup(TorrentClient.Registry, {raw, :peer_sup})

    # Reports for forgotten torrents are dropped, never crash.
    send(session, {:torrent_complete, :crypto.strong_rand_bytes(20)})
    Process.sleep(100)
    assert %{status: :exhausted} = TorrentSeeds.await_status(session, id, :exhausted, 5_000)

    # A give-up with nonsense numbers keeps the published progress.
    send(session, {:swarm_exhausted, raw, %{verified: 99, total: 7}})
    Process.sleep(100)
    entry = Enum.find(Session.status(session), &(&1.id == id))
    assert entry.total == 1
    assert entry.verified <= entry.total
  end

  test "adding a missing file fails without touching the table", %{session: session, tmp: tmp} do
    assert {:error, :enoent} =
             Session.add_torrent(
               "/nonexistent.torrent",
               [base_dir: Path.join(tmp, "zz")],
               session
             )

    assert [] = Session.status(session)
  end

  test "a dead supervisor fails the add but spares the session", %{tmp: tmp} do
    name = :"dsup_#{:erlang.unique_integer([:positive])}"

    sup =
      start_supervised!(
        Supervisor.child_spec({DynamicSupervisor, strategy: :one_for_one}, id: name)
      )

    session = start_session(sup)
    Supervisor.stop(sup)

    {path, _info, _data} = craft(tmp, "dsup", 1)

    assert {:error, _} =
             Session.add_torrent(path, [base_dir: Path.join(tmp, "dsup")], session)

    assert [] = Session.status(session)
  end

  test "pause and resume work on waiting entries", %{sup: sup, tmp: tmp} do
    session = start_session(sup, announce_retry_backoffs: [100, 100])
    {path, _info, _data} = craft(tmp, "w", 1, "udp://127.0.0.1:9/announce")
    base = Path.join(tmp, "w")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :exhausted} = TorrentSeeds.await_status(session, id, :exhausted, 5_000)

    assert {:ok, ^id} = Session.pause(id, session)
    assert %{status: :paused} = TorrentSeeds.await_status(session, id, :paused, 5_000)
  end

  test "resume after the torrent file vanished fails", %{session: session, tmp: tmp} do
    {path, _info, _data} = craft(tmp, "gone", 1)
    base = Path.join(tmp, "gone")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)
    assert {:ok, ^id} = Session.pause(id, session)
    File.rm!(path)

    assert {:error, :enoent} = Session.resume(id, session)
  end

  test "unwritable data fails removal loudly but still forgets", %{session: session, tmp: tmp} do
    {path, raw_info, data} = craft(tmp, "ro", 1)
    base = Path.join(tmp, "ro")

    assert {:ok, id} =
             Session.add_torrent(
               path,
               [base_dir: base, peers: [seed_for(raw_info, data)]],
               session
             )

    TorrentSeeds.await_status(session, id, :complete)
    File.chmod!(base, 0o555)

    try do
      assert {:ok, ^id, _files} = Session.remove(id, [], session)
      assert [] = Session.status(session)
      assert File.exists?(Path.join(base, "ro.bin"))
    after
      File.chmod!(base, 0o755)
    end
  end

  test "a dead supervisor does not trap pause", %{session: session, tmp: tmp} do
    {path, _info, _data} = craft(tmp, "ds", 1)
    base = Path.join(tmp, "ds")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)

    session |> :sys.get_state() |> Map.fetch!(:supervisor) |> Supervisor.stop()

    assert {:ok, ^id} = Session.pause(id, session)
    assert %{status: :paused} = TorrentSeeds.await_status(session, id, :paused, 5_000)
  end

  test "non-binary addressing fails closed", %{session: session} do
    assert {:error, :not_found} = Session.pause(:atom, session)
    assert {:error, :not_found} = Session.forget(123, session)
  end

  test "webseed urls start a download with a dead swarm", %{sup: sup, tmp: tmp} do
    test = self()
    session = start_session(sup, webseed_http: WebseedStub)

    {path, _info, [data]} =
      craft(tmp, "w", 1, "http://127.0.0.1:9/announce", %{"url-list" => ["https://x/w.bin"]})

    base = Path.join(tmp, "w")
    {:ok, gate} = Agent.start_link(fn -> :closed end)
    url = "https://x/w.bin"

    :ok =
      WebseedStub.register(url, fn _url, [{"range", "bytes=0-16383"}] ->
        send(test, :fetching)
        wait_gate(gate, 250)
        {:ok, %Tesla.Env{status: 206, body: data}}
      end)

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: []], session)
    # Webseed URLs alone keep the torrent out of exhausted...
    assert_receive :fetching, 5_000
    found = Enum.find(Session.status(session), &(&1.id == id))
    assert found.status == :downloading

    # ...and the fetched bytes verify through the normal piece path.
    Agent.update(gate, fn _ -> :open end)
    assert %{status: :complete} = TorrentSeeds.await_status(session, id, :complete)

    info = %{
      :"piece length" => TorrentSeeds.piece_length(),
      name: "w.bin",
      length: TorrentSeeds.piece_length()
    }

    assert {:ok, ^data} = Disk.read_piece(base, info, 0)
    assert WebseedStub.calls(url) == 1
  end

  defp wait_gate(_gate, 0), do: flunk("webseed gate never opened")

  defp wait_gate(gate, n) do
    if Agent.get(gate, & &1) == :open do
      :ok
    else
      Process.sleep(20)
      wait_gate(gate, n - 1)
    end
  end

  test "announces carry one stable key per torrent", %{sup: sup, tmp: tmp} do
    test = self()
    # No retries: every announce lands in the mailbox, so the receive
    # after resume cannot read a stale pre-resume announce and pass
    # even if resume rotated the key.
    session = start_session(sup, announce_retry_backoffs: [])
    track_port = start_tracker(test)

    {path, _info, _data} = craft(tmp, "key", 1, "udp://127.0.0.1:#{track_port}/announce")
    base = Path.join(tmp, "key")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert_receive {:announce_key, k1}, 5_000
    await_status(session, id, :exhausted, 5_000)

    # Resume re-announces the same torrent: the key must not rotate.
    assert {:ok, ^id} = Session.resume(id, session)
    assert_receive {:announce_key, k2}, 5_000
    assert k1 == k2
  end

  test "out-of-range keys fail the add instead of corrupting the announce", %{
    session: session,
    tmp: tmp
  } do
    {path, _info, _data} = craft(tmp, "badkey", 1)
    base = Path.join(tmp, "badkey")

    assert {:error, _} = Session.add_torrent(path, [base_dir: base, key: nil], session)
    assert {:error, _} = Session.add_torrent(path, [base_dir: base, key: 0x1_0000_0000], session)
    assert {:error, _} = Session.add_torrent(path, [base_dir: base, key: -1], session)
    assert [] = Session.status(session)
  end

  # Loopback UDP tracker: answers connects, records announce keys,
  # returns no peers. Real datagrams, no mocks — the announce path runs
  # in a spawned task that Mox cannot see.
  defp start_tracker(test) do
    {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
    {:ok, port} = :inet.port(sock)
    spawn(fn -> track_loop(sock, test) end)
    port
  end

  # UDP tracker that parks every connect until released by endpoint,
  # then answers the announce leg with no peers. The two exchange legs
  # carry different transaction ids, so connects and announces are
  # keyed by client endpoint instead (each exchange owns its socket).
  defp gate_tracker(test) do
    {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
    {:ok, port} = :inet.port(sock)
    pid = spawn(fn -> gate_loop(sock, test) end)
    {port, pid}
  end

  defp gate_loop(sock, test, conns \\ %{}, released \\ MapSet.new()) do
    receive do
      {:release, ep} ->
        case Map.fetch(conns, ep) do
          {:ok, {ip, port, xid}} ->
            :gen_udp.send(sock, ip, port, <<0::32-big, xid::32-big, 0x1234::64-big>>)

          :error ->
            :ok
        end

        gate_loop(sock, test, conns, MapSet.put(released, ep))
    after
      0 ->
        case :gen_udp.recv(sock, 0, 100) do
          {:ok, {ip, port, <<0x41727101980::64-big, 0::32-big, xid::32-big>>}} ->
            ep = {ip, port}
            send(test, {:held, ep})
            gate_loop(sock, test, Map.put(conns, ep, {ip, port, xid}), released)

          {:ok, {ip, port, <<_conn::64-big, 1::32-big, axid::32-big, _rest::binary>>}} ->
            ep = {ip, port}

            if MapSet.member?(released, ep) do
              send(test, {:announced, ep})

              :gen_udp.send(
                sock,
                ip,
                port,
                <<1::32-big, axid::32-big, 0::32-big, 0::32-big, 0::32-big>>
              )
            end

            gate_loop(sock, test, conns, released)

          _ ->
            gate_loop(sock, test, conns, released)
        end
    end
  end

  defp track_loop(sock, test) do
    case :gen_udp.recv(sock, 0, 5_000) do
      {:ok, {ip, port, <<0x41727101980::64-big, 0::32-big, xid::32-big>>}} ->
        :gen_udp.send(sock, ip, port, <<0::32-big, xid::32-big, 0x1234::64-big>>)
        track_loop(sock, test)

      {:ok,
       {ip, port,
        <<_conn::64-big, 1::32-big, xid::32-big, _ih::20-binary, _pid::20-binary, _dl::64-big,
          _left::64-big, _up::64-big, _ev::32-big, _ip::32-big, key::32-big, _rest::binary>>}} ->
        send(test, {:announce_key, key})
        :gen_udp.send(sock, ip, port, <<1::32-big, xid::32-big, 0::32-big, 0::32-big, 0::32-big>>)
        track_loop(sock, test)

      {:error, :timeout} ->
        # Idle between announces: keep serving.
        track_loop(sock, test)

      _ ->
        # Socket closed (test over): stop instead of spinning on errors.
        :ok
    end
  end

  test "config file port is honored when free", %{sup: sup, tmp: tmp} do
    {:ok, sock} = :gen_tcp.listen(0, [])
    {:ok, free} = :inet.port(sock)
    :gen_tcp.close(sock)

    cfg = Path.join(tmp, "client.conf")
    File.write!(cfg, "# comment\nport=#{free}\n")

    session = start_session(sup, config_path: cfg)
    assert Session.port(session) == free
  end

  test "malformed config fails the start instead of booting deaf", %{sup: sup, tmp: tmp} do
    cfg = Path.join(tmp, "bad.conf")
    File.write!(cfg, "port=banana\n")
    name = :"badcfg_#{:erlang.unique_integer([:positive])}"

    Process.flag(:trap_exit, true)
    assert {:error, _} = Session.start_link(name: name, supervisor: sup, config_path: cfg)
  end

  test "add replies while a hanging tracker is still unanswered", %{sup: sup, tmp: tmp} do
    {:ok, hang} = :gen_udp.open(0, [:binary])
    {:ok, hang_port} = :inet.port(hang)
    on_exit(fn -> :gen_udp.close(hang) end)

    name = :"nonblock_#{:erlang.unique_integer([:positive])}"

    session =
      start_supervised!(
        Supervisor.child_spec(
          {Session, [name: name, supervisor: sup, max_peers: 2, dht: false]},
          id: name
        )
      )

    {path, _info, _data} = craft(tmp, "nb", 1, "udp://127.0.0.1:#{hang_port}/announce")
    base = Path.join(tmp, "nb")
    started = System.monotonic_time(:millisecond)

    # A 5 s announce budget: the old sync add blocked past it, so a fast
    # reply plus a visible pending entry pins the session staying responsive.
    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, announce_timeout: 5_000], session)

    assert System.monotonic_time(:millisecond) - started < 4_000
    assert %{status: :downloading} = Enum.find(Session.status(session), &(&1.id == id))
  end

  test "stray messages leave entries intact", %{tmp: tmp, session: session} do
    {path, _info, _data} = craft(tmp, "stray", 1)
    base = Path.join(tmp, "stray")

    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)

    assert %{status: :downloading} = await_status(session, id, :downloading)

    send(session, {:block_progress, 0})
    send(session, :unexpected)

    assert %{status: :downloading, id: ^id} =
             Enum.find(Session.status(session), &(&1.id == id))

    assert Process.alive?(session)
  end

  test "live progress is visible; stale progress is ignored", %{tmp: tmp, session: session} do
    {path, _info, _data} = craft(tmp, "lp", 2)
    base = Path.join(tmp, "lp")

    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)

    assert %{status: :downloading} = await_status(session, id, :downloading)
    raw = Base.decode16!(id)

    send(session, {:piece_progress, raw, %{verified: 1, total: 2}})
    assert_poll(fn -> Enum.find(Session.status(session), &(&1.id == id)) end, 1)

    send(session, {:piece_progress, raw, %{verified: 2, total: 99}})
    send(session, {:piece_progress, <<0::160>>, %{verified: 1, total: 2}})
    Process.sleep(100)

    assert %{verified: 1} = Enum.find(Session.status(session), &(&1.id == id))
  end

  defp assert_poll(find, verified, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 5_000
    entry = find.()

    cond do
      match?(%{verified: ^verified}, entry) ->
        entry

      System.monotonic_time(:millisecond) > deadline ->
        raise "timed out waiting for verified=#{verified}: #{inspect(entry)}"

      true ->
        Process.sleep(50) && assert_poll(find, verified, deadline)
    end
  end

  test "out-of-range announce keys fail the add", %{tmp: tmp, session: session} do
    {path, _info, _data} = craft(tmp, "key", 1)
    base = Path.join(tmp, "key")
    too_big = 0xFFFFFFFF + 1

    assert {:error, {:invalid_key, -1}} =
             Session.add_torrent(path, [base_dir: base, key: -1], session)

    assert {:error, {:invalid_key, ^too_big}} =
             Session.add_torrent(path, [base_dir: base, key: too_big], session)

    assert Session.status(session) == []
  end

  test "empty announces retry with backoff, then exhaust", %{sup: sup, tmp: tmp} do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    port = empty_tracker(counter)
    session = start_session(sup, announce_retry_backoffs: [50, 50])

    {path, _info, _data} = craft(tmp, "rt", 1, "udp://127.0.0.1:#{port}/announce")
    base = Path.join(tmp, "rt")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :downloading} = await_status(session, id, :downloading, 2_000)
    assert %{status: :exhausted} = await_status(session, id, :exhausted, 5_000)
    assert Agent.get(counter, & &1) >= 3
  end

  test "pause cancels a scheduled re-announce", %{sup: sup, tmp: tmp} do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    port = empty_tracker(counter)
    session = start_session(sup, announce_retry_backoffs: [400])

    {path, _info, _data} = craft(tmp, "pr", 1, "udp://127.0.0.1:#{port}/announce")
    base = Path.join(tmp, "pr")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    assert %{status: :downloading} = await_status(session, id, :downloading, 2_000)

    await_counter(counter, 1)
    # Arming first: the counter only proves the tracker was hit, not
    # that the retry timer this pause must cancel is scheduled.
    await_armed(session, Base.decode16!(id))
    assert {:ok, ^id} = Session.pause(id, session)

    Process.sleep(700)
    assert Agent.get(counter, & &1) == 1
    assert %{status: :paused} = Enum.find(Session.status(session), &(&1.id == id))
  end

  test "zero-progress give-up re-announces instead of going terminal", %{
    sup: sup,
    tmp: tmp
  } do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    port = empty_tracker(counter)
    session = start_session(sup, announce_retry_backoffs: [50, 50])

    {path, _info, _data} = craft(tmp, "zg", 2, "udp://127.0.0.1:#{port}/announce")
    base = Path.join(tmp, "zg")

    # Active download first: a hanging peer starts the coordinator
    # without arming any retry, so the report below is what triggers
    # discovery — not the background empty-announce path.
    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)

    raw = Base.decode16!(id)
    assert %{status: :downloading} = await_status(session, id, :downloading, 2_000)
    await_subtree(session, raw)

    send(session, {:swarm_exhausted, raw, %{verified: 0, total: 2}})

    # The report armed a retry instead of going terminal: still
    # downloading with a pending generation, observed synchronously.
    await_armed(session, raw)
    assert %{status: :downloading} = Enum.find(Session.status(session), &(&1.id == id))

    assert %{status: :exhausted} = await_status(session, id, :exhausted, 5_000)
    assert Agent.get(counter, & &1) == 2
  end

  test "a give-up with no retries left goes terminal", %{sup: sup, tmp: tmp} do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    port = empty_tracker(counter)
    session = start_session(sup, announce_retry_backoffs: [50])

    {path, _info, _data} = craft(tmp, "zr", 2, "udp://127.0.0.1:#{port}/announce")
    base = Path.join(tmp, "zr")

    assert {:ok, id} =
             Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)

    raw = Base.decode16!(id)
    assert %{status: :downloading} = await_status(session, id, :downloading, 2_000)
    await_subtree(session, raw)

    # First give-up arms the only retry; a second give-up with the
    # budget spent goes terminal instead of re-arming — a flapping
    # swarm that ran out of retries must not re-announce forever. The
    # report lands far inside the 50 ms timer, so the order is exact.
    send(session, {:swarm_exhausted, raw, %{verified: 0, total: 2}})
    await_armed(session, raw)

    send(session, {:swarm_exhausted, raw, %{verified: 0, total: 2}})
    assert %{status: :exhausted} = await_status(session, id, :exhausted, 5_000)
  end

  test "a stale retry token never re-announces", %{sup: sup, tmp: tmp} do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    port = empty_tracker(counter)
    session = start_session(sup, announce_retry_backoffs: [60_000, 60_000])

    {path, _info, _data} = craft(tmp, "tok", 1, "udp://127.0.0.1:#{port}/announce")
    base = Path.join(tmp, "tok")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    raw = Base.decode16!(id)
    await_counter(counter, 1)
    await_armed(session, raw)

    %{torrents: %{^raw => entry}} = :sys.get_state(session)

    # A timer from a previous incarnation carries a foreign token.
    send(session, {:retry_announce, raw, entry.retry_gen, make_ref()})
    Process.sleep(200)
    assert Agent.get(counter, & &1) == 1

    # The entry's own token still re-announces.
    send(session, {:retry_announce, raw, entry.retry_gen, Map.get(entry, :incarnation)})
    await_counter(counter, 2)
  end

  test "a restarted session reuses the surviving DHT node", %{sup: sup, tmp: tmp} do
    name = :"dht_reuse_#{:erlang.unique_integer([:positive])}"

    {:ok, _} =
      DynamicSupervisor.start_child(
        sup,
        {TorrentClient.DhtServer, [name: name, port: 0, dht_cache_path: Path.join(tmp, "x.dat")]}
      )

    session = start_session(sup, dht: true, dht_name: name, dht_bootstrap_nodes: [])
    assert :sys.get_state(session).dht == name
  end

  test "a private torrent carries its flag into the session entry", %{sup: sup, tmp: tmp} do
    session = start_session(sup)
    {path, _info, _data} = craft_private(tmp, "pfl", 1)
    base = Path.join(tmp, "pfl")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base], session)
    raw = Base.decode16!(id)
    assert %{torrents: %{^raw => %{private: true}}} = :sys.get_state(session)
  end

  # The retry is armed once the entry carries the next generation:
  # announcing only proves the tracker was hit, not that the timer
  # the pause must beat is scheduled.
  defp await_armed(session, raw, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 5_000

    armed? =
      case :sys.get_state(session) do
        %{torrents: %{^raw => %{retry_gen: gen}}} when gen >= 1 -> true
        _ -> false
      end

    cond do
      armed? ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        raise "timed out waiting for an armed retry"

      true ->
        Process.sleep(20) && await_armed(session, raw, deadline)
    end
  end

  # The subtree is up once the entry holds a live supervisor.
  defp await_subtree(session, raw, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 5_000

    started? =
      case :sys.get_state(session) do
        %{torrents: %{^raw => %{sup: sup}}} when is_pid(sup) -> true
        _ -> false
      end

    cond do
      started? ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        raise "timed out waiting for subtree"

      true ->
        Process.sleep(20) && await_subtree(session, raw, deadline)
    end
  end

  defp await_counter(counter, n, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 5_000

    cond do
      Agent.get(counter, & &1) >= n ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        raise "timed out waiting for #{n} announces"

      true ->
        Process.sleep(20) && await_counter(counter, n, deadline)
    end
  end

  # Loopback UDP tracker that counts announces and always answers with
  # an empty swarm.
  defp empty_tracker(counter) do
    {:ok, sock} = :gen_udp.open(0, [:binary, active: false])
    {:ok, port} = :inet.port(sock)
    on_exit(fn -> :gen_udp.close(sock) end)
    spawn(fn -> empty_loop(sock, counter) end)
    port
  end

  defp empty_loop(sock, counter) do
    case :gen_udp.recv(sock, 0, 5_000) do
      {:ok, {ip, port, <<0x41727101980::64-big, 0::32-big, xid::32-big>>}} ->
        :gen_udp.send(sock, ip, port, <<0::32-big, xid::32-big, 0x1234::64-big>>)
        empty_loop(sock, counter)

      {:ok, {ip, port, <<_conn::64-big, 1::32-big, xid::32-big, _rest::binary>>}} ->
        Agent.update(counter, &(&1 + 1))
        :gen_udp.send(sock, ip, port, <<1::32-big, xid::32-big, 0::32-big, 0::32-big, 0::32-big>>)
        empty_loop(sock, counter)

      {:error, :timeout} ->
        empty_loop(sock, counter)

      _ ->
        :ok
    end
  end

  test "added torrents carry their canonical info bytes for metadata serving", %{
    session: session,
    tmp: tmp
  } do
    {path, raw_info, _data} = craft(tmp, "meta", 1)
    base = Path.join(tmp, "meta")

    assert {:ok, id} = Session.add_torrent(path, [base_dir: base, peers: [blackhole()]], session)
    raw = Base.decode16!(id)
    expected = Bento.encode!(raw_info)

    assert %{metadata: ^expected} = :sys.get_state(session).torrents[raw]
  end

  describe "magnet links (BEP-9)" do
    test "a magnet resolves to metadata and downloads", %{session: session, tmp: tmp} do
      data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
      hashes = Enum.map(data, &:crypto.hash(:sha, &1))

      info = %{
        "length" => 2 * 16_384,
        "name" => "mag.bin",
        "piece length" => 16_384,
        "pieces" => Enum.join(hashes)
      }

      metadata = Bento.encode!(info)
      info_hash = :crypto.hash(:sha, metadata)
      hex = Base.encode16(info_hash)

      uri =
        "magnet:?xt=urn:btih:#{hex}&dn=mag&tr=https://t.example/announce&tr=https://u.example/announce"

      port = seed_magnet(info_hash, metadata, data)

      base = Path.join(tmp, "mag")

      log =
        capture_log(fn ->
          assert {:ok, ^hex} =
                   Session.add_magnet(
                     uri,
                     [base_dir: base, peers: [%Peer{ip_tuple: {127, 0, 0, 1}, port: port}]],
                     session
                   )
        end)

      # Tracker URLs can carry passkeys: never log the raw URI.
      refute log =~ "t.example"
      assert log =~ hex

      assert %{status: :complete} = await_status(session, hex, :complete, 20_000)
      assert File.read!(Path.join(base, "mag.bin")) == Enum.join(data)
      # Both trackers survive the handoff as announce-list.
      {:ok, torrent} = Bento.decode(File.read!(base <> ".torrent"))

      assert torrent["announce-list"] == [
               ["https://t.example/announce"],
               ["https://u.example/announce"]
             ]

      assert File.exists?(base <> ".torrent")
    end

    test "a bad magnet is rejected", %{session: session} do
      assert {:error, _} = Session.add_magnet("magnet:?dn=mag", [], session)
    end

    test "fetch workers are supervised temporary children, not session links", %{
      session: session,
      tmp: tmp,
      sup: sup
    } do
      data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
      hashes = Enum.map(data, &:crypto.hash(:sha, &1))

      info = %{
        "length" => 2 * 16_384,
        "name" => "sup.bin",
        "piece length" => 16_384,
        "pieces" => Enum.join(hashes)
      }

      metadata = Bento.encode!(info)
      hex = metadata |> then(&:crypto.hash(:sha, &1)) |> Base.encode16()
      port = seed_magnet(:crypto.hash(:sha, metadata), metadata, data)
      base = Path.join(tmp, "sup")

      assert {:ok, ^hex} =
               Session.add_magnet(
                 "magnet:?xt=urn:btih:#{hex}",
                 [base_dir: base, peers: [%Peer{ip_tuple: {127, 0, 0, 1}, port: port}]],
                 session
               )

      raw = Base.decode16!(hex)
      %{fetch: fetch} = :sys.get_state(session).torrents[raw]
      assert map_size(fetch) == 1
      [{_mon, pid}] = Map.to_list(fetch)
      # Owned by the session's own fetch supervisor, not the shared
      # one — and never linked to the session itself.
      %{fetch_sup: fetch_sup} = :sys.get_state(session)
      children = DynamicSupervisor.which_children(fetch_sup)
      assert Enum.any?(children, fn {_, cpid, _, _} -> cpid == pid end)
      {:links, links} = Process.info(session, :links)
      refute pid in links
      assert %{status: :complete} = await_status(session, hex, :complete, 20_000)
    end

    test "a traversal display name never becomes the base directory", %{
      session: session,
      tmp: tmp
    } do
      data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
      hashes = Enum.map(data, &:crypto.hash(:sha, &1))

      info = %{
        "length" => 2 * 16_384,
        "name" => "evil.bin",
        "piece length" => 16_384,
        "pieces" => Enum.join(hashes)
      }

      metadata = Bento.encode!(info)
      hex = metadata |> then(&:crypto.hash(:sha, &1)) |> Base.encode16()
      # Decodes to ../evil: without --dir the hex id must win.
      uri = "magnet:?xt=urn:btih:#{hex}&dn=..%2Fevil"
      port = seed_magnet(:crypto.hash(:sha, metadata), metadata, data)

      File.cd!(tmp, fn ->
        assert {:ok, ^hex} =
                 Session.add_magnet(
                   uri,
                   [peers: [%Peer{ip_tuple: {127, 0, 0, 1}, port: port}]],
                   session
                 )

        raw = Base.decode16!(hex)
        assert %{base_dir: ^hex, path: path} = :sys.get_state(session).torrents[raw]
        refute path =~ "evil"
        assert %{status: :complete} = await_status(session, hex, :complete, 20_000)
        assert File.dir?(hex)
      end)
    end

    test "an unwritable destination exhausts without killing the session", %{
      session: session,
      tmp: tmp
    } do
      data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
      hashes = Enum.map(data, &:crypto.hash(:sha, &1))

      info = %{
        "length" => 2 * 16_384,
        "name" => "nowrite.bin",
        "piece length" => 16_384,
        "pieces" => Enum.join(hashes)
      }

      metadata = Bento.encode!(info)
      hex = metadata |> then(&:crypto.hash(:sha, &1)) |> Base.encode16()
      uri = "magnet:?xt=urn:btih:#{hex}"
      port = seed_magnet(:crypto.hash(:sha, metadata), metadata, data)
      # A file where the directory must go: mkdir and write both fail.
      blocker = Path.join(tmp, "blocker")
      File.write!(blocker, "x")
      base = Path.join(blocker, "mag")

      assert {:ok, ^hex} =
               Session.add_magnet(
                 uri,
                 [base_dir: base, peers: [%Peer{ip_tuple: {127, 0, 0, 1}, port: port}]],
                 session
               )

      assert %{status: :exhausted} = await_status(session, hex, :exhausted, 20_000)
      assert Process.alive?(session)
    end

    test "all discovered peers are tried before exhausting", %{session: session, tmp: tmp} do
      data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
      hashes = Enum.map(data, &:crypto.hash(:sha, &1))

      info = %{
        "length" => 2 * 16_384,
        "name" => "queue.bin",
        "piece length" => 16_384,
        "pieces" => Enum.join(hashes)
      }

      metadata = Bento.encode!(info)
      info_hash = :crypto.hash(:sha, metadata)
      hex = Base.encode16(info_hash)
      uri = "magnet:?xt=urn:btih:#{hex}"
      ports = for _ <- 1..3, do: seed_magnet_reject(info_hash)
      good = seed_magnet(info_hash, metadata, data)
      peers = Enum.map(ports ++ [good], &%Peer{ip_tuple: {127, 0, 0, 1}, port: &1})
      base = Path.join(tmp, "queue")

      assert {:ok, ^hex} = Session.add_magnet(uri, [base_dir: base, peers: peers], session)
      assert %{status: :complete} = await_status(session, hex, :complete, 30_000)
    end

    test "killing the session during a blocked fetch stops the worker", %{tmp: tmp, sup: sup} do
      # Long recv budget: the only timely death is the owner monitor.
      session = start_session(sup, recv_timeout: 30_000)
      data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
      hashes = Enum.map(data, &:crypto.hash(:sha, &1))

      info = %{
        "length" => 2 * 16_384,
        "name" => "kill.bin",
        "piece length" => 16_384,
        "pieces" => Enum.join(hashes)
      }

      metadata = Bento.encode!(info)
      info_hash = :crypto.hash(:sha, metadata)
      hex = Base.encode16(info_hash)
      {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
      {:ok, port} = :inet.port(listen)

      spawn(fn ->
        {:ok, sock} = :gen_tcp.accept(listen, 10_000)
        {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
        {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
        # Matching handshake, then silence: the fetch blocks in recv.
        :ok =
          :gen_tcp.send(
            sock,
            Handshake.init(info_hash, "FFFFFFFFFFFFFFFFFFFF") |> Handshake.serialize()
          )

        Process.sleep(30_000)
      end)

      base = Path.join(tmp, "kill")

      assert {:ok, ^hex} =
               Session.add_magnet(
                 "magnet:?xt=urn:btih:#{hex}",
                 [base_dir: base, peers: [%Peer{ip_tuple: {127, 0, 0, 1}, port: port}]],
                 session
               )

      raw = Base.decode16!(hex)
      pid = poll_fetch_worker(session, raw)
      mon = Process.monitor(pid)
      # Must beat the worker's own 2s recv timeout: a DOWN inside
      # this window can only come from the owner monitor, not from
      # the worker expiring on its own.
      Process.exit(session, :kill)
      assert_receive {:DOWN, ^mon, :process, ^pid, _}, 1_000
    end

    defp poll_fetch_worker(session, raw, tries \\ 50) do
      case :sys.get_state(session).torrents[raw] do
        %{fetch: fetch} when map_size(fetch) > 0 ->
          [{_mon, pid}] = Map.to_list(fetch)
          pid

        _ when tries > 0 ->
          Process.sleep(100)
          poll_fetch_worker(session, raw, tries - 1)
      end
    end

    test "adding the same magnet twice is rejected", %{session: session, tmp: tmp} do
      data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
      hashes = Enum.map(data, &:crypto.hash(:sha, &1))

      info = %{
        "length" => 2 * 16_384,
        "name" => "dup.bin",
        "piece length" => 16_384,
        "pieces" => Enum.join(hashes)
      }

      metadata = Bento.encode!(info)
      hex = metadata |> then(&:crypto.hash(:sha, &1)) |> Base.encode16()
      uri = "magnet:?xt=urn:btih:#{hex}"

      port = seed_magnet(:crypto.hash(:sha, metadata), metadata, data)

      base = Path.join(tmp, "dup")
      opts = [base_dir: base, peers: [%Peer{ip_tuple: {127, 0, 0, 1}, port: port}]]
      assert {:ok, ^hex} = Session.add_magnet(uri, opts, session)
      assert {:error, :already_added} = Session.add_magnet(uri, opts, session)
    end
  end
end
