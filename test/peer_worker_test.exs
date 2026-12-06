defmodule ScriptSock do
  @moduledoc false
  # Pops one canned response per call, so the worker drives a fully
  # deterministic script without touching TCP.
  @behaviour TorrentClient.SocketBehaviour

  def start(script, listener \\ nil), do: Agent.start_link(fn -> {script, listener} end)
  @impl true
  def send(sock, bytes) do
    case Agent.get(sock, &elem(&1, 1)) do
      nil -> :ok
      listener -> Kernel.send(listener, {:sock_sent, bytes})
    end

    next(sock)
  end

  @impl true
  def recv(sock, _count, _timeout), do: next(sock)
  @impl true
  def close(sock) do
    # Report closes to the listener like sends, so tests can assert
    # the worker releases each connection it opens.
    case Agent.get(sock, &elem(&1, 1)) do
      nil -> :ok
      listener -> Kernel.send(listener, {:sock_closed, sock})
    end

    :ok
  end

  defp next(sock) do
    # Function-valued script items run in the caller when reached: a
    # gate that blocks until the test releases it, so the worker cannot
    # race past the synchronization point.
    Agent.get_and_update(sock, fn {[head | tail], listener} -> {head, {tail, listener}} end)
    |> case do
      response when is_function(response, 0) -> response.()
      response -> response
    end
  end
end

defmodule ServingSock do
  @moduledoc false
  # Scripted greeting, then serves any requested block from `data`
  # instantly. Every sent frame goes to the listener, so tests assert
  # on batch sizes without aligning a send/receive script (sends and
  # receives interleave per round, which a fixed script cannot track
  # once the depth adapts).
  @behaviour TorrentClient.SocketBehaviour

  def start(peer_hs, data, listener) do
    script = [
      {:ok, peer_hs},
      {:ok, <<0, 0, 0, 2>>},
      {:ok, <<5, 0b10000000>>},
      {:ok, <<0, 0, 0, 1>>},
      {:ok, <<1>>}
    ]

    Agent.start_link(fn -> {script, data, listener, [], :len} end)
  end

  @impl true
  def send(sock, bytes) do
    {_, _, listener, _, _} = Agent.get(sock, & &1)
    Kernel.send(listener, {:sock_sent, bytes})

    case PeerMessage.decode(bytes) do
      {:ok, %PeerMessage.Request{index: 0, begin: begin, length: length}, <<>>} ->
        Agent.update(sock, fn {script, data, l, pending, stage} ->
          {script, data, l, pending ++ [{begin, length}], stage}
        end)

      _ ->
        :ok
    end

    :ok
  end

  @impl true
  def recv(sock, _count, _timeout) do
    Agent.get_and_update(sock, &next(&1))
  end

  defp next({[head | tail], data, listener, pending, stage}) do
    {head, {tail, data, listener, pending, stage}}
  end

  defp next({[], data, listener, [{begin, length} | rest], :len}) do
    {:ok, frame} =
      PeerMessage.encode(%PeerMessage.Piece{
        index: 0,
        begin: begin,
        block: binary_part(data, begin, length)
      })

    <<len::32-big, payload::binary>> = frame
    {{:ok, <<len::32-big>>}, {[], data, listener, rest, {:pay, payload}}}
  end

  defp next({[], data, listener, pending, {:pay, payload}}) do
    {{:ok, payload}, {[], data, listener, pending, :len}}
  end

  # Nothing requested and nothing scripted: loud failure, never a hang.
  defp next({[], data, listener, [], :len}) do
    {{:error, :closed}, {[], data, listener, [], :len}}
  end

  @impl true
  def close(_sock), do: :ok
end

defmodule PeerWorkerTest do
  @moduledoc """
  The supervised peer worker against loopback fake peers (real TCP, no
  internet) plus Mox doubles for the connect/send edges: handshake,
  bitfield, interest, choked-until-unchoked requests, hash verify, and
  disk write, all fail-closed.
  """
  use ExUnit.Case, async: true

  import Mox

  setup :set_mox_private
  setup :verify_on_exit!

  alias TorrentClient.{Disk, PeerWorker}

  alias PeerMessage.{
    AllowedFast,
    Bitfield,
    Cancel,
    Choke,
    Have,
    HaveAll,
    HaveNone,
    Interested,
    KeepAlive,
    NotInterested,
    Piece,
    Reject,
    Request,
    Suggest,
    Unchoke
  }

  @peer_id String.duplicate("T", 20)
  @fake_id String.duplicate("F", 20)
  @piece_length 32_768

  setup do
    base = Path.join(System.tmp_dir!(), "kog8-worker-#{:erlang.unique_integer([:positive])}")
    File.mkdir_p!(base)
    on_exit(fn -> File.rm_rf!(base) end)

    info = %{:"piece length" => @piece_length, name: "f.bin", length: @piece_length}
    :ok = Disk.init_layout(base, info)
    data = :crypto.strong_rand_bytes(@piece_length)

    %{base: base, info: info, data: data, hash: :crypto.hash(:sha, data)}
  end

  defp worker_opts(ctx, info_hash, port, extra \\ []) do
    Keyword.merge(
      [
        peer: %Peer{ip_tuple: {127, 0, 0, 1}, port: port},
        info_hash: info_hash,
        peer_id: @peer_id,
        info: ctx.info,
        piece_index: 0,
        piece_hash: ctx.hash,
        base_dir: ctx.base,
        recv_timeout: 2_000
      ],
      extra
    )
  end

  defp listen! do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    {listen, port}
  end

  defp recv_frame(sock) do
    {:ok, <<length::32-big>>} = :gen_tcp.recv(sock, 4, 5_000)
    {:ok, payload} = :gen_tcp.recv(sock, length, 5_000)
    PeerMessage.decode(<<length::32-big, payload::binary>>)
  end

  # The worker's BEP-10 handshake follows Unchoke to every supporting
  # peer; scripts asserting exact wire order consume it here. Decoded
  # strictly: the codec's lenient fallback must not bless our own bytes.
  defp expect_ext_hs(sock) do
    {:ok, %PeerMessage.Extended{ext_id: 0, payload: ours}, <<>>} = recv_frame(sock)
    # Equality, not match: %{} as a pattern accepts any map. ffa.8
    # updates this the day we announce a real extension.
    assert {:ok, %{"m" => %{}}} == Bento.decode(ours)
    :ok
  end

  defp send_message(sock, message) do
    {:ok, bytes} = PeerMessage.encode(message)
    :ok = :gen_tcp.send(sock, bytes)
  end

  defp accept_handshake(listen, info_hash) do
    {:ok, sock} = :gen_tcp.accept(listen, 5_000)
    {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
    {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
    sock
  end

  # BEP-10 greeting: the seed advertises ext_map, then consumes the
  # worker's ext handshake (shape asserted; our announced map is
  # ffa.8's business once extensions exist).
  defp greet(sock, info_hash, ext_map \\ %{}) do
    :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
    send_message(sock, %Bitfield{bits: <<0b10000000>>})
    {:ok, payload} = TorrentClient.Extension.encode_handshake(ext_map)
    send_message(sock, %PeerMessage.Extended{ext_id: 0, payload: payload})
    {:ok, %Interested{}, <<>>} = recv_frame(sock)
    {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
    :ok = expect_ext_hs(sock)
    # Single-piece fixtures here: the allowed-fast set is one frame.
    :ok = expect_allowed_fast(sock, info_hash, 1)
    sock
  end

  # The worker offers the canonical BEP-6 set right after its ext
  # handshake; the seed pins the exact frames, not just the count.
  defp expect_allowed_fast(sock, info_hash, piece_count) do
    expected = TorrentClient.FastSet.generate({127, 0, 0, 1}, info_hash, piece_count)

    Enum.each(expected, fn index ->
      {:ok, %AllowedFast{index: ^index}, <<>>} = recv_frame(sock)
    end)

    :ok
  end

  # Same wire greeting without any bitfield: BEP-6 HaveAll/None
  # replace it, so the seed must not send one.
  defp greet_no_bits(sock, info_hash) do
    :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
    {:ok, payload} = TorrentClient.Extension.encode_handshake(%{})
    send_message(sock, %PeerMessage.Extended{ext_id: 0, payload: payload})
    {:ok, %Interested{}, <<>>} = recv_frame(sock)
    {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
    :ok = expect_ext_hs(sock)
    :ok = expect_allowed_fast(sock, info_hash, 1)
    sock
  end

  defp serve_piece(sock, data) do
    {:ok, %Request{index: 0, begin: begin, length: length}, <<>>} = recv_frame(sock)
    true = length <= 16_384
    send_message(sock, %Piece{index: 0, begin: begin, block: binary_part(data, begin, length)})
  end

  test "connect failure stops without retrying internally", ctx do
    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:error, "refused"} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, :crypto.strong_rand_bytes(20), 1, network: TorrentClient.NetworkMock)
      )

    assert_receive {:EXIT, ^pid, {:connect_failed, "refused"}}, 1_000
  end

  test "send on a dead socket stops instead of crashing", ctx do
    stub(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, :bogus} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, :crypto.strong_rand_bytes(20), 1, network: TorrentClient.NetworkMock)
      )

    assert_receive {:EXIT, ^pid, {:send_failed, _}}, 1_000
  end

  test "prefer_mse fallback closes a pid socket before redialing", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()
    parent = self()

    # First dial speaks no MSE: 96 zero bytes fail the DH exchange.
    {:ok, sock1} = ScriptSock.start([:ok, {:ok, <<0::size(768)>>}], parent)

    {:ok, b0} =
      PeerMessage.encode(%Piece{index: 0, begin: 0, block: binary_part(ctx.data, 0, 16_384)})

    {:ok, b1} =
      PeerMessage.encode(%Piece{
        index: 0,
        begin: 16_384,
        block: binary_part(ctx.data, 16_384, 16_384)
      })

    <<len0::32-big, payload0::binary>> = b0
    <<len1::32-big, payload1::binary>> = b1

    {:ok, sock2} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          :ok,
          {:ok, <<len0::32-big>>},
          {:ok, payload0},
          {:ok, <<len1::32-big>>},
          {:ok, payload1}
        ],
        parent
      )

    {:ok, order} = Agent.start_link(fn -> [sock1, sock2] end)

    expect(TorrentClient.NetworkMock, :connect, 2, fn _peer ->
      Agent.get_and_update(order, fn [h | t] -> {{:ok, h}, t} end)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          encryption: :prefer_mse
        )
      )

    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 8_000
    # The failed first connection is released, not leaked behind the retry.
    assert_receive {:sock_closed, ^sock1}, 1_000
    assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "rejects an invalid piece assignment at start", ctx do
    Process.flag(:trap_exit, true)

    assert {:error, :invalid_piece} =
             PeerWorker.start_link(
               worker_opts(ctx, :crypto.strong_rand_bytes(20), 1, piece_index: 7)
             )
  end

  test "downloads, verifies and writes one piece, then idles on the connection", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %KeepAlive{})
      send_message(sock, %Choke{})
      send_message(sock, %Interested{})
      send_message(sock, %NotInterested{})
      send_message(sock, %Have{index: 0})
      send_message(sock, %Request{index: 0, begin: 0, length: 16_384})
      send_message(sock, %Cancel{index: 0, begin: 0, length: 16_384})
      send_message(sock, %Unchoke{})
      serve_piece(sock, ctx.data)
      serve_piece(sock, ctx.data)
      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      send(parent, :seed_done)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :seed_done, 5_000
    assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "exchanges ext handshakes with a supporting peer", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash, %{"ut_pex" => 1})
      send_message(sock, %Unchoke{})
      serve_piece(sock, ctx.data)
      serve_piece(sock, ctx.data)
      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      send(parent, :seed_done)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert %{"ut_pex" => 1} = eventually(fn -> :sys.get_state(pid).ext_map end, %{"ut_pex" => 1})
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :seed_done, 5_000
    assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "a legacy peer without the bit gets no ext handshake", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
      {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
      # Zeroed reserved bytes: a legacy client with no extensions.
      legacy_hs =
        <<19>> <> "BitTorrent protocol" <> <<0, 0, 0, 0, 0, 0, 0, 0>> <> info_hash <> @fake_id

      :ok = :gen_tcp.send(sock, legacy_hs)
      # No ext frame follows Unchoke: the next frame the seed reads is
      # already a Request, which an unexpected Extended would break.
      {:ok, %Interested{}, <<>>} = recv_frame(sock)
      {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
      send_message(sock, %Bitfield{bits: <<0b10000000>>})
      send_message(sock, %Unchoke{})
      serve_piece(sock, ctx.data)
      serve_piece(sock, ctx.data)
      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      send(parent, :seed_done)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    # Nothing can ever fill the map: the legacy seed sends no ext frames.
    assert %{ext_map: %{}} = :sys.get_state(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :seed_done, 5_000
    assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "unknown extension ids are ignored and zero disables, the download survives", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash, %{"ut_pex" => 2})
      send_message(sock, %Unchoke{})
      send_message(sock, %PeerMessage.Extended{ext_id: 7, payload: "junk"})
      # A repeat handshake merges additively: ut_pex advertised as 2
      # then disabled with 0 vanishes, ut_metadata sticks.
      {:ok, payload} =
        TorrentClient.Extension.encode_handshake(%{"ut_pex" => 0, "ut_metadata" => 3})

      send_message(sock, %PeerMessage.Extended{ext_id: 0, payload: payload})
      serve_piece(sock, ctx.data)
      serve_piece(sock, ctx.data)
      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      send(parent, :seed_done)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert %{"ut_metadata" => 3} =
             eventually(fn -> :sys.get_state(pid).ext_map end, %{"ut_metadata" => 3})

    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :seed_done, 5_000
    assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "wrong peer info-hash stops and writes nothing", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, _} = :gen_tcp.recv(sock, 68, 5_000)

      :ok =
        :gen_tcp.send(
          sock,
          Handshake.init(:crypto.strong_rand_bytes(20), @fake_id) |> Handshake.serialize()
        )
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert_receive {:EXIT, ^pid, :info_hash_mismatch}, 5_000
    assert {:ok, :binary.copy(<<0>>, @piece_length)} == Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "garbage handshake bytes stop instead of crashing", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, _} = :gen_tcp.recv(sock, 68, 5_000)
      :ok = :gen_tcp.send(sock, <<60>> <> :binary.copy(<<0>>, 67))
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert_receive {:EXIT, ^pid, :bad_handshake}, 5_000
  end

  test "corrupt block fails verification and writes nothing", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      {:ok, %Request{index: 0, begin: 0, length: length}, <<>>} = recv_frame(sock)
      send_message(sock, %Piece{index: 0, begin: 0, block: :binary.copy(<<7>>, length)})
      serve_piece(sock, ctx.data)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert_receive {:EXIT, ^pid, :piece_mismatch}, 5_000
    assert {:ok, :binary.copy(<<0>>, @piece_length)} == Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "off-plan piece is a protocol error", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      {:ok, %Request{}, <<>>} = recv_frame(sock)
      send_message(sock, %Piece{index: 5, begin: 0, block: :binary.copy(<<7>>, 16_384)})
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert_receive {:EXIT, ^pid, :unexpected_piece}, 5_000
  end

  test "malformed peer message stops", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      {:ok, %Request{}, <<>>} = recv_frame(sock)
      :ok = :gen_tcp.send(sock, <<1::32-big, 99>>)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert_receive {:EXIT, ^pid, :unknown_message_id}, 5_000
  end

  test "out-of-range Have stops", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Have{index: 99})
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert_receive {:EXIT, ^pid, :piece_out_of_range}, 5_000
  end

  test "no request goes out while choked; silence ends in first-byte give-up", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)

      case :gen_tcp.recv(sock, 4, 1_000) do
        {:error, :closed} -> send(parent, :no_request)
        {:error, :timeout} -> send(parent, :no_request)
        {:ok, _} -> send(parent, :unexpected_request)
      end

      # Stay open: closing here would fail the worker with :peer_closed
      # before the first-byte deadline it is now supposed to reach.
      :gen_tcp.recv(sock, 0, 30_000)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port, recv_timeout: 300))

    assert_receive {:EXIT, ^pid, {:piece_timeout, 0, _}}, 10_000
    assert_receive :no_request, 5_000
    Process.flag(:trap_exit, false)
  end

  test "peer closing mid-download stops", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      :gen_tcp.close(sock)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    assert_receive {:EXIT, ^pid, :peer_closed}, 5_000
  end

  test "bitfield lacking the piece stops normally without requesting", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
      {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
      :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
      send_message(sock, %Bitfield{bits: <<0b00000000>>})
      {:ok, %Interested{}, <<>>} = recv_frame(sock)
      {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
      :ok = expect_ext_hs(sock)
      :ok = expect_allowed_fast(sock, info_hash, 1)
      send_message(sock, %Unchoke{})

      case :gen_tcp.recv(sock, 4, 1_000) do
        {:error, _} -> send(parent, :closed_clean)
        {:ok, _} -> send(parent, :unexpected_request)
      end
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(worker_opts(ctx, info_hash, port, report_to: parent))

    # A seen bitfield proving the miss is a routing fact, not a dropped
    # connection: the worker reports it and idles for the next piece.
    assert_receive {:piece_missing, ^pid, 0}, 5_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :closed_clean, 5_000
  end

  test "block request send failure stops with the reason", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, script} =
      ScriptSock.start([
        :ok,
        {:ok, peer_hs},
        :ok,
        :ok,
        :ok,
        :ok,
        {:ok, <<0, 0, 0, 2>>},
        {:ok, <<5, 0b10000000>>},
        {:ok, <<0, 0, 0, 1>>},
        {:ok, <<1>>},
        {:error, :closed}
      ])

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1, network: TorrentClient.NetworkMock, sock: ScriptSock)
      )

    assert_receive {:EXIT, ^pid, {:send_failed, :closed}}, 1_000
  end

  test "unexpected socket error stops with the reason", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, script} =
      ScriptSock.start([
        :ok,
        {:ok, peer_hs},
        :ok,
        :ok,
        :ok,
        :ok,
        {:ok, <<0, 0, 0, 2>>},
        {:ok, <<5, 0b10000000>>},
        {:error, :econnreset}
      ])

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1, network: TorrentClient.NetworkMock, sock: ScriptSock)
      )

    assert_receive {:EXIT, ^pid, :econnreset}, 1_000
  end

  defp five_block(ctx) do
    # One piece of five blocks (not five one-block pieces).
    info = %{:"piece length" => 81_920, name: "five.bin", length: 81_920}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(81_920)
    {info, data, :crypto.hash(:sha, data)}
  end

  defp recv_requests(_sock, 0, acc), do: Enum.reverse(acc)

  defp recv_requests(sock, n, acc) do
    {:ok, %Request{index: 0, begin: begin, length: length}, <<>>} = recv_frame(sock)
    true = length <= 16_384
    recv_requests(sock, n - 1, [{begin, length} | acc])
  end

  test "pipelines up to 5 block requests per peer", ctx do
    {info, data, hash} = five_block(ctx)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      requests = recv_requests(sock, 5, [])
      assert Enum.map(requests, &elem(&1, 0)) == [0, 16_384, 32_768, 49_152, 65_536]
      # Serve out of order: assembly must not depend on arrival order.
      for {begin, length} <- Enum.reverse(requests) do
        send_message(sock, %Piece{index: 0, begin: begin, block: binary_part(data, begin, length)})
      end

      {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      send(parent, :seed_done)
    end)

    Process.flag(:trap_exit, true)

    opts =
      worker_opts(ctx, info_hash, port,
        info: info,
        piece_hash: hash,
        max_inflight: 5
      )

    {:ok, pid} = PeerWorker.start_link(opts)

    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :seed_done, 5_000
    assert {:ok, data} == TorrentClient.Disk.read_piece(ctx.base, info, 0)
  end

  test "strict peer severs oversized requests and the download still completes", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      {:ok, %Request{length: length} = request, <<>>} = recv_frame(sock)

      if length > 16_384 do
        :gen_tcp.close(sock)
        send(parent, :severed)
      else
        %Request{begin: begin} = request

        send_message(sock, %Piece{
          index: 0,
          begin: begin,
          block: binary_part(ctx.data, begin, length)
        })

        send_message(sock, %Piece{
          index: 0,
          begin: 16_384,
          block: binary_part(ctx.data, 16_384, 16_384)
        })
      end
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

    refute_receive :severed, 500
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert {:ok, ctx.data} == TorrentClient.Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "dead peer hits the per-piece deadline and its blocks requeue", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      send(parent, :fake_waiting)
      # Silent from here: the worker's requests go unanswered.
      Process.sleep(5_000)
    end)

    Process.flag(:trap_exit, true)

    opts =
      worker_opts(ctx, info_hash, port,
        piece_timeout: 200,
        report_to: parent
      )

    {:ok, pid} = PeerWorker.start_link(opts)
    missing = [{0, 16_384}, {16_384, 16_384}]

    assert_receive {:EXIT, ^pid, {:piece_timeout, 0, ^missing}}, 5_000
    assert_receive {:piece_timeout, 0, ^missing}, 5_000

    assert {:ok, :binary.copy(<<0>>, @piece_length)} ==
             TorrentClient.Disk.read_piece(ctx.base, ctx.info, 0)
  end

  test "deadline give-up without a report target still stops with the missing set", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      Process.sleep(5_000)
    end)

    Process.flag(:trap_exit, true)
    {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port, piece_timeout: 200))
    missing = [{0, 16_384}, {16_384, 16_384}]

    assert_receive {:EXIT, ^pid, {:piece_timeout, 0, ^missing}}, 5_000
  end

  test "choke drops in-flight blocks and unchoke re-requests them", ctx do
    {info, data, hash} = five_block(ctx)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      first = recv_requests(sock, 5, [])
      send_message(sock, %Choke{})
      send_message(sock, %Unchoke{})
      second = recv_requests(sock, 5, [])
      assert second == first
      send(parent, {:resent, length(first) + length(second)})

      for {begin, length} <- second do
        send_message(sock, %Piece{index: 0, begin: begin, block: binary_part(data, begin, length)})
      end
    end)

    Process.flag(:trap_exit, true)

    opts =
      worker_opts(ctx, info_hash, port,
        info: info,
        piece_hash: hash,
        max_inflight: 5
      )

    {:ok, pid} = PeerWorker.start_link(opts)

    assert_receive {:resent, 10}, 5_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert {:ok, data} == TorrentClient.Disk.read_piece(ctx.base, info, 0)
  end

  test "disk failure stops with the reason", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    {listen, port} = listen!()

    expect(TorrentClient.DiskMock, :write_piece, fn _base, _info, _index, _data ->
      {:error, :enospc}
    end)

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      serve_piece(sock, ctx.data)
      serve_piece(sock, ctx.data)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(worker_opts(ctx, info_hash, port, disk: TorrentClient.DiskMock))

    assert_receive {:EXIT, ^pid, {:disk_error, :enospc}}, 5_000
  end

  describe "coordinator reporting" do
    test "reports availability, progress, and completion", ctx do
      info = %{:"piece length" => 16_384, name: "one.bin", length: 16_384}
      :ok = Disk.init_layout(ctx.base, info)
      data = :crypto.strong_rand_bytes(16_384)
      hash = :crypto.hash(:sha, data)
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
        send_message(sock, %Unchoke{})
        {:ok, %Request{index: 0, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
        send_message(sock, %Piece{index: 0, begin: 0, block: data})
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      end)

      Process.flag(:trap_exit, true)

      {:ok, pid} =
        PeerWorker.start_link(
          worker_opts(ctx, info_hash, port, info: info, piece_hash: hash, report_to: parent)
        )

      assert_receive {:availability, ^pid, set}, 5_000
      assert MapSet.member?(set, 0)
      assert_receive {:block_progress, 0}, 5_000
      assert_receive {:piece_complete, ^pid, 0}, 5_000
      assert Process.alive?(pid)
      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert {:ok, data} == Disk.read_piece(ctx.base, info, 0)
    end

    test "reports availability learned from Have messages", ctx do
      info = %{:"piece length" => 16_384, name: "have.bin", length: 16_384}
      :ok = Disk.init_layout(ctx.base, info)
      data = :crypto.strong_rand_bytes(16_384)
      hash = :crypto.hash(:sha, data)
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        {:ok, sock} = :gen_tcp.accept(listen, 5_000)
        {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
        {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
        :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
        send_message(sock, %Have{index: 0})
        {:ok, %Interested{}, <<>>} = recv_frame(sock)
        {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
        :ok = expect_ext_hs(sock)
        :ok = expect_allowed_fast(sock, info_hash, 1)
        send_message(sock, %Unchoke{})
        {:ok, %Request{index: 0, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
        send_message(sock, %Piece{index: 0, begin: 0, block: data})
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      end)

      Process.flag(:trap_exit, true)

      {:ok, pid} =
        PeerWorker.start_link(
          worker_opts(ctx, info_hash, port, info: info, piece_hash: hash, report_to: parent)
        )

      assert_receive {:availability, ^pid, set}, 5_000
      assert MapSet.member?(set, 0)
      assert Process.alive?(pid)
      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
    end

    test "cancel_piece sends Cancel for outstanding requests and stops", ctx do
      info = %{:"piece length" => 32_768, name: "two.bin", length: 32_768}
      :ok = Disk.init_layout(ctx.base, info)
      data = :crypto.strong_rand_bytes(32_768)
      hash = :crypto.hash(:sha, data)
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
        send_message(sock, %Unchoke{})
        # Both requests go out before any block comes back, so the
        # cancel below always finds an outstanding request.
        {:ok, %Request{index: 0, begin: 0}, <<>>} = recv_frame(sock)
        {:ok, %Request{index: 0, begin: 16_384}, <<>>} = recv_frame(sock)
        send_message(sock, %Piece{index: 0, begin: 0, block: binary_part(data, 0, 16_384)})
        send(parent, :sent_first)
        # Hold the final block; keepalives keep the worker iterating so
        # the cancel below is picked up while the request is outstanding.
        keepalive = spawn(fn -> keepalive_loop(sock) end)
        {:ok, %Cancel{index: 0}, <<>>} = recv_frame(sock)
        send(parent, :got_cancel)
        Process.exit(keepalive, :kill)
      end)

      Process.flag(:trap_exit, true)

      {:ok, pid} =
        PeerWorker.start_link(
          worker_opts(ctx, info_hash, port,
            info: info,
            piece_hash: hash,
            max_inflight: 2,
            report_to: parent
          )
        )

      assert_receive :sent_first, 5_000
      send(pid, {:cancel_piece, 0})
      assert_receive :got_cancel, 5_000
      assert_receive {:EXIT, ^pid, :normal}, 5_000
    end

    test "stale cancel index is ignored and the piece completes", ctx do
      # Gated on the keepalive receive: the cancel is guaranteed to land
      # report: the cancel arrives while the second block is outstanding.
      # A spurious Cancel send would consume a script item and crash the
      # run, so clean completion proves none was sent.
      info_hash = :crypto.strong_rand_bytes(20)
      peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()
      parent = self()

      {:ok, b0} =
        PeerMessage.encode(%Piece{index: 0, begin: 0, block: binary_part(ctx.data, 0, 16_384)})

      <<len0::32-big, payload0::binary>> = b0

      gate = fn ->
        send(parent, :at_gate)

        receive do
          :go -> {:ok, <<0, 0, 0, 0>>}
        end
      end

      {:ok, b1} =
        PeerMessage.encode(%Piece{
          index: 0,
          begin: 16_384,
          block: binary_part(ctx.data, 16_384, 16_384)
        })

      <<len1::32-big, payload1::binary>> = b1

      {:ok, script} =
        ScriptSock.start([
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          :ok,
          {:ok, <<len0::32-big>>},
          {:ok, payload0},
          gate,
          {:ok, <<len1::32-big>>},
          {:ok, payload1}
        ])

      expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

      Process.flag(:trap_exit, true)

      {:ok, pid} =
        PeerWorker.start_link(
          worker_opts(ctx, info_hash, 1,
            network: TorrentClient.NetworkMock,
            sock: ScriptSock,
            report_to: parent
          )
        )

      assert_receive {:block_progress, 0}, 1_000
      assert_receive :at_gate, 1_000
      send(pid, {:cancel_piece, 99})
      send(pid, :go)
      assert Process.alive?(pid)
      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 1_000
      assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
    end

    test "failed Cancel send stops with the reason", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()
      parent = self()

      {:ok, b0} =
        PeerMessage.encode(%Piece{index: 0, begin: 0, block: binary_part(ctx.data, 0, 16_384)})

      <<len0::32-big, payload0::binary>> = b0

      gate = fn ->
        send(parent, :at_gate)

        receive do
          :go -> {:ok, <<0, 0, 0, 0>>}
        end
      end

      {:ok, script} =
        ScriptSock.start([
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          :ok,
          {:ok, <<len0::32-big>>},
          {:ok, payload0},
          gate,
          {:error, :closed}
        ])

      expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

      Process.flag(:trap_exit, true)

      {:ok, pid} =
        PeerWorker.start_link(
          worker_opts(ctx, info_hash, 1,
            network: TorrentClient.NetworkMock,
            sock: ScriptSock,
            report_to: parent
          )
        )

      assert_receive {:block_progress, 0}, 1_000
      assert_receive :at_gate, 1_000
      send(pid, {:cancel_piece, 0})
      send(pid, :go)
      assert_receive {:EXIT, ^pid, {:send_failed, :closed}}, 1_000
    end
  end

  test "a timed-out block halves the pipeline and continues", ctx do
    {info, data, hash} = five_block(ctx)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    pieces =
      for begin <- [0, 16_384, 32_768, 49_152, 65_536] do
        {:ok, b} =
          PeerMessage.encode(%Piece{
            index: 0,
            begin: begin,
            block: binary_part(data, begin, 16_384)
          })

        b
      end

    [p0, p1, p2, p3, p4] = pieces
    <<l0::32-big, pay0::binary>> = p0
    <<l1::32-big, pay1::binary>> = p1
    <<l2::32-big, pay2::binary>> = p2
    <<l3::32-big, pay3::binary>> = p3
    <<l4::32-big, pay4::binary>> = p4

    # Sends and receives interleave per round: after the timeout the
    # worker re-requests two (halved depth), then one per delivery.
    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          :ok,
          :ok,
          :ok,
          :ok,
          {:error, :timeout},
          :ok,
          :ok,
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          :ok,
          {:ok, <<l1::32-big>>},
          {:ok, pay1},
          :ok,
          :ok,
          {:ok, <<l2::32-big>>},
          {:ok, pay2},
          {:ok, <<l3::32-big>>},
          {:ok, pay3},
          {:ok, <<l4::32-big>>},
          {:ok, pay4}
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: hash
        )
      )

    # Handshake, Interested, Unchoke, ext handshake, allowed-fast go out before any request.
    for _ <- 1..5, do: assert_receive({:sock_sent, _}, 1_000)
    # Full depth first: all five blocks requested up front.
    assert_requests([0, 16_384, 32_768, 49_152, 65_536])
    # After the timeout only two go out (5 halved to 2): the worker
    # continues instead of stopping.
    # Progress batches on the first block and every fourth: receipts 1
    # and 4 report, the rest stay quiet while the pipeline adapts.
    assert_requests([0, 16_384])
    assert_receive {:block_progress, 0}, 1_000
    assert_requests([32_768])
    # Two sustained receipts regrow the depth to 3, so two go out at
    # once again — additive increase paying off mid-piece.
    assert_requests([49_152, 65_536])
    assert_receive {:block_progress, 0}, 1_000
    assert_receive {:piece_complete, ^pid, 0}, 1_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 1_000
    assert {:ok, data} == Disk.read_piece(ctx.base, info, 0)
    Process.flag(:trap_exit, false)
  end

  test "three silent timeouts in a row give up instead of spinning", ctx do
    {info, data, hash} = five_block(ctx)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, b2} =
      PeerMessage.encode(%Piece{
        index: 0,
        begin: 32_768,
        block: binary_part(data, 32_768, 16_384)
      })

    <<l2::32-big, pay2::binary>> = b2

    {:ok, b0} =
      PeerMessage.encode(%Piece{index: 0, begin: 0, block: binary_part(data, 0, 16_384)})

    <<l0::32-big, pay0::binary>> = b0

    {:ok, b1} =
      PeerMessage.encode(%Piece{
        index: 0,
        begin: 16_384,
        block: binary_part(data, 16_384, 16_384)
      })

    <<l1::32-big, pay1::binary>> = b1

    # Two blocks prove the stream was healthy then stalled; three
    # silent timeouts after that must give up. The undelivered frames
    # stay in the script: without the cap the worker would consume
    # them spinning toward the piece deadline instead.
    {:ok, script} =
      ScriptSock.start([
        :ok,
        {:ok, peer_hs},
        :ok,
        :ok,
        :ok,
        :ok,
        {:ok, <<0, 0, 0, 2>>},
        {:ok, <<5, 0b10000000>>},
        {:ok, <<0, 0, 0, 1>>},
        {:ok, <<1>>},
        :ok,
        :ok,
        :ok,
        :ok,
        :ok,
        {:ok, <<l0::32-big>>},
        {:ok, pay0},
        {:ok, <<l1::32-big>>},
        {:ok, pay1},
        {:error, :timeout},
        :ok,
        :ok,
        {:error, :timeout},
        :ok,
        {:error, :timeout},
        {:ok, <<l2::32-big>>},
        {:ok, pay2}
      ])

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: hash
        )
      )

    # Two receipts, one batched report: only the first-block liveness
    # signal fires below the batch cadence.
    assert_receive {:block_progress, 0}, 1_000
    assert_receive {:piece_timeout, 0, _missing}, 5_000
    assert_receive {:EXIT, ^pid, {:piece_timeout, 0, _}}, 5_000
    assert Agent.get(script, fn {s, _} -> length(s) end) == 2
    Process.flag(:trap_exit, false)
  end

  defp assert_requests(begins) do
    Enum.each(begins, fn begin ->
      assert_receive {:sock_sent, bytes}, 1_000
      assert {:ok, %Request{index: 0, begin: ^begin}, <<>>} = PeerMessage.decode(bytes)
    end)
  end

  test "no first byte within the budget gives up early", ctx do
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    sleep_once = fn ->
      Process.sleep(600)
      {:error, :timeout}
    end

    {:ok, script} =
      ScriptSock.start([
        :ok,
        {:ok, peer_hs},
        :ok,
        :ok,
        :ok,
        :ok,
        {:ok, <<0, 0, 0, 2>>},
        {:ok, <<5, 0b10000000>>},
        {:ok, <<0, 0, 0, 1>>},
        {:ok, <<1>>},
        :ok,
        :ok,
        sleep_once
      ])

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          first_byte_timeout: 300
        )
      )

    assert_receive {:piece_timeout, 0, missing}, 5_000
    assert length(missing) == 2
    assert_receive {:EXIT, ^pid, {:piece_timeout, 0, _}}, 5_000
    Process.flag(:trap_exit, false)
  end

  test "pipeline depth grows with sustained throughput", ctx do
    # Batch sizes must widen 5, 6, 7 as receipts sustain, which fixed
    # depth 5 forbids. The double serves any requested block from the
    # piece data instantly and reports every sent frame, so no timing
    # is involved and no send/receive script can misalign — batch
    # sizes are the whole assertion.
    blocks = 18
    length = blocks * 16_384
    begins = for i <- 0..(blocks - 1), do: i * 16_384
    info = %{:"piece length" => length, name: "wide.bin", length: length}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(length)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, sock} = ServingSock.start(peer_hs, data, parent)
    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, sock} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ServingSock,
          report_to: parent,
          info: info,
          piece_hash: hash,
          max_inflight: 18
        )
      )

    # Our handshake, Interested, Unchoke, ext handshake precede requests.
    for _ <- 1..5, do: assert_receive({:sock_sent, _}, 1_000)
    assert_requests(Enum.take(begins, 5))
    # Batched progress follows the receipt prefixes: reports land on
    # receipts 1 and 4, then 8, then 12 and 16 — early arrivals just
    # queue, so the per-phase counts hold however fast the loopback is.
    for _ <- 1..2, do: assert_receive({:block_progress, 0}, 1_000)
    assert_requests(Enum.slice(begins, 5, 6))
    assert_receive {:block_progress, 0}, 1_000
    assert_requests(Enum.slice(begins, 11, 7))
    for _ <- 1..2, do: assert_receive({:block_progress, 0}, 1_000)
    assert_receive {:piece_complete, ^pid, 0}, 1_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 1_000
    assert {:ok, data} == Disk.read_piece(ctx.base, info, 0)
    Process.flag(:trap_exit, false)
  end

  test "serves a second piece on the same connection without a new handshake", ctx do
    # The ticket's acceptance criterion at unit scale: two pieces, one
    # handshake. The fake accepts exactly once (the listen socket closes
    # after that), serves both pieces, and the worker must complete both
    # without ever redialing.
    piece_length = 16_384
    info = %{:"piece length" => piece_length, name: "two.bin", length: 2 * piece_length}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = for _ <- 1..2, do: :crypto.strong_rand_bytes(piece_length)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      :gen_tcp.close(listen)
      {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
      {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
      send(parent, :accepted_once)
      sock = greet_bits(sock, info_hash, <<0b11000000>>, 2)
      send_message(sock, %Unchoke{})
      serve_indexed_piece(sock, 0, Enum.at(data, 0))
      send(parent, :first_served)
      serve_indexed_piece(sock, 1, Enum.at(data, 1))
      send(parent, :second_served)
      {:error, :closed} = :gen_tcp.recv(sock, 4, 10_000)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, port,
          info: info,
          piece_index: 0,
          piece_hash: Enum.at(hashes, 0),
          report_to: parent
        )
      )

    assert_receive :accepted_once, 5_000
    assert_receive {:piece_complete, ^pid, 0}, 5_000
    assert Process.alive?(pid)
    send(pid, {:assign_piece, 1, Enum.at(hashes, 1)})
    assert_receive {:assign_accepted, ^pid, 1}, 5_000
    assert_receive {:piece_complete, ^pid, 1}, 5_000
    assert Process.alive?(pid)
    assert_receive :second_served, 5_000
    refute_received :accepted_once
    assert {:ok, Enum.at(data, 1)} == Disk.read_piece(ctx.base, info, 1)
    GenServer.stop(pid, :normal)
    Process.flag(:trap_exit, false)
  end

  test "owner death closes the connection instead of orphaning it", ctx do
    # A coordinator that stops (finish, give-up, crash) must take its
    # workers with it: an idle worker would otherwise hold its socket
    # open forever with nobody left to assign it.
    info = %{:"piece length" => 16_384, name: "orphan.bin", length: 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(16_384)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      {:ok, %Request{index: 0, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
      send_message(sock, %Piece{index: 0, begin: 0, block: data})
      {:error, :closed} = :gen_tcp.recv(sock, 4, 10_000)
      send(parent, :orphan_closed)
    end)

    # The owner forwards reports so the test observes the same stream
    # a coordinator would; killing it later simulates owner death.
    test = self()
    owner = spawn(fn -> forward_loop(test) end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, port,
          info: info,
          piece_hash: hash,
          report_to: owner
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    Process.exit(owner, :kill)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :orphan_closed, 5_000
    Process.flag(:trap_exit, false)
  end

  test "an idle worker closes its connection past the idle timeout", ctx do
    info = %{:"piece length" => 16_384, name: "idle.bin", length: 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(16_384)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
      send_message(sock, %Unchoke{})
      {:ok, %Request{index: 0, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
      send_message(sock, %Piece{index: 0, begin: 0, block: data})
      {:error, :closed} = :gen_tcp.recv(sock, 4, 10_000)
      send(parent, :idle_closed)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, port,
          info: info,
          piece_hash: hash,
          idle_timeout: 200,
          report_to: parent
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :idle_closed, 5_000
    Process.flag(:trap_exit, false)
  end

  test "a silent reused piece trips the first-byte deadline after one request", ctx do
    # The receipt count restarts per assignment: piece 0 completes (one
    # receipt), piece 1 stays silent, and the worker gives up fast
    # instead of re-requesting through the full piece deadline. Request
    # count is the observable: every timeout re-requests, so a reset
    # count gives up after exactly one request while a stale count needs
    # three timeouts (and three requests) to conclude the peer is dead.
    info = %{:"piece length" => 16_384, name: "quiet.bin", length: 2 * 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    spawn(fn ->
      {:ok, sock} = :gen_tcp.accept(listen, 5_000)
      {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
      {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
      :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
      {:ok, %Interested{}, <<>>} = recv_frame(sock)
      {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
      :ok = expect_ext_hs(sock)
      :ok = expect_allowed_fast(sock, info_hash, 2)
      send_message(sock, %Bitfield{bits: <<0b11000000>>})
      send_message(sock, %Unchoke{})
      {:ok, %Request{index: 0, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
      send_message(sock, %Piece{index: 0, begin: 0, block: Enum.at(data, 0)})
      # Piece 1: count requests, never answer, until the close.
      count_requests(sock, parent, 0)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, port,
          info: info,
          piece_index: 0,
          piece_hash: Enum.at(hashes, 0),
          first_byte_timeout: 200,
          piece_timeout: 60_000,
          report_to: parent
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    send(pid, {:assign_piece, 1, Enum.at(hashes, 1)})
    assert_receive {:assign_accepted, ^pid, 1}, 5_000
    assert_receive {:piece_timeout, 1, _missing}, 15_000
    assert_receive {:EXIT, ^pid, {:piece_timeout, 1, _}}, 5_000
    # Exactly one request went out: a stale count would have re-requested
    # twice more before the third consecutive timeout gave up.
    assert_receive {:requests, 1}, 5_000
    refute_receive {:requests, 2}, 500
    Process.flag(:trap_exit, false)
  end

  test "a payload timeout after a consumed header fails the piece fast", ctx do
    # Header consumed, payload stalls: the stream is desynchronized, so
    # retrying the frame would misparse payload bytes as a header. The
    # worker must give up (publishing missing for requeue) instead of
    # re-requesting on the dead stream.
    info = %{:"piece length" => 16_384, name: "desync.bin", length: 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(16_384)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, frame} = PeerMessage.encode(%Piece{index: 0, begin: 0, block: data})
    <<len::32-big, _payload::binary>> = frame

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          {:ok, <<len::32-big>>},
          {:error, :timeout}
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: hash
        )
      )

    assert_receive {:piece_timeout, 0, [{0, 16_384}]}, 5_000
    assert_receive {:EXIT, ^pid, {:piece_timeout, 0, _}}, 5_000
    Process.flag(:trap_exit, false)
  end

  test "a stale key survives one out-of-order completion", ctx do
    # Pieces finish 1 then 0 — rarest-first rarely finishes sequentially —
    # so the stale key for 1 must survive piece 0 going idle. A late
    # duplicate for 1 arriving during piece 2 still drops instead of
    # killing the worker.
    info = %{:"piece length" => 16_384, name: "ooo.bin", length: 3 * 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = for _ <- 1..3, do: :crypto.strong_rand_bytes(16_384)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    frames =
      for {bytes, index} <- Enum.with_index(data) do
        {:ok, frame} = PeerMessage.encode(%Piece{index: index, begin: 0, block: bytes})
        <<len::32-big, payload::binary>> = frame
        {{:ok, <<len::32-big>>}, {:ok, payload}}
      end

    [{l1, pay1}, {l0, pay0}, {l2, pay2}] = [
      Enum.at(frames, 1),
      Enum.at(frames, 0),
      Enum.at(frames, 2)
    ]

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b11100000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          {:error, :timeout},
          :ok,
          l1,
          pay1,
          :ok,
          l0,
          pay0,
          :ok,
          l1,
          pay1,
          l2,
          pay2
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_index: 1,
          piece_hash: Enum.at(hashes, 1)
        )
      )

    assert_receive {:piece_complete, ^pid, 1}, 5_000
    send(pid, {:assign_piece, 0, Enum.at(hashes, 0)})
    assert_receive {:assign_accepted, ^pid, 0}, 5_000
    assert_receive {:piece_complete, ^pid, 0}, 5_000
    send(pid, {:assign_piece, 2, Enum.at(hashes, 2)})
    assert_receive {:assign_accepted, ^pid, 2}, 5_000
    assert_receive {:piece_complete, ^pid, 2}, 5_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    Process.flag(:trap_exit, false)
  end

  test "an idle frame larger than any legit message stops the worker", ctx do
    # A declared 64 MiB frame is a memory-exhaustion probe: drop the
    # connection instead of retaining the dribble.
    info = %{:"piece length" => 16_384, name: "huge.bin", length: 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(16_384)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, b0} = PeerMessage.encode(%Piece{index: 0, begin: 0, block: data})
    <<l0::32-big, pay0::binary>> = b0

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          {:ok, <<100_000_000::32-big, 0::64>>}
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: hash
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    assert_receive {:EXIT, ^pid, :oversize_frame}, 5_000
    Process.flag(:trap_exit, false)
  end

  test "a configured progress gap reports slow blocks promptly", ctx do
    # The coordinator derives the gap from its watchdog budget (half
    # the stall timeout), so sub-second budgets still see slow
    # trickles: blocks 300 ms apart with a 250 ms gap report each
    # receipt, where count-only batching would report just the first.
    info = %{:"piece length" => 32_768, name: "gap.bin", length: 32_768}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(2 * 16_384)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, f0} =
      PeerMessage.encode(%Piece{index: 0, begin: 0, block: binary_part(data, 0, 16_384)})

    <<fl0::32-big, fpay0::binary>> = f0

    {:ok, f1} =
      PeerMessage.encode(%Piece{
        index: 0,
        begin: 16_384,
        block: binary_part(data, 16_384, 16_384)
      })

    <<fl1::32-big, fpay1::binary>> = f1

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          :ok,
          fn ->
            Process.sleep(300)
            {:ok, <<fl0::32-big>>}
          end,
          {:ok, fpay0},
          fn ->
            Process.sleep(300)
            {:ok, <<fl1::32-big>>}
          end,
          {:ok, fpay1}
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: hash,
          progress_gap_ms: 250,
          recv_timeout: 10_000
        )
      )

    assert_receive {:block_progress, 0}, 5_000
    assert_receive {:block_progress, 0}, 5_000
    assert_receive {:piece_complete, ^pid, 0}, 5_000
    Process.flag(:trap_exit, false)
  end

  test "a complete oversize bitfield stops the worker", ctx do
    # The length guard runs before the completeness branch: a complete
    # 30 000-byte bitfield for a one-piece torrent must drop the
    # connection, not reach the decoder and be retained.
    info = %{:"piece length" => 16_384, name: "bigbf.bin", length: 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(16_384)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, b0} = PeerMessage.encode(%Piece{index: 0, begin: 0, block: data})
    <<l0::32-big, pay0::binary>> = b0

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          {:ok, <<30_000::32-big, 5>> <> :binary.copy(<<0>>, 29_999)}
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: hash
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    assert_receive {:EXIT, ^pid, :oversize_frame}, 5_000
    Process.flag(:trap_exit, false)
  end

  defp count_requests(sock, parent, n) do
    case recv_frame(sock) do
      {:ok, %Request{}, <<>>} ->
        send(parent, {:requests, n + 1})
        count_requests(sock, parent, n + 1)

      {:error, _} ->
        :ok
    end
  end

  test "a frame fragmented across idle and assign stays framed", ctx do
    # The idle poll may read half a frame; assignment must not discard
    # it. Here a 9-byte Have arrives as 6 bytes mid-idle and the rest
    # with the next piece: the worker must reassemble the Have (proving
    # availability) and complete the piece instead of misparsing the
    # suffix as a length prefix.
    info = %{:"piece length" => 16_384, name: "frag.bin", length: 2 * 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    {listen, port} = listen!()

    {:ok, have} = PeerMessage.encode(%Have{index: 1})
    <<part::binary-size(6), rest::binary>> = have

    spawn(fn ->
      sock = listen |> accept_handshake(info_hash) |> greet_bits(info_hash, <<0b11000000>>, 2)
      send_message(sock, %Unchoke{})
      {:ok, %Request{index: 0, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
      send_message(sock, %Piece{index: 0, begin: 0, block: Enum.at(data, 0)})
      # The worker idles after piece 0; the poll below runs on its 1s
      # cadence, so a short sleep guarantees the fragment lands first.
      Process.sleep(500)
      :ok = :gen_tcp.send(sock, part)
      {:ok, %Request{index: 1, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
      :ok = :gen_tcp.send(sock, rest)
      send_message(sock, %Piece{index: 1, begin: 0, block: Enum.at(data, 1)})
      {:error, :closed} = :gen_tcp.recv(sock, 4, 10_000)
      send(parent, :frag_done)
    end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, port,
          info: info,
          piece_index: 0,
          piece_hash: Enum.at(hashes, 0),
          report_to: parent
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    # Consume the initial bitfield report: the availability asserted
    # after reassignment must come from the reassembled Have, or the
    # test would pass with idle_buf broken.
    assert_receive {:availability, ^pid, initial}, 5_000
    assert MapSet.equal?(initial, MapSet.new([0, 1]))
    # The poll must have buffered the fragment before reassigning —
    # otherwise the active read would consume it straight from the
    # socket and the test would prove nothing about idle_buf.
    wait_idle_buffered(pid, part)
    send(pid, {:assign_piece, 1, Enum.at(hashes, 1)})
    assert_receive {:assign_accepted, ^pid, 1}, 5_000
    assert_receive {:availability, ^pid, set}, 5_000
    assert MapSet.member?(set, 1)
    assert_receive {:piece_complete, ^pid, 1}, 5_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert_receive :frag_done, 5_000
    Process.flag(:trap_exit, false)
  end

  defp wait_idle_buffered(pid, part, tries \\ 50)

  # Polls :sys.get_state until fun returns expected (5s budget). The
  # worker reads inbound ext frames off its serve loop, so the map
  # fills asynchronously after the seed script finishes sending.
  defp eventually(fun, expected, tries \\ 50)

  defp eventually(_fun, expected, 0), do: flunk("never became #{inspect(expected)}")

  defp eventually(fun, expected, tries) do
    if fun.() == expected do
      expected
    else
      Process.sleep(100)
      eventually(fun, expected, tries - 1)
    end
  end

  defp wait_idle_buffered(_pid, _part, 0), do: flunk("idle poll never buffered the fragment")

  defp wait_idle_buffered(pid, part, tries) do
    if :sys.get_state(pid).idle_buf == part do
      :ok
    else
      Process.sleep(100)
      wait_idle_buffered(pid, part, tries - 1)
    end
  end

  test "a duplicate answer arriving on the next piece is dropped, not fatal", ctx do
    # Timeout clears in-flight and re-requests; both answers may arrive.
    # If the duplicate lands after the piece completed and the next piece
    # started, it must be recognized as a late retry response and dropped
    # — killing the worker would also fail the innocent next piece.
    info = %{:"piece length" => 16_384, name: "dup.bin", length: 2 * 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, b0} =
      PeerMessage.encode(%Piece{index: 0, begin: 0, block: Enum.at(data, 0)})

    <<l0::32-big, pay0::binary>> = b0

    {:ok, b1} =
      PeerMessage.encode(%Piece{index: 1, begin: 0, block: Enum.at(data, 1)})

    <<l1::32-big, pay1::binary>> = b1

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b11000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          {:error, :timeout},
          :ok,
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          # The duplicate arrives while the next piece is served: it
          # must be consumed after the new request goes out, in wire
          # order.
          :ok,
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          {:ok, <<l1::32-big>>},
          {:ok, pay1}
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)

    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: Enum.at(hashes, 0)
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    assert Process.alive?(pid)
    send(pid, {:assign_piece, 1, Enum.at(hashes, 1)})
    assert_receive {:assign_accepted, ^pid, 1}, 5_000
    assert_receive {:piece_complete, ^pid, 1}, 5_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert {:ok, Enum.at(data, 1)} == Disk.read_piece(ctx.base, info, 1)
    Process.flag(:trap_exit, false)
  end

  test "two late duplicates in a row are both dropped", ctx do
    # The same block times out twice, so three requests go out and three
    # answers come back: the first completes the piece, the other two
    # must both drop on the next piece instead of killing the worker on
    # the second one.
    info = %{:"piece length" => 16_384, name: "thrice.bin", length: 2 * 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = for _ <- 1..2, do: :crypto.strong_rand_bytes(16_384)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, b0} =
      PeerMessage.encode(%Piece{index: 0, begin: 0, block: Enum.at(data, 0)})

    <<l0::32-big, pay0::binary>> = b0

    {:ok, b1} =
      PeerMessage.encode(%Piece{index: 1, begin: 0, block: Enum.at(data, 1)})

    <<l1::32-big, pay1::binary>> = b1

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b11000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          {:error, :timeout},
          :ok,
          {:error, :timeout},
          :ok,
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          :ok,
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          {:ok, <<l0::32-big>>},
          {:ok, pay0},
          {:ok, <<l1::32-big>>},
          {:ok, pay1}
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: Enum.at(hashes, 0)
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    assert Process.alive?(pid)
    send(pid, {:assign_piece, 1, Enum.at(hashes, 1)})
    assert_receive {:assign_accepted, ^pid, 1}, 5_000
    assert_receive {:piece_complete, ^pid, 1}, 5_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    assert {:ok, Enum.at(data, 1)} == Disk.read_piece(ctx.base, info, 1)
    Process.flag(:trap_exit, false)
  end

  test "a duplicate from two pieces back is dropped, not fatal", ctx do
    # An out-of-order peer answers piece 0 only after piece 1 already
    # completed: the stale key must survive one idle period so the
    # duplicate drops during piece 2 instead of killing the worker.
    info = %{:"piece length" => 16_384, name: "skip.bin", length: 3 * 16_384}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = for _ <- 1..3, do: :crypto.strong_rand_bytes(16_384)
    hashes = Enum.map(data, &:crypto.hash(:sha, &1))
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    frames =
      for {bytes, index} <- Enum.with_index(data) do
        {:ok, frame} = PeerMessage.encode(%Piece{index: index, begin: 0, block: bytes})
        <<len::32-big, payload::binary>> = frame
        {{:ok, <<len::32-big>>}, {:ok, payload}}
      end

    [{l0, pay0}, {l1, pay1}, {l2, pay2}] = frames

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b11100000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          {:error, :timeout},
          :ok,
          l0,
          pay0,
          :ok,
          l1,
          pay1,
          :ok,
          l0,
          pay0,
          l2,
          pay2
        ],
        parent
      )

    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: Enum.at(hashes, 0)
        )
      )

    assert_receive {:piece_complete, ^pid, 0}, 5_000
    send(pid, {:assign_piece, 1, Enum.at(hashes, 1)})
    assert_receive {:assign_accepted, ^pid, 1}, 5_000
    assert_receive {:piece_complete, ^pid, 1}, 5_000
    send(pid, {:assign_piece, 2, Enum.at(hashes, 2)})
    assert_receive {:assign_accepted, ^pid, 2}, 5_000
    assert_receive {:piece_complete, ^pid, 2}, 5_000
    assert Process.alive?(pid)
    GenServer.stop(pid, :normal)
    assert_receive {:EXIT, ^pid, :normal}, 5_000
    Process.flag(:trap_exit, false)
  end

  test "slow blocks still report progress at least once a second", ctx do
    # Batching must not blind the watchdog: blocks trickling in slower
    # than the batch cadence report on a time bound instead.
    info = %{:"piece length" => 32_768, name: "trickle.bin", length: 32_768}
    :ok = TorrentClient.Disk.init_layout(ctx.base, info)
    data = :crypto.strong_rand_bytes(2 * 16_384)
    hash = :crypto.hash(:sha, data)
    info_hash = :crypto.strong_rand_bytes(20)
    parent = self()
    peer_hs = Handshake.init(info_hash, @fake_id) |> Handshake.serialize()

    {:ok, f0} =
      PeerMessage.encode(%Piece{index: 0, begin: 0, block: binary_part(data, 0, 16_384)})

    <<fl0::32-big, fpay0::binary>> = f0

    {:ok, f1} =
      PeerMessage.encode(%Piece{
        index: 0,
        begin: 16_384,
        block: binary_part(data, 16_384, 16_384)
      })

    <<fl1::32-big, fpay1::binary>> = f1

    {:ok, script} =
      ScriptSock.start(
        [
          :ok,
          {:ok, peer_hs},
          :ok,
          :ok,
          :ok,
          :ok,
          {:ok, <<0, 0, 0, 2>>},
          {:ok, <<5, 0b10000000>>},
          {:ok, <<0, 0, 0, 1>>},
          {:ok, <<1>>},
          :ok,
          :ok,
          fn ->
            Process.sleep(300)
            {:ok, <<fl0::32-big>>}
          end,
          {:ok, fpay0},
          fn ->
            Process.sleep(1_300)
            {:ok, <<fl1::32-big>>}
          end,
          {:ok, fpay1}
        ],
        parent
      )

    # Hand-rolled frames above carry the exact lengths, so any
    # leftover script item at the end means the worker asked for
    # something unexpected.
    expect(TorrentClient.NetworkMock, :connect, fn _peer -> {:ok, script} end)
    Process.flag(:trap_exit, true)

    {:ok, pid} =
      PeerWorker.start_link(
        worker_opts(ctx, info_hash, 1,
          network: TorrentClient.NetworkMock,
          sock: ScriptSock,
          report_to: parent,
          info: info,
          piece_hash: hash,
          recv_timeout: 10_000
        )
      )

    assert_receive {:block_progress, 0}, 5_000
    assert_receive {:block_progress, 0}, 5_000
    assert_receive {:piece_complete, ^pid, 0}, 5_000
    assert {:ok, data} == Disk.read_piece(ctx.base, info, 0)
    Process.flag(:trap_exit, false)
  end

  defp forward_loop(test) do
    receive do
      msg ->
        send(test, msg)
        forward_loop(test)
    end
  end

  defp greet_bits(sock, info_hash, bits, pieces) do
    :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
    send_message(sock, %Bitfield{bits: bits})
    {:ok, %Interested{}, <<>>} = recv_frame(sock)
    {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
    :ok = expect_ext_hs(sock)
    :ok = expect_allowed_fast(sock, info_hash, pieces)
    sock
  end

  defp serve_indexed_piece(sock, index, data) do
    {:ok, %Request{index: ^index, begin: 0, length: 16_384}, <<>>} = recv_frame(sock)
    send_message(sock, %Piece{index: index, begin: 0, block: data})
  end

  defp keepalive_loop(sock) do
    {:ok, bytes} = PeerMessage.encode(%KeepAlive{})
    :ok = :gen_tcp.send(sock, bytes)
    Process.sleep(20)
    keepalive_loop(sock)
  end

  describe "metadata serving (BEP-9)" do
    test "a worker holding metadata serves requested pieces", ctx do
      metadata = :crypto.strong_rand_bytes(100)
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        {:ok, sock} = :gen_tcp.accept(listen, 5_000)
        {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
        {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)
        :ok = :gen_tcp.send(sock, Handshake.init(info_hash, @fake_id) |> Handshake.serialize())
        send_message(sock, %Bitfield{bits: <<0b10000000>>})

        {:ok, req_payload} =
          TorrentClient.Extension.encode_handshake(%{"ut_metadata" => 3})

        send_message(sock, %PeerMessage.Extended{ext_id: 0, payload: req_payload})
        {:ok, %Interested{}, <<>>} = recv_frame(sock)
        {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
        # Our ext handshake advertises ut_metadata now that we hold it.
        {:ok, %PeerMessage.Extended{ext_id: 0, payload: ours}, <<>>} = recv_frame(sock)
        {:ok, %{"m" => %{"ut_metadata" => 1}}} = Bento.decode(ours)
        # Single-piece fixture: the allowed-fast set is [0].
        {:ok, %AllowedFast{index: 0}, <<>>} = recv_frame(sock)
        send_message(sock, %Unchoke{})
        serve_piece(sock, ctx.data)
        serve_piece(sock, ctx.data)
        # Piece done, worker idle: requests ride our advertised id
        # (1); answers come back on the peer's (3). Distinct
        # namespaces, per BEP-10.
        send_message(
          sock,
          %PeerMessage.Extended{ext_id: 1, payload: TorrentClient.Metadata.request(0)}
        )

        {:ok, %PeerMessage.Extended{ext_id: 3, payload: data}, <<>>} = recv_frame(sock)
        {:data, 0, total, ^metadata} = TorrentClient.Metadata.parse(data)
        assert total == byte_size(metadata)
        # Parked in the final recv: safe for the test to stop us now.
        send(parent, :meta_done)
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
        send(parent, :seed_done)
      end)

      Process.flag(:trap_exit, true)

      {:ok, pid} =
        PeerWorker.start_link(worker_opts(ctx, info_hash, port, metadata: metadata))

      assert_receive :meta_done, 5_000
      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert_receive :seed_done, 5_000
      assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
    end

    test "a worker without metadata ignores metadata requests", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet(info_hash, %{"ut_metadata" => 3})
        send_message(sock, %Unchoke{})
        # Unadvertised and unheld: dropped, the piece flow continues.
        send_message(
          sock,
          %PeerMessage.Extended{ext_id: 3, payload: TorrentClient.Metadata.request(0)}
        )

        serve_piece(sock, ctx.data)
        serve_piece(sock, ctx.data)
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
        send(parent, :seed_done)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert_receive :seed_done, 5_000
      assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
    end
  end

  describe "fast extension (BEP-6)" do
    test "have-all replaces the bitfield and the piece completes", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet_no_bits(info_hash)
        send_message(sock, %HaveAll{})
        send_message(sock, %Unchoke{})
        serve_piece(sock, ctx.data)
        serve_piece(sock, ctx.data)
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
        send(parent, :seed_done)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port, report_to: parent))

      assert_receive {:availability, ^pid, avail}, 5_000
      assert MapSet.member?(avail, 0)
      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert_receive :seed_done, 5_000
      assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
    end

    test "have-none idles the worker as missing", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet_no_bits(info_hash)
        send_message(sock, %HaveNone{})
        send_message(sock, %Unchoke{})
        # No request can ever arrive: the peer has nothing.
        {:error, :timeout} = :gen_tcp.recv(sock, 4, 1_000)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port, report_to: self()))

      assert_receive {:piece_missing, ^pid, 0}, 5_000
      assert Process.alive?(pid)
      GenServer.stop(pid, :normal)
    end

    test "fast messages from a legacy peer close the connection", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      {listen, port} = listen!()

      spawn(fn ->
        {:ok, sock} = :gen_tcp.accept(listen, 5_000)
        {:ok, bytes} = :gen_tcp.recv(sock, 68, 5_000)
        {:ok, %Handshake{info_hash: ^info_hash}} = Handshake.deserialize(bytes)

        :ok =
          :gen_tcp.send(
            sock,
            <<19>> <> "BitTorrent protocol" <> <<0::64>> <> info_hash <> @fake_id
          )

        {:ok, %Interested{}, <<>>} = recv_frame(sock)
        {:ok, %Unchoke{}, <<>>} = recv_frame(sock)
        send_message(sock, %Bitfield{bits: <<0b10000000>>})
        send_message(sock, %Unchoke{})
        send_message(sock, %HaveAll{})
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

      assert_receive {:EXIT, ^pid, :fast_disabled}, 5_000
    end

    test "suggest counts as availability for the suggested piece", ctx do
      # The worker starts choked, so the empty bitfield legitimately
      # reports missing and idles: nothing is inflight to save it. The
      # suggest then reports the gain, which is the coordinator's cue
      # to reassign (covered by the missing-cleared test). The lone
      # worker correctly stays idle, not completing.
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet_no_bits(info_hash)
        send_message(sock, %Bitfield{bits: <<0b00000000>>})
        send_message(sock, %Unchoke{})
        send_message(sock, %Suggest{index: 0})
        # No request can follow: the worker idled on the miss, and no
        # coordinator reassigns it here. Block until the test stops it.
        {:error, :closed} = :gen_tcp.recv(sock, 4, 30_000)
        send(parent, :seed_done)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port, report_to: parent))

      assert_receive {:availability, ^pid, empty}, 5_000
      assert MapSet.size(empty) == 0
      assert_receive {:piece_missing, ^pid, 0}, 5_000
      assert_receive {:availability, ^pid, avail}, 5_000
      assert MapSet.member?(avail, 0)
      assert Process.alive?(pid)
      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert_receive :seed_done, 5_000
    end

    test "reject requeues the block for a fresh request", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
        send_message(sock, %Unchoke{})
        # First block served, second rejected once, then served on retry.
        {:ok, %Request{begin: 0, length: len}, <<>>} = recv_frame(sock)
        send_message(sock, %Piece{index: 0, begin: 0, block: binary_part(ctx.data, 0, len)})
        {:ok, %Request{begin: rejected, length: rlen} = req, <<>>} = recv_frame(sock)
        send_message(sock, %Reject{index: 0, begin: req.begin, length: req.length})
        {:ok, %Request{begin: ^rejected, length: ^rlen}, <<>>} = recv_frame(sock)

        send_message(sock, %Piece{
          index: 0,
          begin: rejected,
          block: binary_part(ctx.data, rejected, rlen)
        })

        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
        send(parent, :seed_done)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert_receive :seed_done, 5_000
      assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
    end

    test "arm sends our allowed-fast set to starting peers", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet(info_hash)
        send_message(sock, %Unchoke{})
        serve_piece(sock, ctx.data)
        serve_piece(sock, ctx.data)
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
        send(parent, :seed_done)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert_receive :seed_done, 5_000
      assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
    end

    test "allowed-fast pieces are requested while still choked", ctx do
      info_hash = :crypto.strong_rand_bytes(20)
      parent = self()
      {listen, port} = listen!()

      spawn(fn ->
        sock = listen |> accept_handshake(info_hash) |> greet_no_bits(info_hash)
        send_message(sock, %AllowedFast{index: 0})
        # Never unchoked: only the allowed set makes requests legal.
        serve_piece(sock, ctx.data)
        serve_piece(sock, ctx.data)
        {:error, :closed} = :gen_tcp.recv(sock, 4, 5_000)
        send(parent, :seed_done)
      end)

      Process.flag(:trap_exit, true)
      {:ok, pid} = PeerWorker.start_link(worker_opts(ctx, info_hash, port))

      GenServer.stop(pid, :normal)
      assert_receive {:EXIT, ^pid, :normal}, 5_000
      assert_receive :seed_done, 5_000
      assert {:ok, ctx.data} == Disk.read_piece(ctx.base, ctx.info, 0)
    end
  end
end
