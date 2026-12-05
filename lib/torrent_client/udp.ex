defmodule TorrentClient.Udp do
  @moduledoc """
  Real UDP transport. Effectful by design — everything in here stays out
  of the domain layer. Untestable without real sockets by design; behavior
  is covered through `TorrentClient.UdpMock`.
  """

  @behaviour TorrentClient.UdpBehaviour

  @impl true
  def send_recv(host, port, packet, timeout_ms) do
    with {:ok, socket} <- :gen_udp.open(0, [:binary, active: false]),
         :ok <- :gen_udp.send(socket, String.to_charlist(host), port, packet) do
      result =
        case :gen_udp.recv(socket, 0, timeout_ms) do
          {:ok, {address, _port, data}} -> {:ok, %{family: family(address), data: data}}
          {:error, _} = error -> error
        end

      :gen_udp.close(socket)
      result
    end
  end

  @impl true
  def exchange(host, port, first, cont, timeout_ms) do
    with {:ok, socket} <- :gen_udp.open(0, [:binary, active: false]) do
      result = legs(socket, String.to_charlist(host), port, first, cont, timeout_ms)
      :gen_udp.close(socket)
      result
    end
  end

  defp legs(socket, host_cl, port, first, cont, timeout_ms) do
    with :ok <- :gen_udp.send(socket, host_cl, port, first),
         {:ok, {address1, _port, data1}} <- :gen_udp.recv(socket, 0, timeout_ms),
         {:cont, second} <- cont.(data1),
         :ok <- :gen_udp.send(socket, host_cl, port, second),
         {:ok, {address2, _port, data2}} <- :gen_udp.recv(socket, 0, timeout_ms) do
      {:ok, %{family: family(address1), data: data1}, %{family: family(address2), data: data2}}
    else
      {:halt, reason} -> {:error, reason}
      {:error, _} = error -> error
    end
  end

  defp family(address) when tuple_size(address) == 4, do: :inet
  defp family(_address), do: :inet6
end
