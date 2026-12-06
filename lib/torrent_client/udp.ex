defmodule TorrentClient.Udp do
  @moduledoc """
  Real UDP transport. Effectful by design — everything in here stays out
  of the domain layer. Untestable without real sockets by design; behavior
  is covered through `TorrentClient.UdpMock`.
  """

  @behaviour TorrentClient.UdpBehaviour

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

  @impl true
  def open(port, opts), do: :gen_udp.open(port, opts)

  @impl true
  def send(socket, ip, port, data), do: :gen_udp.send(socket, ip, port, data)

  @impl true
  def recv(socket, length, timeout), do: :gen_udp.recv(socket, length, timeout)

  @impl true
  def close(socket), do: :gen_udp.close(socket)

  @impl true
  def sockname(socket), do: :inet.sockname(socket)

  @impl true
  def resolve(host) when is_binary(host) do
    case :inet.gethostbyname(String.to_charlist(host)) do
      {:ok, {:hostent, _, _, :inet, _, [ip | _]}} -> {:ok, ip}
      _ -> {:error, :unresolvable}
    end
  end
end
