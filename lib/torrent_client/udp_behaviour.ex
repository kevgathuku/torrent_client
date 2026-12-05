defmodule TorrentClient.UdpBehaviour do
  @moduledoc """
  UDP datagram round-trip edge. One call owns the whole exchange (open,
  send, recv, close) so sockets never leak to callers. Tests substitute
  `TorrentClient.UdpMock`.
  """

  @doc "Send a datagram and wait for the reply, up to timeout_ms."
  @callback send_recv(
              host :: String.t(),
              port :: pos_integer(),
              packet :: binary(),
              timeout_ms :: pos_integer()
            ) ::
              {:ok, %{family: :inet | :inet6, data: binary()}} | {:error, term()}

  @doc """
  Run a two-leg exchange over one socket: send `first`, feed its reply
  to `cont`, send the resulting second packet on the same socket.
  One socket matters — UDP trackers bind connection ids to the source
  port, so connect and announce from different ports get rejected.
  """
  @callback exchange(
              host :: String.t(),
              port :: pos_integer(),
              first :: binary(),
              cont :: (binary() -> {:cont, binary()} | {:halt, term()}),
              timeout_ms :: pos_integer()
            ) ::
              {:ok, %{family: :inet | :inet6, data: binary()},
               %{family: :inet | :inet6, data: binary()}}
              | {:error, term()}
end
