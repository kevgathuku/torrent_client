defmodule TorrentClient.UdpBehaviour do
  @moduledoc """
  UDP datagram edge, both styles: one-shot exchanges that own their
  socket, and caller-owned session sockets for multi-round exchanges
  like DHT crawls (one socket matters there too: replies must arrive
  where the crawl listens). Tests substitute `TorrentClient.UdpMock`.
  """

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

  @doc "Open a session socket bound to `port` (0 picks one)."
  @callback open(port :: :inet.port_number(), opts :: keyword()) ::
              {:ok, term()} | {:error, term()}

  @doc "Send a datagram; the socket stays open."
  @callback send(
              socket :: term(),
              ip :: :inet.ip_address(),
              port :: :inet.port_number(),
              data :: binary()
            ) :: :ok | {:error, term()}

  @doc "Wait up to `timeout_ms` for one datagram."
  @callback recv(socket :: term(), length :: non_neg_integer(), timeout_ms :: integer()) ::
              {:ok, {:inet.ip_address(), :inet.port_number(), binary()}} | {:error, term()}

  @doc "Close a session socket."
  @callback close(socket :: term()) :: :ok

  @doc "Local address of a bound socket."
  @callback sockname(socket :: term()) ::
              {:ok, {:inet.ip_address(), :inet.port_number()}} | {:error, term()}

  @doc "Resolve a hostname to IPv4. Literal tuples pass through the caller."
  @callback resolve(host :: String.t()) :: {:ok, :inet.ip_address()} | {:error, term()}
end
