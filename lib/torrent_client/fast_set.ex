defmodule TorrentClient.FastSet do
  @moduledoc """
  BEP-6 allowed-fast set generation (pure).

  The canonical pseudorandom set of piece indices computed for the
  peer on the other end of the connection: the receiver's IP masked
  to /24, hashed with the info hash, then SHA-1 iterated and sliced
  into indices. Deterministic per (ip, info hash, count), so both
  ends agree without exchanging the set out of band. IPv4 only per
  BEP-6 (no provisions for IPv6): other address shapes yield [].
  """

  @default_size 10

  @doc "Generates up to `k` unique indices in `0..count-1` for `ip`."
  @spec generate(:inet.ip_address(), binary(), pos_integer(), pos_integer()) :: [
          non_neg_integer()
        ]
  def generate(ip, info_hash, count, k \\ @default_size)

  def generate({a, b, c, _d}, info_hash, count, k) when count > 0 do
    ip24 = Bitwise.bsl(a, 24) + Bitwise.bsl(b, 16) + Bitwise.bsl(c, 8)
    # Take hashes first: the first five draws come from SHA1(seed).
    take(<<ip24::32-big>> <> info_hash, count, min(k, count), [])
  end

  def generate(_ip, _info_hash, _count, _k), do: []

  # Full coverage: every draw collides once all indices are taken.
  defp take(_x, count, _left, acc) when length(acc) >= count, do: Enum.reverse(acc)
  defp take(_x, _count, 0, acc), do: Enum.reverse(acc)

  defp take(x, count, left, acc) do
    next = :crypto.hash(:sha, x)

    {acc, left} =
      for <<y::32-big <- next>>, reduce: {acc, left} do
        {got, n} when n > 0 ->
          index = rem(y, count)
          if index in got, do: {got, n}, else: {[index | got], n - 1}

        {got, n} ->
          {got, n}
      end

    take(next, count, left, acc)
  end
end
