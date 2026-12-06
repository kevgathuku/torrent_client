defmodule TorrentClient.PeerSource do
  @moduledoc """
  One selection seam for every piece source: peers, webseeds, and
  DHT-discovered peers (plain peer terms, no special case).

  Callers pass plain data: the download plan, one availability snapshot
  per idle peer, and webseed reachability (`skipped` holds plain indices;
  callers translate their own skip keys). Selection answers with the
  single best assignment: the rarest peer-held piece first (reported
  holders before optimistic unknowns, ties to the lowest index), and a
  webseed fetch only when no peer can serve. Peers that failed without
  ever reporting while a webseed could serve read as unable, so the
  worker slot goes to the source that moves.
  """

  @type peer_info :: %{
          required(:peer) => term(),
          required(:held) => MapSet.t() | nil,
          required(:missing) => MapSet.t(),
          required(:failures) => non_neg_integer()
        }

  @type webseed :: %{required(:available) => boolean(), required(:skipped) => MapSet.t()}

  @doc """
  Best assignment for the current plan, or `:none`.

  `peers` is one snapshot per idle candidate in preference order;
  `held: nil` means the peer never reported (optimistic unknown).
  Returns the updated download plan alongside the assignment so the
  in-flight mark lands exactly once, for peers and webseeds alike.
  """
  @spec select(DownloadState.t(), [peer_info()], webseed()) ::
          {:peer, term(), non_neg_integer(), DownloadState.t()}
          | {:webseed, non_neg_integer(), DownloadState.t()}
          | :none
  def select(download, peers, webseed) do
    outstanding = DownloadState.outstanding(download)

    # Per piece only a count and the first preferred holder: pick
    # consults the winner alone, so retaining every holder list
    # would garbage a list per piece per selection.
    tallies =
      for index <- outstanding, into: %{} do
        {index, tally(peers, index, webseed)}
      end

    counts = Map.new(tallies, fn {index, {count, _}} -> {index, count} end)
    pick(download, counts, tallies, webseed, [])
  end

  # Rarest assignable index with a holder wins; holder-less indices are
  # excluded and the plan is consulted again. When nothing is
  # assignable, the lowest still-needed piece goes to webseed.
  defp pick(download, counts, holders, webseed, excluded) do
    zeroed = Enum.reduce(excluded, counts, &Map.put(&2, &1, 0))

    case DownloadState.assign(download, zeroed) do
      {:ok, index, download} ->
        case Map.get(holders, index) do
          {_, peer} when not is_nil(peer) ->
            {:peer, peer, index, download}

          _ ->
            pick(download, counts, holders, webseed, [index | excluded])
        end

      {:error, _} ->
        webseed_fallback(download, webseed)
    end
  end

  defp webseed_fallback(download, %{available: true, skipped: skipped}) do
    # Webseed is the last resort for still-needed pieces only: endgame
    # duplicates stay on peers, never on a second webseed fetch.
    found =
      download
      |> DownloadState.needed()
      |> MapSet.to_list()
      |> Enum.sort()
      |> Enum.find(&(not MapSet.member?(skipped, &1)))

    case found do
      nil ->
        :none

      index ->
        case DownloadState.assign(download, %{index => 1}) do
          {:ok, _index, download} -> {:webseed, index, download}
          {:error, _} -> :none
        end
    end
  end

  defp webseed_fallback(_download, _webseed), do: :none

  # Reported holders first, optimistic unknowns after; both keep caller
  # order. Demoted peers (failed without reporting while a webseed could
  # serve) read as unable.
  defp tally(peers, index, webseed) do
    {count, reported, unknown} =
      Enum.reduce(peers, {0, nil, nil}, fn peer, {count, first_reported, first_unknown} ->
        if can_serve?(peer, index, webseed) do
          case peer.held do
            nil when is_nil(first_unknown) -> {count + 1, first_reported, peer.peer}
            nil -> {count + 1, first_reported, first_unknown}
            _ when is_nil(first_reported) -> {count + 1, peer.peer, first_unknown}
            _ -> {count + 1, first_reported, first_unknown}
          end
        else
          {count, first_reported, first_unknown}
        end
      end)

    {count, if(is_nil(reported), do: unknown, else: reported)}
  end

  defp can_serve?(%{held: nil} = peer, index, webseed) do
    not MapSet.member?(peer.missing, index) and
      not (peer.failures >= 1 and webseed_viable?(webseed, index))
  end

  defp can_serve?(%{held: held} = peer, index, _webseed) do
    MapSet.member?(held, index) and not MapSet.member?(peer.missing, index)
  end

  defp webseed_viable?(%{available: true, skipped: skipped}, index) do
    not MapSet.member?(skipped, index)
  end

  defp webseed_viable?(_webseed, _index), do: false
end
