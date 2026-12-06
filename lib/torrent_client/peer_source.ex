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
    pick(download, counts, tallies, webseed)
  end

  # Rarest assignable index wins; every tally pairs a positive count
  # with its winner and assignment only picks held indices, so the
  # holder lookup cannot miss for consistent inputs. A missing holder
  # falls back to webseed instead of misassigning. When nothing is
  # assignable, the lowest still-needed piece goes to webseed.
  defp pick(download, counts, holders, webseed) do
    case DownloadState.assign(download, counts) do
      {:ok, index, download} ->
        case Map.get(holders, index) do
          {_, peer} when not is_nil(peer) ->
            {:peer, peer, index, download}

          _ ->
            webseed_fallback(download, webseed)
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
      Enum.reduce(peers, {0, nil, nil}, &tally_peer(&1, &2, index, webseed))

    {count, if(is_nil(reported), do: unknown, else: reported)}
  end

  defp tally_peer(peer, {count, reported, unknown}, index, webseed) do
    if can_serve?(peer, index, webseed) do
      case peer.held do
        nil -> {count + 1, reported, keep_first(unknown, peer.peer)}
        _ -> {count + 1, keep_first(reported, peer.peer), unknown}
      end
    else
      {count, reported, unknown}
    end
  end

  defp keep_first(current, _candidate) when not is_nil(current), do: current
  defp keep_first(_current, candidate), do: candidate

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
