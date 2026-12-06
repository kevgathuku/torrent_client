defmodule TorrentClient.PieceScheduler do
  @moduledoc """
  Pure piece selection across peers and webseeds: strict partial-progress
  first (a started piece with known-remaining blocks beats unstarted
  work, fewest remaining first — timeout retries re-fetch from scratch,
  so they rank first for prompt retry rather than retained progress),
  then rarest-first, then endgame duplication, with webseed as last
  resort. Rarity still rules the rarest-first stage: a strictly rarer
  piece beats every connected holder, and affinity breaks ties among
  equally rare pieces only (no new handshake). The partial-progress
  stage instead ranks by fewest remaining blocks. Reported holders beat
  optimistic
  unknowns, ties go to caller order then lowest index. This supersedes
  the legacy rarest-first seam: unconnected inputs with no partial
  progress behave exactly as it did.
  """

  @type peer_info :: %{
          required(:peer) => term(),
          required(:held) => MapSet.t() | nil,
          required(:missing) => MapSet.t(),
          required(:failures) => non_neg_integer(),
          optional(:connected) => boolean()
        }

  @type webseed :: %{required(:available) => boolean(), required(:skipped) => MapSet.t()}

  @doc """
  Best assignment for the current plan, or `:none`. Returns the updated
  download plan alongside the assignment so the in-flight mark lands
  exactly once, for peers and webseeds alike.
  """
  @type partial :: %{optional(non_neg_integer()) => [term()]}

  @spec select(DownloadState.t(), [peer_info()], webseed(), partial()) ::
          {:peer, term(), non_neg_integer(), DownloadState.t()}
          | {:webseed, non_neg_integer(), DownloadState.t()}
          | :none
  def select(download, peers, webseed, partial \\ %{}) do
    outstanding = DownloadState.outstanding(download)

    tallies =
      for index <- outstanding, into: %{} do
        {index, tally(peers, index, webseed)}
      end

    counts = Map.new(tallies, fn {index, {count, _, _}} -> {index, count} end)

    case strict_index(download, tallies, partial) do
      nil ->
        pick(download, counts, tallies, webseed)

      index ->
        case DownloadState.assign(download, %{index => Map.fetch!(counts, index)}) do
          {:ok, index, download} -> deliver(download, index, tallies, webseed)
          {:error, _} -> pick(download, counts, tallies, webseed)
        end
    end
  end

  # Strict priority: a started piece with known-remaining blocks beats
  # any unstarted piece, fewest remaining first. Timeout reports publish
  # the missing blocks, so the closest-to-done piece retries first
  # rather than starving behind rarer pieces (the replacement
  # re-fetches from scratch — prompt retry, not retained progress).
  defp strict_index(download, tallies, partial) do
    needed = DownloadState.needed(download)

    candidates =
      for index <- MapSet.to_list(needed),
          blocks = Map.get(partial, index),
          is_list(blocks),
          {count, peer, _rank} = Map.get(tallies, index, {0, nil, nil}),
          count > 0 and not is_nil(peer),
          do: {length(blocks), index}

    case candidates do
      [] -> nil
      _ -> candidates |> Enum.min() |> elem(1)
    end
  end

  # Among equally rare pieces, one with a connected reported holder wins
  # outright: same swarm health (rarity ties), minus one handshake. A
  # strictly rarer piece still beats every connected holder.
  defp pick(download, counts, holders, webseed) do
    target = affinity_target(download, counts, holders)

    case DownloadState.assign(download, target) do
      {:ok, index, download} -> deliver(download, index, holders, webseed)
      {:error, _} -> webseed_fallback(download, webseed)
    end
  end

  # The tie-break only sees pieces the current stage can assign with a
  # positive holder count: needed pieces normally, in-flight ones in
  # endgame. A zero-count piece would otherwise hijack the minimum and
  # void the tie-break, while an in-flight-only tie would make Map.take
  # drop every needed piece — and assign would then score the dropped
  # pieces equally (its 1_000_000 default) and pick the lowest index
  # regardless of true rarity.
  defp affinity_target(download, counts, holders) do
    stage =
      case MapSet.to_list(DownloadState.needed(download)) do
        [] -> download |> DownloadState.outstanding() |> MapSet.to_list()
        needed -> needed
      end

    tied =
      stage
      |> Enum.filter(&(Map.get(counts, &1, 0) > 0))
      |> then(fn assignable ->
        case Enum.map(assignable, &Map.get(counts, &1)) do
          [] ->
            []

          present ->
            # One minimum per selection, not per candidate: the old
            # inline Enum.min/1 re-scanned the whole tally list for
            # every candidate (quadratic in needed pieces).
            rarest = Enum.min(present)
            Enum.filter(assignable, &(Map.get(counts, &1) == rarest))
        end
      end)

    hot = Enum.filter(tied, &connected_reported?(holders, &1))
    if hot == [], do: counts, else: Map.take(counts, hot)
  end

  defp connected_reported?(holders, index) do
    match?({_, _, {0, 0}}, Map.get(holders, index))
  end

  defp deliver(download, index, holders, webseed) do
    case Map.get(holders, index) do
      {_, peer, _} when not is_nil(peer) ->
        {:peer, peer, index, download}

      _ ->
        webseed_fallback(download, webseed)
    end
  end

  defp webseed_fallback(download, %{available: true, skipped: skipped}) do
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

  # Reported-connected holders first, then reported dials, then
  # optimistic-connected, then optimistic dials; caller order within a
  # class. Demoted peers (failed without reporting while a webseed could
  # serve) read as unable.
  defp tally(peers, index, webseed) do
    Enum.reduce(peers, {0, nil, nil}, &tally_peer(&1, &2, index, webseed))
  end

  defp tally_peer(peer, {count, best, rank}, index, webseed) do
    if can_serve?(peer, index, webseed) do
      peer_rank = {reported_rank(peer), connected_rank(peer)}

      if is_nil(best) or peer_rank < rank do
        {count + 1, peer.peer, peer_rank}
      else
        {count + 1, best, rank}
      end
    else
      {count, best, rank}
    end
  end

  defp reported_rank(%{held: nil}), do: 1
  defp reported_rank(_peer), do: 0

  defp connected_rank(peer), do: if(Map.get(peer, :connected, false), do: 0, else: 1)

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
