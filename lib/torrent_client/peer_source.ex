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
    # Every peer arrives unconnected here, so the scheduler reduces to
    # reported-before-optimistic rarest-first — the historical seam.
    TorrentClient.PieceScheduler.select(download, peers, webseed)
  end
end
