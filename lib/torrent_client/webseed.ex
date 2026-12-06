defmodule TorrentClient.Webseed do
  @moduledoc """
  BEP-19 webseed fetching: build per-file URLs from `url-list` bases and
  pull missing pieces over HTTP Range requests.

  URL shape follows the spec: a base ending in `/` is a directory and the
  torrent name (plus the file path for multi-file torrents) is appended;
  anything else is a complete single-file URL used verbatim. Only
  `http(s)` bases are dialed; unknown schemes (notably `ftp`, which needs
  a different resume mechanism) are skipped, never failed.

  Slices fetch concurrently (bounded, slowest-slice latency) and still
  concatenate in torrent order; per-slice base failover is unchanged.

  `fetch_piece/4` maps the piece through `Torrent.piece_span/2` and
  `Torrent.split_span/3`, so a piece straddling files becomes one Range
  GET per file slice, concatenated in torrent order. Bases are tried in
  order per slice; the first good body wins. Both `206` and `200`
  must carry exactly the slice: a bigger body means the server ignored
  the Range and sent far more than one piece, so that base is unusable
  for the slice (repeated misses count against the coordinator's failure
  budget, which eventually skips the webseed).
  """

  require Logger

  @doc """
  File URL for one layout entry under `base`, or `:error` when the base
  cannot address this torrent (a non-directory base with a multi-file
  torrent). `rel_path` is the layout-relative path (`name` on its own
  for single-file torrents).
  """
  def file_url(base, info, rel_path)
      when is_binary(base) and is_map(info) and is_binary(rel_path) do
    if String.ends_with?(base, "/") do
      {:ok, base <> encode_path(rel_path)}
    else
      if multi_file?(info), do: :error, else: {:ok, base}
    end
  end

  def file_url(_, _, _), do: :error

  @doc """
  Fetch piece `index` through `http` (a `WebseedHttpBehaviour` impl),
  trying every base URL in order. Returns the raw piece bytes; hashing
  and writing stay with the caller, mirroring the peer path.
  """
  @max_slice_concurrency 4

  def fetch_piece(http, urls, info, index)
      when is_atom(http) and is_list(urls) and is_map(info) and is_integer(index) do
    with {:ok, {offset, size}} <- Torrent.piece_span(info, index),
         {:ok, entries} <- Torrent.layout(info) do
      slices = Torrent.split_span(entries, offset, size)

      fetch_slices(http, sane_bases(urls), info, slices)
    end
  end

  def fetch_piece(_, _, _, _), do: {:error, :invalid_piece}

  # -- slices ------------------------------------------------------------------

  # Independent slices fly together (bounded); results stream back in
  # torrent order. No per-task timeout: the HTTP seam bounds every wait
  # itself, so a slow slice fails the piece instead of wedging the pool.
  # First slice error in torrent order fails the fetch, same as the old
  # sequential walk. Tasks link to the caller: the only production caller
  # is the worker GenServer (traps exits by construction), so a dying
  # task surfaces as {:exit, _} below while a dying caller reaps its
  # fetches instead of orphaning them.
  defp fetch_slices(http, urls, info, slices) do
    slices
    |> Task.async_stream(
      fn {rel, file_offset, length} ->
        fetch_slice(http, urls, info, rel, file_offset, length)
      end,
      max_concurrency: @max_slice_concurrency,
      ordered: true,
      timeout: :infinity
    )
    |> Enum.reduce_while({:ok, []}, fn
      {:ok, {:ok, data}}, {:ok, acc} -> {:cont, {:ok, [data | acc]}}
      {:ok, {:error, _} = err}, _ -> {:halt, err}
      # Unreachable through safe_get (it converts every trappable
      # failure to a value); the firewall for a task dying to an
      # untrappable exit while the caller traps exits.
      {:exit, _reason}, _ -> {:halt, {:error, :webseed_crashed}}
    end)
    |> case do
      {:ok, reversed} -> {:ok, reversed |> Enum.reverse() |> Enum.join()}
      {:error, _} = err -> err
    end
  end

  defp fetch_slice(http, urls, info, rel, file_offset, length) do
    range = "bytes=#{file_offset}-#{file_offset + length - 1}"

    Enum.find_value(urls, {:error, :webseed_failed}, fn base ->
      with {:ok, url} <- file_url(base, info, rel),
           {:ok, %{status: status, body: body}} <- safe_get(http, url, range),
           {:ok, data} <- slice_body(status, body, file_offset, length) do
        {:ok, data}
      else
        failure ->
          Logger.debug(
            "webseed slice miss: base=#{sanitize_url(base)} range=#{range} reason=#{inspect(failure)}"
          )

          nil
      end
    end)
  end

  # Miss logs name the host and path only: webseed URLs routinely
  # carry userinfo and signed query credentials.
  defp sanitize_url(url) when is_binary(url) do
    URI.parse(url) |> Map.merge(%{userinfo: nil, query: nil}) |> to_string()
  end

  defp sanitize_url(other), do: inspect(other)

  defp safe_get(http, url, range) do
    http.get(url, [{"range", range}])
  rescue
    _ -> {:error, :webseed_crashed}
  catch
    _, _ -> {:error, :webseed_crashed}
  end

  defp slice_body(206, body, _offset, length) when is_binary(body) do
    if byte_size(body) == length, do: {:ok, body}, else: {:error, :short_body}
  end

  defp slice_body(200, body, _offset, length) when is_binary(body) do
    if byte_size(body) == length, do: {:ok, body}, else: {:error, :short_body}
  end

  defp slice_body(_status, _body, _offset, _length), do: {:error, :bad_status}

  # -- helpers -----------------------------------------------------------------

  defp sane_bases(urls) do
    Enum.filter(urls, fn url -> URI.parse(url).scheme in ["http", "https"] end)
  rescue
    _ -> []
  end

  defp multi_file?(%{files: files}) when is_list(files), do: true
  defp multi_file?(%{"files" => files}) when is_list(files), do: true
  defp multi_file?(_), do: false

  defp encode_path(rel) do
    rel
    |> String.split("/")
    |> Enum.map_join("/", fn part -> URI.encode(part, &URI.char_unreserved?/1) end)
  end
end
