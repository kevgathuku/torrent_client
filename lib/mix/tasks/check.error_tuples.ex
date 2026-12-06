defmodule Mix.Tasks.Check.ErrorTuples do
  @moduledoc """
  Rejects string literals in `{:error, ...}` positions under lib/.

  Effect errors are matchable atoms or tagged tuples (result-tuples
  ADR): string literals can't be branched on. Each file is parsed to an
  AST, so doc text mentioning `{:error, "..."}` is ignored while real
  tuples — including multiline ones a line regex would miss — are
  reported. Two-element tuples carry no line metadata of their own, so
  a hit is reported at its enclosing expression's line with the literal
  quoted in the message. Unparseable files fail the check instead of
  passing silently.
  """
  use Mix.Task

  @shortdoc "Reject string literals in error tuples"

  @impl Mix.Task
  def run(_args) do
    hits =
      Path.join(File.cwd!(), "lib/**/*.ex")
      |> Path.wildcard()
      |> Enum.sort()
      |> find_violations()

    Enum.each(hits, fn {file, line, literal} ->
      Mix.shell().error("#{file}:#{line}: string literal in {:error, ...}: #{inspect(literal)}")
    end)

    if hits == [] do
      Mix.shell().info("No string literals in error tuples.")
      :ok
    else
      Mix.raise("error tuples must use atoms, not strings (#{length(hits)} found)")
    end
  end

  @doc """
  Returns `[{path, line, literal}]` for every `{:error, literal}` tuple
  in the given source files. Raises on files that don't parse.
  """
  @spec find_violations([Path.t()]) :: [{Path.t(), pos_integer(), String.t()}]
  def find_violations(paths) do
    Enum.flat_map(paths, &check_file/1)
  end

  defp check_file(path) do
    with {:ok, source} <- File.read(path),
         {:ok, ast} <- Code.string_to_quoted(source) do
      {_ast, {_line, hits}} =
        Macro.prewalk(ast, {1, []}, fn
          {:error, msg} = node, {line, acc} when is_binary(msg) ->
            {node, {line, [{path, line, msg} | acc]}}

          {_, meta, _} = node, {_line, acc} when is_list(meta) ->
            {node, {Keyword.get(meta, :line, 1), acc}}

          node, acc ->
            {node, acc}
        end)

      Enum.reverse(hits)
    else
      {:error, reason} -> Mix.raise("could not parse #{path}: #{inspect(reason)}")
    end
  end
end
