defmodule Mix.Tasks.Check.ErrorTuplesTest do
  use ExUnit.Case, async: true

  alias Mix.Tasks.Check.ErrorTuples

  test "clean source reports no violations" do
    path =
      write_tmp!("clean.ex", """
      defmodule Clean do
        def ok, do: {:error, :boom}
        def also_ok(reason), do: {:error, reason}
        @doc "Example: {:error, \\"never this\\"} is just text."
        def docced, do: :ok
      end
      """)

    assert ErrorTuples.find_violations([path]) == []
  end

  test "string literal in error position reports file, line, and literal" do
    path =
      write_tmp!("bad.ex", """
      defmodule Bad do
        def fail, do: {:error, "boom"}
      end
      """)

    assert ErrorTuples.find_violations([path]) == [{path, 2, "boom"}]
  end

  test "nested violations are all reported" do
    path =
      write_tmp!("nested.ex", """
      defmodule Nested do
        def fail(flag) do
          if flag, do: {:error, "yes"}, else: {:ok, {:error, "deep"}}
        end
      end
      """)

    assert ErrorTuples.find_violations([path]) == [{path, 3, "yes"}, {path, 3, "deep"}]
  end

  test "multiline violation reports the enclosing expression's line" do
    # Two-element tuples carry no line metadata of their own.
    path =
      write_tmp!("multi.ex", """
      defmodule Multi do
        def fail do
          {:error, "boom"}
        end
      end
      """)

    assert ErrorTuples.find_violations([path]) == [{path, 2, "boom"}]
  end

  defp write_tmp!(name, contents) do
    dir =
      Path.join(System.tmp_dir!(), "check-error-tuples-#{:erlang.unique_integer([:positive])}")

    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, name)
    File.write!(path, contents)
    path
  end
end
