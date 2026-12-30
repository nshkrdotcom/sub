defmodule SubTest.Isolated do
  @moduledoc false

  def fixtures(_app \\ :sub, extras) do
    root = Path.expand("../test_fixtures", __DIR__)
    common = [Path.join(__DIR__, "marker.exs"), Path.join(__DIR__, "signals.exs")]

    base = [
      Path.join(root, "direct/fixture.exs"),
      Path.join(root, "independent/fixture.exs"),
      Path.join(root, "independent/records.exs")
    ]

    for path <- common ++ base ++ Enum.map(extras, &Path.expand(&1, root)),
        entry <- load_fixture(path),
        do: entry
  end

  defp load_fixture(path) do
    key = {__MODULE__, :compiled, Path.expand(path)}

    case :persistent_term.get(key, nil) do
      nil ->
        entries =
          for {module, beam} <- Code.require_file(path) || [],
              do: {module, String.to_charlist(path), beam}

        :persistent_term.put(key, entries)
        entries

      entries ->
        entries
    end
  end

  def paths(products \\ []) do
    for app <- Enum.uniq(products ++ [:sub, :elixir, :logger, :ex_unit, :telemetry, :ssl]),
        do: :filename.join(:code.lib_dir(app), ~c"ebin")
  end
end
