defmodule SubTest.Isolated do
  @moduledoc false

  def fixtures(app, extras) do
    dir =
      Path.expand(
        "../../../#{if app == :sub, do: "apps", else: "core"}/#{app}/test_fixtures",
        __DIR__
      )

    common = [Path.join(__DIR__, "marker.exs"), Path.join(__DIR__, "signals.exs")]

    product =
      case app do
        :sub_ind_core -> []
        :sub -> ~w(direct/fixture.exs independent/fixture.exs independent/records.exs)
      end

    for path <- common ++ Enum.map(product ++ extras, &Path.expand(&1, dir)),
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

  def paths(products) do
    products =
      Enum.flat_map(products, fn
        :sub -> [:sub, :sub_host, :sub_agent, :sub_ind_core]
        app -> [app]
      end)

    for app <- Enum.uniq(products ++ [:elixir, :logger, :ex_unit, :telemetry, :sub_core]),
        do: :filename.join(:code.lib_dir(app), ~c"ebin")
  end
end
