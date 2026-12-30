defmodule SubTest.Isolated do
  @moduledoc false

  # Both isolated runtimes need the same base fixtures. Load only the selected
  # product and the extra scenarios requested by the caller.
  def fixtures(app, extras) do
    dir =
      Path.expand(
        "../../../#{if app != :sub_ind_core, do: "apps", else: "core"}/#{app}/test_fixtures",
        __DIR__
      )

    common = [Path.join(__DIR__, "marker.exs"), Path.join(__DIR__, "signals.exs")]

    product =
      case app do
        :sub_ind_core -> []
        :sub_ind -> ~w(fixture.exs records.exs)
        :sub -> ~w(fixture.exs)
      end

    for path <- common ++ Enum.map(product ++ extras, &Path.expand(&1, dir)),
        {module, beam} <- Code.require_file(path),
        do: {module, String.to_charlist(path), beam}
  end

  def paths(products) do
    products =
      Enum.flat_map(products, fn
        :sub_ind -> [:sub_ind, :sub_host, :sub_ind_core]
        :sub -> [:sub, :sub_host]
        :sub_ind_remote -> [:sub_ind_remote, :sub_agent, :sub_ind_core]
        app -> [app]
      end)

    for app <- Enum.uniq(products ++ [:elixir, :logger, :ex_unit, :telemetry, :sub_core]),
        do: :filename.join(:code.lib_dir(app), ~c"ebin")
  end
end
