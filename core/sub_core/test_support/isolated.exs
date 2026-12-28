defmodule SubTest.Isolated do
  @moduledoc false

  # Both isolated runtimes need the same base fixtures. Load only the selected
  # product and the extra scenarios requested by the caller.
  def fixtures(app, extras) do
    dir = Path.expand("../../../apps/#{app}/test_fixtures", __DIR__)
    common = [Path.join(__DIR__, "marker.exs"), Path.join(__DIR__, "signals.exs")]
    product = if app == :sub_ind, do: ~w(fixture.exs records.exs), else: ~w(fixture.exs)

    for path <- common ++ Enum.map(product ++ extras, &Path.expand(&1, dir)),
        {module, beam} <- Code.require_file(path),
        do: {module, String.to_charlist(path), beam}
  end

  def paths(products) do
    for app <- products ++ [:elixir, :logger, :ex_unit, :telemetry, :sub_core],
        do: :filename.join(:code.lib_dir(app), ~c"ebin")
  end
end
