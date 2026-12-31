# Executed inside each compiled Mix graph. This is source-owned probe code, not
# a callback decoded from a host manifest. Its complete output is retained.
Code.require_file("foundation_beam_policy.exs", __DIR__)
defmodule SubBuild.Foundation.BeamProbe do
  alias SubBuild.Foundation.BeamPolicy
  @pure ~w(sub_core snakepit_core snakebridge_compiler)

  def run do
    project = Mix.Project.config() |> Keyword.fetch!(:app) |> Atom.to_string()
    build = Mix.Project.build_path() |> Path.expand()
    entries = Path.wildcard(Path.join([build, "lib", "*", "ebin", "*.app"]))
    true = entries != []
    owners = Enum.flat_map(entries, fn file ->
      {:ok, [{:application, app, properties}]} = :file.consult(String.to_charlist(file))
      for module <- Keyword.fetch!(properties, :modules), do: {module, app}
    end)
    true = Enum.all?(Enum.group_by(owners, &elem(&1, 0)), fn {_, rows} -> length(rows) == 1 end)
    pure = for {module, app} <- owners, Atom.to_string(app) in @pure do
      beam = Path.join([build, "lib", Atom.to_string(app), "ebin", Atom.to_string(module) <> ".beam"])
      {:ok, {^module, chunks}} = :beam_lib.chunks(String.to_charlist(beam), [:imports, :abstract_code])
      imports = Keyword.fetch!(chunks, :imports)
      forbidden = BeamPolicy.forbidden(imports)
      {:raw_abstract_v1, forms} = Keyword.fetch!(chunks, :abstract_code)
      unless forbidden == [] and not BeamPolicy.receive?(forms),
        do: raise("effect owner in compiled pure core #{inspect(module)}: #{inspect(forbidden)}")
      %{"module" => Atom.to_string(module), "application" => Atom.to_string(app),
        "beam_sha256" => sha(File.read!(beam)),
        "imports" => Enum.map(imports, fn {m, f, a} -> [Atom.to_string(m), Atom.to_string(f), a] end)}
    end
    dependencies = Mix.Dep.load_on_environment([]) |> Enum.map(fn dependency ->
      %{"application" => Atom.to_string(dependency.app), "path" => Path.expand(dependency.opts[:dest]),
        "scm" => inspect(dependency.scm)}
    end)
    IO.puts("SUB_FOUNDATION_JSON=" <> JSON.encode!(%{"schema" => "sub.foundation.beam-closure/1",
      "project" => project, "build" => build, "dependencies" => dependencies,
      "owners" => Enum.map(owners, fn {m, a} -> [Atom.to_string(m), Atom.to_string(a)] end),
      "inspected_pure_applications" => @pure, "pure_modules" => pure}))
  end

  defp sha(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
end

SubBuild.Foundation.BeamProbe.run()
