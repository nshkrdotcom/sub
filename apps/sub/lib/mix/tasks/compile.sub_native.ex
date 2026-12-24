defmodule Mix.Tasks.Compile.SubNative do
  @moduledoc false
  use Mix.Task.Compiler
  use Boundary, classify_to: Sub.Mix
  @source Path.join(Map.fetch!(Mix.Project.deps_paths(), :sub_core), "build/native.exs")
  @external_resource @source
  @impl true
  def run(_args), do: native(:compile)
  @impl true
  def manifests, do: native(:manifests)
  @impl true
  def clean, do: native(:clean)

  defp native(operation) do
    Code.require_file(@source)
    apply(SubBuild.Native, operation, [])
  end
end
