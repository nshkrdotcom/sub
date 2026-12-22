defmodule Mix.Tasks.Compile.SubIndNative do
  @moduledoc false
  use Mix.Task.Compiler
  use Boundary, classify_to: SubInd.Mix
  @source Path.join(Map.fetch!(Mix.Project.deps_paths(), :sub_core), "build/native.exs")
  @external_resource @source
  @impl true
  def run(_args) do
    Code.require_file(@source)
    apply(SubBuild.Native, :source!, [])

    {:ok, []}
  end

  @impl true
  def manifests,
    do: [Path.join(Path.join(Mix.Project.app_path(), "priv"), "installed-native.json")]

  @impl true
  def clean do
    File.rm(Path.join(Path.join(Mix.Project.app_path(), "priv"), "installed-native.json"))
    :ok
  end
end
