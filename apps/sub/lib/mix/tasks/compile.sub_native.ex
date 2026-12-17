defmodule Mix.Tasks.Compile.SubNative do
  @moduledoc false
  use Mix.Task.Compiler
  use Boundary, classify_to: Sub.Mix
  alias Sub.Mix.Native
  @impl true
  def run(_args) do
    if Native.mode() == "source",
      do: Native.source!(),
      else: Native.install!(Native.fetch!(Native.target!()), Native.target!(), "release")

    {:ok, []}
  end

  @impl true
  def manifests, do: [Path.join(Native.priv(), "installed-native.json")]
  @impl true
  def clean do
    File.rm(Path.join(Native.priv(), "installed-native.json"))
    :ok
  end
end
