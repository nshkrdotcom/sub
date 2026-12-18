defmodule Mix.Tasks.Compile.SubNative do
  @moduledoc false
  use Mix.Task.Compiler
  use Boundary, classify_to: Sub.Mix
  alias Sub.Mix.Native
  @impl true
  def run(_args) do
    "source" = Native.mode()
    Native.source!()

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
