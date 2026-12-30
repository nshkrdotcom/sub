defmodule CombinedConsumer.ReleaseCheck do
  @moduledoc false

  def run do
    {:ok, _} = Application.ensure_all_started(:sub)
    priv = :code.priv_dir(:sub) |> to_string() |> Path.expand()
    entries = File.ls!(priv) |> Enum.sort()
    true = entries == ["installed-subd.json", "installed-subd_ind.json", "native"]
    {:ok, _} = SubCore.Host.Artifact.installed(:sub, "subd")
    {:ok, _} = SubCore.Host.Artifact.installed(:sub, "subd_ind")
    IO.puts("COMBINED_RELEASE_OK")
  end
end
