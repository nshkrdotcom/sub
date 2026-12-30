defmodule IndependentConsumer do
  @moduledoc false
  alias SubInd.Local.Artifacts

  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_ind)
    {:ok, %SubInd.Client{route: :local, provider: SubInd.Local.Provider}} = SubInd.Local.client()
    {:ok, %{path: path}} = Artifacts.verified()
    {"subd_ind " <> _, 0} = System.cmd(path, ["version"])
    started = Application.started_applications() |> Enum.map(&elem(&1, 0))
    true = Enum.all?([:sub_ind, :sub_ind_core, :sub_core], &(&1 in started))
    false = Enum.any?([:inets, :sub, :ssl, :public_key, :sub_ind_remote], &(&1 in started))

    false =
      File.exists?(Path.join(to_string(:code.priv_dir(:sub_ind_core)), "installed-native.json"))

    IO.puts([
      "Independent local: ",
      inspect({Application.spec(:sub_ind, :applications), started})
    ])

    false = Code.ensure_loaded?(Sub)
    false = Code.ensure_loaded?(Mix)
    :ok = SubConsumer.Independent.run()
    :ok
  end
end
