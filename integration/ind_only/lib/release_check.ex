defmodule IndependentConsumer do
  @moduledoc false
  alias SubIndLocal.Artifacts

  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_ind_local)
    {:ok, %SubInd.Client{route: :local, provider: SubIndLocal.Provider}} = SubIndLocal.client()
    {:ok, %{path: path}} = Artifacts.verified()
    {"subd_ind " <> _, 0} = System.cmd(path, ["version"])
    started = Application.started_applications() |> Enum.map(&elem(&1, 0))
    true = Enum.all?([:sub_ind_local, :sub_ind, :sub_core], &(&1 in started))
    false = Enum.any?([:inets, :sub, :ssl, :public_key, :sub_remote], &(&1 in started))
    false = File.exists?(Path.join(to_string(:code.priv_dir(:sub_ind)), "installed-native.json"))

    IO.puts([
      "Independent local: ",
      inspect({Application.spec(:sub_ind_local, :applications), started})
    ])

    false = Code.ensure_loaded?(Sub)
    false = Code.ensure_loaded?(Mix)
    :ok = SubConsumer.Independent.run()
    :ok
  end
end
