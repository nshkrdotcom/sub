defmodule IndependentConsumer do
  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_ind)
    {:ok, %{path: path}} = SubInd.Transport.Artifacts.verified()
    {"subd_ind " <> _, 0} = System.cmd(path, ["version"])
    started = Application.started_applications() |> Enum.map(&elem(&1, 0))
    false = Enum.any?([:ssl, :public_key, :inets, :sub], &(&1 in started))
    IO.inspect({Application.spec(:sub_ind, :applications), started}, label: "Independent local")
    false = Code.ensure_loaded?(Sub)
    false = Code.ensure_loaded?(Mix)
    :ok
  end
end
