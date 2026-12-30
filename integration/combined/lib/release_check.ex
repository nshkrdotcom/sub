defmodule CombinedConsumer do
  @moduledoc false
  alias SubIndLocal.Artifacts

  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_ind_local)
    {:ok, %SubInd.Client{route: :local, provider: SubIndLocal.Provider}} = SubIndLocal.client()
    {:ok, %{path: path}} = Artifacts.verified()
    {"subd_ind " <> _, 0} = System.cmd(path, ["version"])
    {:ok, _} = Application.ensure_all_started(:sub)
    {:ok, _} = Sub.capabilities()
    false = :code.priv_dir(:sub) == :code.priv_dir(:sub_ind_local)

    modules =
      Enum.flat_map(
        [:sub_core, :sub, :sub_ind, :sub_ind_local, :sub_remote],
        &Application.spec(&1, :modules)
      )

    true = length(modules) == length(Enum.uniq(modules))
    true = :ssl in (Application.started_applications() |> Enum.map(&elem(&1, 0)))
    false = File.exists?(Path.join(to_string(:code.priv_dir(:sub_ind)), "installed-native.json"))
    false = Code.ensure_loaded?(Mix)

    {executable, input} = SubConsumer.Independent.command()
    {:ok, handle} = Sub.spawn(executable, [], stderr: :discard)

    try do
      {:ok, %{pid: pid}} = Sub.status(handle)

      :ok =
        SubConsumer.Independent.run(fn ->
          {:ok, %{pid: ^pid, phase: :running}} = Sub.status(handle)
          :ok
        end)

      :ok = SubConsumer.Independent.finish(Sub, handle, input)
    after
      Sub.kill(handle)
      Sub.wait(handle, timeout: 10_000)
      Sub.forget(handle)
    end

    :ok
  end
end
