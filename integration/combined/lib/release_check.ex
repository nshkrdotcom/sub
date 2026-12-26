defmodule CombinedConsumer do
  @moduledoc false
  alias SubInd.Transport.Artifacts

  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_ind)
    {:ok, %{path: path}} = Artifacts.verified()
    {"subd_ind " <> _, 0} = System.cmd(path, ["version"])
    {:ok, _} = Application.ensure_all_started(:sub)
    {:ok, _} = Sub.capabilities()
    false = :code.priv_dir(:sub) == :code.priv_dir(:sub_ind)
    false = Code.ensure_loaded?(Mix)
    :ok
  end
end
