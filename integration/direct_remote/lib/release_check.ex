defmodule DirectRemoteConsumer do
  @moduledoc false
  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_remote)
    true = Code.ensure_loaded?(SubRemote)
    false = Code.ensure_loaded?(SubInd)
    false = Code.ensure_loaded?(SubCore.Host.Artifact)
    {:error, %{code: :invalid_spec}} = SubRemote.client([])
    :ok
  end
end
