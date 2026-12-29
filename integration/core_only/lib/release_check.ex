defmodule CoreConsumer do
  @moduledoc false

  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_core)
    {:ok, frame} = SubCore.Wire.encode(:ping, 1, 1, %{}, :binary.copy(<<1>>, 48))
    {:ok, %{kind: :ping, request: 1, epoch: 1}} = SubCore.Wire.decode(frame)
    started = Application.started_applications() |> Enum.map(&elem(&1, 0))
    false = Enum.any?([:sub, :sub_ind, :sub_ind_local], &(&1 in started))
    false = Code.ensure_loaded?(Sub)
    false = Code.ensure_loaded?(SubInd)
    false = Code.ensure_loaded?(SubIndLocal)
    false = Code.ensure_loaded?(Mix)
    :ok
  end
end
