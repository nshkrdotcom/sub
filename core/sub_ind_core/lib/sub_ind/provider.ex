defmodule SubInd.Provider do
  @moduledoc false

  @callback matches?(SubInd.Client.t(), SubInd.Contract.RecoveryAnchor.t()) :: boolean()
  @callback valid_plan?(SubInd.Client.t(), term(), term(), keyword(), [atom()]) :: boolean()
  @callback platform() :: binary() | nil
  @callback execute(SubInd.Client.t(), tuple(), keyword(), integer()) ::
              {:ok, term()} | {:ok, term(), binary()} | {:error, SubCore.Contract.Error.t()}
  @callback open_data(SubInd.Contract.RecoveryAnchor.t(), map(), pid(), map(), integer()) ::
              {:ok, pid()} | {:error, term()}
  # Requests retirement of the exact binding. Physical charges remain owned
  # until the separately observed disposal receipt reaches the runtime ledger.
  @callback close_data(map()) :: :ok | {:error, term()}
  @callback connect(SubInd.Contract.RecoveryAnchor.t(), map(), integer(), integer(), pid()) ::
              {:ok, map(), map()} | {:error, SubCore.Contract.Error.t()}
end
