defmodule SubInd.Provider do
  @moduledoc false

  @callback matches?(SubInd.Client.t(), SubInd.Contract.RecoveryAnchor.t()) :: boolean()
  @callback valid_plan?(SubInd.Client.t(), term(), term(), keyword(), [atom()]) :: boolean()
  @callback platform() :: binary() | nil
  @callback execute(SubInd.Client.t(), tuple(), keyword(), integer()) ::
              {:ok, term()} | {:ok, term(), binary()} | {:error, SubCore.Contract.Error.t()}
  @callback connect(SubInd.Contract.RecoveryAnchor.t(), map(), integer(), integer(), pid()) ::
              {:ok, map(), map()} | {:error, SubCore.Contract.Error.t()}
end
