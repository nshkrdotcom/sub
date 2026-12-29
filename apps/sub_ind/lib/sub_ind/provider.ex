defmodule SubInd.Provider do
  @moduledoc false

  @callback platform() :: binary() | nil
  @callback execute(SubInd.Client.t(), tuple(), keyword(), integer()) ::
              {:ok, term()} | {:ok, term(), binary()} | {:error, SubCore.Contract.Error.t()}
  @callback connect(SubInd.Contract.RecoveryAnchor.t(), map(), integer(), integer(), pid()) ::
              {:ok, map(), map()} | {:error, SubCore.Contract.Error.t()}
end
