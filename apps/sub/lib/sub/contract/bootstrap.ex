defmodule Sub.Contract.Bootstrap do
  @moduledoc false
  @callback probe(map()) :: {:ok, map()} | {:error, term()}
  @callback launch(map(), pid()) :: {:ok, reference()} | {:error, term()}
  @callback inspect(map(), pid()) :: {:ok, reference()} | {:error, term()}
  @callback forget(map(), pid()) :: {:ok, reference()} | {:error, term()}
end
