defmodule SubCore.Transport.DataAdapter do
  @moduledoc false
  @callback open(map(), pid()) :: {:ok, map()} | {:error, SubCore.Contract.Error.t()}
  @callback send_frame(map(), binary(), pos_integer()) :: :ok | {:error, term()}
  @callback rearm(map()) :: :ok | {:error, term()}
  @callback ready(map()) :: :ok | {:error, term()}
  @callback normalize(map(), term()) ::
              {:data, binary()} | {:exit_status, integer()} | :eof | {:closed, term()} | :ignore
  @callback retire(map()) :: :disposed | :pending
end
