defmodule SubCore.Transport.Adapter do
  @moduledoc false
  @type endpoint :: map()
  @callback adopt(term(), pid()) :: {:ok, endpoint()} | {:error, term()}
  @callback send_frame(endpoint(), binary(), pos_integer()) :: :ok | {:error, term()}
  @callback normalize(endpoint(), term()) :: {:data, binary()} | {:closed, term()} | :ignore
  @callback rearm(endpoint()) :: :ok | {:error, term()}
  @callback close(endpoint()) :: :ok
end
