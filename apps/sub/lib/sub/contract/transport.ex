defmodule Sub.Contract.Transport do
  @moduledoc "Frame transport contract. Local queue acceptance is not a native operation receipt."
  @callback connect(pid(), map()) :: {:ok, term()} | {:error, Sub.Contract.Error.t()}
  @callback send_frame(term(), binary()) :: :ok | {:error, :busy | :closed | term()}
  @callback close(term()) :: :ok
  @callback info(term()) :: map()
end
