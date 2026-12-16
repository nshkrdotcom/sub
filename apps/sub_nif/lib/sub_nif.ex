defmodule SubNif do
  @moduledoc "Reserved companion namespace. No native transport is registered or loaded."
  @doc "The companion is not yet available as a transport."
  @spec availability() :: {:error, :deferred}
  def availability, do: {:error, :deferred}
end
