defmodule SubInd.Route do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Client

  # Identity is trusted code data, never a module supplied by a route, anchor or
  # wire frame. Availability is checked before tickets, namespace discovery or
  # any provider operation. Client construction does not load the provider.
  @local_provider :"Elixir.SubInd.Local.Provider"
  @remote :"Elixir.SubIndRemote"
  def validate(%Client{host: host, route: :local, provider: provider}) do
    cond do
      not Client.host?(host) -> invalid()
      provider != @local_provider or not installed?(provider) -> unavailable()
      true -> {:ok, :local}
    end
  end

  def validate(%Client{host: host, route: route, provider: provider}) do
    if Client.host?(host) and provider == @remote and installed?(provider) and
         valid_route?(provider, route),
       do: {:ok, :agent},
       else: invalid()
  end

  def validate(_), do: invalid()

  defp installed?(module) do
    Code.ensure_loaded?(module) and
      Enum.all?(SubInd.Provider.behaviour_info(:callbacks), fn {name, arity} ->
        function_exported?(module, name, arity)
      end)
  end

  defp valid_route?(provider, route), do: provider.route?(route)

  def platform(client) do
    with {:ok, _} <- validate(client), do: {:ok, client.provider.platform()}
  end

  def execute(client, command, opts, deadline) do
    with {:ok, _} <- validate(client),
         do: client.provider.execute(client, command, opts, deadline)
  end

  def connect(anchor, claim, at, progress, owner) do
    with {:ok, _} <- validate(claim.client),
         do: claim.client.provider.connect(anchor, claim, at, progress, owner)
  end

  def open_data(anchor, offer, owner, grant, deadline) do
    with {:ok, _} <- validate(grant.client),
         do: grant.client.provider.open_data(anchor, offer, owner, grant, deadline)
  end

  def close_data(binding) do
    with {:ok, _} <- validate(binding.client), do: binding.client.provider.close_data(binding)
  end

  defp unavailable, do: {:error, Error.new(:unsupported_capability, :route, :never)}
  defp invalid, do: {:error, Error.new(:invalid_spec, :route)}
end
