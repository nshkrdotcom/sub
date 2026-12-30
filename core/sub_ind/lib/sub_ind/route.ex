defmodule SubInd.Route do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Client

  # Identity is trusted code data, never a module supplied by a route, anchor or
  # wire frame. Availability is checked before tickets, namespace discovery or
  # any provider operation. Client construction does not load the provider.
  @local_provider :"Elixir.SubIndLocal.Provider"
  @remote :"Elixir.SubRemote"
  @callbacks [execute: 4, connect: 5, platform: 0]

  def validate(%Client{host: host, route: :local, provider: provider}) do
    cond do
      not Client.host?(host) ->
        invalid()

      provider != @local_provider ->
        unavailable()

      not Code.ensure_loaded?(@local_provider) ->
        unavailable()

      not Enum.all?(@callbacks, fn {name, arity} ->
        function_exported?(@local_provider, name, arity)
      end) ->
        unavailable()

      true ->
        {:ok, :local}
    end
  end

  def validate(%Client{host: host, route: route, provider: provider}) when provider == @remote do
    if Client.host?(host) and Code.ensure_loaded?(@remote) and valid_route?(provider, route),
      do: {:ok, :agent},
      else: invalid()
  end

  def validate(_), do: invalid()
  defp valid_route?(provider, route), do: provider.route?(route)

  def local?(%Client{route: :local}), do: true
  def local?(_), do: false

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

  defp unavailable, do: {:error, Error.new(:unsupported_capability, :route, :never)}
  defp invalid, do: {:error, Error.new(:invalid_spec, :route)}
end
