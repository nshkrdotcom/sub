defmodule SubInd.Route do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Client

  # Identity is trusted code data, never a module supplied by a route, anchor or
  # wire frame. Availability is checked before tickets, namespace discovery or
  # any provider operation. Client construction does not load the provider.
  @local_provider :"Elixir.SubIndLocal.Provider"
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

  def validate(%Client{host: host, route: route, provider: nil}) do
    if Client.host?(host) and Client.route?(route), do: {:ok, :agent}, else: invalid()
  end

  def validate(_), do: invalid()

  def local?(%Client{route: :local}), do: true
  def local?(_), do: false

  def platform(client) do
    with {:ok, kind} <- validate(client) do
      case kind do
        :local -> {:ok, apply(@local_provider, :platform, [])}
        :agent -> {:ok, nil}
      end
    end
  end

  def execute(client, command, opts, deadline) do
    with {:ok, kind} <- validate(client) do
      case kind do
        :local -> apply(@local_provider, :execute, [client, command, opts, deadline])
        :agent -> SubInd.Transport.Agent.call(client, command, opts, deadline)
      end
    end
  end

  def connect(anchor, claim, at, progress, owner) do
    with {:ok, kind} <- validate(claim.client) do
      case kind do
        :local -> apply(@local_provider, :connect, [anchor, claim, at, progress, owner])
        :agent -> SubInd.Transport.Agent.attach(anchor, claim, at, progress, owner)
      end
    end
  end

  defp unavailable, do: {:error, Error.new(:unsupported_capability, :route, :never)}
  defp invalid, do: {:error, Error.new(:invalid_spec, :route)}
end
