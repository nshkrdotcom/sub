defmodule SubRemote do
  @moduledoc "Direct commands on an authenticated execution host."
  use Boundary, type: :strict, deps: [SubAgent, SubCore, Sub.Runtime]
  alias SubCore.Contract.Error

  @doc "Validate a pinned agent route without opening a connection."
  @spec client(keyword()) :: {:ok, SubAgent.t()} | {:error, Error.t()}
  def client(opts), do: SubAgent.client(opts)

  @doc "Find the original Remote Direct actor in this VM; never reconnect or create a workload."
  def lookup(%SubAgent{host: host} = client, <<_::128>> = namespace, <<_::128>> = session) do
    if SubAgent.host?(host) and SubAgent.route?(client.route) and namespace != <<0::128>> and session != <<0::128>>,
      do: Sub.Runtime.lookup_remote(host, namespace, session),
      else: {:error, Error.new(:invalid_spec, :route)}
  end

  def lookup(_, _, _), do: {:error, Error.new(:invalid_spec, :route)}

  @doc """
  Run an approved closed-stdin profile under connection-bound Direct custody.
  The host captures at most 64 KiB across both channels and terminates on
  overflow. Returns the same output and result structure as local Direct execution.
  A lost reply is uncertain. Never repeat a launch automatically.
  """
  @spec run(SubAgent.t(), <<_::128>>, binary(), [binary()]) ::
          {:ok, %{result: SubCore.Contract.Result.t(), stdout: binary(), stderr: binary()}}
          | {:error, Error.t()}
  def run(client, namespace, profile, args) do
    with %SubAgent{} <- client,
         true <- SubAgent.host?(client.host) and SubAgent.route?(client.route),
         true <- match?(<<_::128>>, namespace) and namespace != <<0::128>>,
         true <- SubAgent.valid_launch?(client, {:profile, profile}, args) do
      SubRemote.Agent.run(client, namespace, profile, args)
    else
      _ -> {:error, Error.new(:invalid_spec, :route)}
    end
  end
end
