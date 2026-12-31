defmodule SubRemote do
  @moduledoc """
  Direct custody on an authenticated execution host. A pinned agent2 profile
  owns the executable, directory and environment; callers select the approved
  interaction and lifecycle options. Each admission creates at most one native
  owner and one Root. The original controller answers native lease challenges
  on the protected control connection, independently of application data.

  Returned values are ordinary `Sub.Contract.Handle` values with
  `mode: :remote_direct`. All `Sub` handle operations also accept these values.
  Lookup finds the original local actor and never reconnects or launches again.
  """
  use Boundary, type: :strict, deps: [SubAgent, SubCore, Sub, Sub.Runtime]
  alias SubCore.Contract.Error
  alias Sub.Contract.Handle

  @doc "Validate a pinned two-listener agent route without opening a connection."
  defdelegate client(opts), to: SubAgent

  @doc "Admit startup and send its result to the submitting process under the original deadline."
  def spawn_async(client, namespace, profile, args, opts) do
    with :ok <- route(client, namespace, profile, args),
      do: SubRemote.Agent.spawn_async(client, namespace, profile, args, opts)
  end

  @doc "Start one approved profile and return the common Direct handle."
  def spawn(client, namespace, profile, args, opts \\ []) do
    with :ok <- route(client, namespace, profile, args),
      do: SubRemote.Agent.spawn_remote_until(client, namespace, profile, args, opts, nil)
  end

  @doc "Use the common bounded Run collector. Supply timeout, max_input_bytes and max_output_bytes."
  def run(client, namespace, profile, args, opts) do
    with :ok <- route(client, namespace, profile, args),
      do: SubRemote.Agent.run_remote(client, namespace, profile, args, opts)
  end

  def lookup(%SubAgent{host: host} = client, <<_::128>> = namespace, <<_::128>> = session) do
    if SubAgent.host?(host) and SubAgent.route?(client.route) and namespace != <<0::128>> and session != <<0::128>>,
      do: Sub.Runtime.lookup_remote(host, namespace, session),
      else: invalid()
  end
  def lookup(_, _, _), do: invalid()

  for {name, arity} <- [bind: 1, status: 1, observation: 1, os_pid: 1, detach: 1,
        write_status: 2, await_write: 3, ack: 3, monitor: 1, forget: 1] do
    tail = Macro.generate_arguments(arity - 1, __MODULE__)
    ignored = List.duplicate(quote(do: _), arity - 1)
    def unquote(name)(%Handle{mode: :remote_direct} = handle, unquote_splicing(tail)),
      do: Sub.unquote(name)(handle, unquote_splicing(tail))
    def unquote(name)(_, unquote_splicing(ignored)), do: invalid()
  end
  for {name, arity} <- [attach: 1, write: 2, close_stdin: 1, read: 3, stream: 2,
        wait: 1, interrupt: 1, kill: 1, cancel: 1] do
    tail = Macro.generate_arguments(arity - 1, __MODULE__)
    ignored = List.duplicate(quote(do: _), arity - 1)
    def unquote(name)(handle, unquote_splicing(tail), opts \\ [])
    def unquote(name)(%Handle{mode: :remote_direct} = handle, unquote_splicing(tail), opts),
      do: Sub.unquote(name)(handle, unquote_splicing(tail), opts)
    def unquote(name)(_, unquote_splicing(ignored), _), do: invalid()
  end
  defdelegate unbind(binding), to: Sub
  defdelegate submit(binding, command, opts), to: Sub
  defdelegate await(ticket, timeout_ms), to: Sub
  defdelegate ack_monitor(ref, sequence), to: Sub
  defdelegate demonitor(ref), to: Sub

  defp route(%SubAgent{} = client, <<_::128>> = namespace, profile, args) do
    if namespace != <<0::128>> and SubAgent.host?(client.host) and SubAgent.route?(client.route) and
         SubAgent.valid_launch?(client, {:profile, profile}, args), do: :ok, else: invalid()
  end
  defp route(_, _, _, _), do: invalid()
  defp invalid, do: {:error, Error.new(:invalid_spec, :route)}
end
