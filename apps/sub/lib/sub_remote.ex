defmodule SubRemote do
  @moduledoc """
  Direct custody on an authenticated execution host.

  `spawn/5`, `spawn_async/5` and `run/5` admit an exact approved agent profile.
  Managed pipes, custody-only and diagnostic-only layouts use the same Direct
  Session, handle and bounded collector as `Sub`. Options must fit the pinned
  profile; the client cannot replace its executable, environment or working
  directory. A native challenge and matching native PONG provide the finite
  original-controller lease. Data traffic never renews that lease.

  The returned handle contains host and mode identity and no credentials or
  routes. All existing `Sub` handle operations accept it. These counterparts
  enforce Remote Direct mode and delegate to those same operations. A lost
  control connection does not reconnect, recreate or transfer the workload.
  `lookup/3` only finds the original actor in this VM.
  """
  use Boundary, type: :strict, deps: [SubAgent, SubCore, Sub]
  alias SubCore.Contract.Error
  alias Sub.Contract.Handle

  @doc "Validate a pinned agent2 control/data route without opening a connection."
  @spec client(keyword()) :: {:ok, SubAgent.t()} | {:error, Error.t()}
  defdelegate client(opts), to: SubAgent

  @doc "Admit a remote launch asynchronously under the caller's original finite budget."
  def spawn_async(client, namespace, profile, args, opts \\ []),
    do: Sub.remote_spawn_async(client, namespace, profile, args, opts)

  @doc "Wait for the one admitted remote launch; a lost reply never permits a new acquisition."
  def spawn(client, namespace, profile, args, opts \\ []),
    do: Sub.remote_spawn_until(client, namespace, profile, args, opts)

  @doc "Collect a remote session through Sub's bounded common run collector."
  def run(client, namespace, profile, args, opts \\ []),
    do: Sub.run_remote(client, namespace, profile, args, opts)

  @doc "Find the original Remote Direct actor in this VM without connecting or launching."
  def lookup(%SubAgent{host: host} = client, <<_::128>> = namespace, <<_::128>> = session) do
    if SubAgent.host?(host) and SubAgent.route?(client.route) and namespace != <<0::128>> and
         session != <<0::128>>,
       do: Sub.lookup_remote(host, namespace, session),
       else: {:error, Error.new(:invalid_spec, :route)}
  end

  def lookup(_, _, _), do: {:error, Error.new(:invalid_spec, :route)}

  for operation <- [:bind, :status, :observation, :os_pid, :detach, :monitor, :forget] do
    def unquote(operation)(handle) do
      with :ok <- remote(handle), do: Sub.unquote(operation)(handle)
    end
  end

  def attach(handle, opts \\ []), do: checked(handle, fn -> Sub.attach(handle, opts) end)

  def write(handle, bytes, opts \\ []),
    do: checked(handle, fn -> Sub.write(handle, bytes, opts) end)

  def write_status(handle, id), do: checked(handle, fn -> Sub.write_status(handle, id) end)

  def await_write(handle, id, timeout),
    do: checked(handle, fn -> Sub.await_write(handle, id, timeout) end)

  def close_stdin(handle, opts \\ []),
    do: checked(handle, fn -> Sub.close_stdin(handle, opts) end)

  def read(handle, channel, cursor, opts \\ []),
    do: checked(handle, fn -> Sub.read(handle, channel, cursor, opts) end)

  def ack(handle, channel, cursor),
    do: checked(handle, fn -> Sub.ack(handle, channel, cursor) end)

  def wait(handle, opts \\ []), do: checked(handle, fn -> Sub.wait(handle, opts) end)
  def interrupt(handle, opts \\ []), do: checked(handle, fn -> Sub.interrupt(handle, opts) end)
  def kill(handle, opts \\ []), do: checked(handle, fn -> Sub.kill(handle, opts) end)
  def cancel(handle, opts \\ []), do: checked(handle, fn -> Sub.cancel(handle, opts) end)

  def stream(handle, channel, opts \\ []) do
    case remote(handle) do
      :ok -> Sub.stream(handle, channel, opts)
      {:error, _} = error -> [error]
    end
  end

  # Tickets, bindings and monitor references are the common VM-local types;
  # their existing original caller, owner and finite-budget checks still apply.
  defdelegate unbind(binding), to: Sub
  defdelegate submit(binding, command, opts), to: Sub
  defdelegate await(ticket, timeout_ms), to: Sub
  defdelegate ack_monitor(reference, sequence), to: Sub
  defdelegate demonitor(reference), to: Sub

  defp checked(handle, invoke) do
    with :ok <- remote(handle), do: invoke.()
  end

  defp remote(%Handle{
         mode: :remote_direct,
         host: host,
         namespace: <<n::128>>,
         id: <<id::128>>,
         incarnation: <<i::128>>
       })
       when n > 0 and id > 0 and i > 0 do
    if SubAgent.host?(host), do: :ok, else: {:error, Error.new(:invalid_spec, :route)}
  end

  defp remote(_), do: {:error, Error.new(:invalid_spec, :route)}
end
