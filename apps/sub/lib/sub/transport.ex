defmodule Sub.Transport do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [SubCore.Host, SubCore.Context, SubCore, Sub.Contract, SubAgent],
    exports: []

  alias Sub.Transport.Artifacts
  alias SubCore.Contract.Error
  alias SubCore.Wire
  defdelegate artifact(), to: Artifacts, as: :executable
  defdelegate probe(), to: Artifacts
  defdelegate vm_identity(controller), to: Artifacts
  defdelegate target(), to: Artifacts
  defdelegate channel(c), to: Wire

  def open(%{remote: _} = artifact, handle, deadline, _controller),
    do: SubAgent.Direct.open(artifact, handle, deadline)

  def open(nil, %{mode: :local_direct} = h, deadline, controller) do
    hello = %{
      namespace_id: hex(h.namespace),
      session_id: hex(h.id),
      incarnation: hex(h.incarnation),
      vm_identity: hex(:crypto.hash(:sha256, System.pid())),
      minor: 0
    }

    # A queued ticket can expire without ever needing a native command.
    # Pin the verified helper at launch and reuse that binding for the data lane.
    with {:ok, identity} <- Artifacts.vm_identity(controller, deadline),
         {:ok, binding} <- Artifacts.verified(deadline),
         true <- Process.alive?(controller) and deadline > System.monotonic_time(:millisecond),
         args = [
           "direct",
           hello.namespace_id,
           hello.session_id,
           hello.incarnation,
           System.pid(),
           identity
         ],
         {:ok, conn} <- SubCore.Host.NativeCommand.open_port(binding.path, args, self()) do
      {:ok, Map.merge(conn, %{subject: SubCore.Wire.Frame.subject(h), binding: binding}), hello}
    end
  end

  defp hex(b), do: Base.encode16(b, case: :lower)

  def close(nil), do: :ok

  def close(%{adapter: :tls, port: socket}), do: SubAgent.TLS.close_socket(socket)

  def close(%{port: port}) do
    Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defdelegate event(conn, frame), to: Wire

  def enqueue(conn, kind, payload, deadline, trace) do
    context = SubCore.Context.new(trace, :crypto.strong_rand_bytes(40))

    with {:ok, frame, sent} <- Wire.propose(conn, kind, payload, context),
         :ok <- send_frame(conn, frame, deadline) do
      {:ok, sent}
    else
      {:error, code} when code in [:invalid_frame, :timeout, :busy] ->
        {:error,
         Error.new(
           if(code == :invalid_frame, do: :invalid_spec, else: code),
           :transport,
           :safe,
           %{effect: :not_applied}
         )}

      _ ->
        {:error,
         Error.new(:guardian_lost, :transport, :reconcile, %{
           effect: :possible,
           request: conn.request + 1
         })}
    end
  end

  def rearm(%{adapter: :tls, port: socket}), do: :ssl.setopts(socket, active: :once)
  def rearm(_), do: :ok

  defp send_frame(%{adapter: :tls, port: socket}, frame, deadline) do
    left = deadline - System.monotonic_time(:millisecond)

    with true <- left > 0,
         :ok <- SubAgent.TLS.timeout(socket, left),
         :ok <- SubAgent.TLS.send_bytes(socket, frame),
         do: :ok,
         else: (_ -> {:error, :guardian_lost})
  end

  defp send_frame(%{port: port}, frame, deadline) do
    cond do
      deadline <= System.monotonic_time(:millisecond) -> {:error, :timeout}
      Port.command(port, frame, [:nosuspend]) -> :ok
      true -> {:error, :busy}
    end
  rescue
    ArgumentError -> {:error, :guardian_lost}
  end
end
