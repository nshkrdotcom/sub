defmodule Sub.Transport do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [SubCore.Artifact, SubCore, Sub.Contract, SubCore.NativeCommand],
    exports: []

  alias Sub.Transport.Artifacts
  alias SubCore.Contract.Error
  alias SubCore.Wire
  defdelegate artifact(), to: Artifacts, as: :executable
  defdelegate probe(), to: Artifacts
  defdelegate vm_identity(controller), to: Artifacts
  defdelegate target(), to: Artifacts
  defdelegate channel(c), to: Wire

  defdelegate direct(controller, deadline), to: Artifacts

  def open({path, identity}, h) do
    hello = %{
      namespace_id: hex(h.namespace),
      session_id: hex(h.id),
      incarnation: hex(h.incarnation),
      vm_identity: hex(:crypto.hash(:sha256, System.pid())),
      minor: 0
    }

    args = [
      "direct",
      hello.namespace_id,
      hello.session_id,
      hello.incarnation,
      System.pid(),
      identity
    ]

    with {:ok, conn} <- SubCore.NativeCommand.open_port(path, args, self()),
         do: {:ok, conn, hello}
  end

  defp hex(b), do: Base.encode16(b, case: :lower)

  def close(nil), do: :ok

  def close(%{port: port}) do
    Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defdelegate event(conn, frame), to: Wire

  def enqueue(conn, kind, payload, deadline, trace) do
    context = SubCore.NativeCommand.context(trace)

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
