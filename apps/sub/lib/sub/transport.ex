defmodule Sub.Transport do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [SubCore.Artifact, SubCore, Sub.Contract, SubCore.NativeCommand],
    exports: []

  alias SubCore.Contract.Error
  alias Sub.Transport.Artifacts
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

  # Exactly one unsolicited event is permitted until its ACK is sent. A
  # second event cannot be credited by a future operation or inflate queues.
  def event(conn, frame) when is_binary(frame) do
    with {:ok, decoded} <- Wire.decode(frame), do: event(conn, decoded)
  end

  def event(
        %{event_pending: nil, epoch: epoch} = conn,
        %{kind: :event, request: 0, epoch: epoch, payload: %{"event_seq" => seq} = value}
      )
      when epoch > 0 and is_integer(seq) and seq >= 0 do
    {:ok, value, %{conn | event_pending: seq}}
  end

  def event(_, _), do: :error

  def enqueue(conn, kind, payload, deadline, trace) do
    ctx = SubCore.NativeCommand.context(trace)
    req = conn.request + 1

    with true <-
           kind != :event_ack or
             (is_integer(conn.event_pending) and payload[:event_seq] == conn.event_pending),
         {:ok, frame} <- Wire.encode(kind, req, conn.epoch, payload, ctx),
         :ok <- send_frame(conn, frame, deadline) do
      sent = Map.merge(conn, %{request: req, context: ctx})
      {:ok, if(kind == :event_ack, do: %{sent | event_pending: nil}, else: sent)}
    else
      {:error, code} -> {:error, Error.new(code, :transport, :safe)}
      _ -> {:error, Error.new(:protocol_mismatch, :transport, :reconcile)}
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
