defmodule Sub.Transport do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract, Sub.Wire, Sub.NativeCommand], exports: []
  alias Sub.Contract.Error
  alias Sub.Transport.{Artifacts, PortClient}
  alias Sub.Wire
  defdelegate artifact(), to: Artifacts, as: :executable
  defdelegate probe(), to: Artifacts
  defdelegate vm_identity(), to: Artifacts
  defdelegate target(), to: Artifacts
  defdelegate channel(c), to: Wire

  def event(frame, epoch) do
    case Wire.decode(frame) do
      {:ok, %{kind: :event, request: 0, epoch: ^epoch, payload: value}} ->
        {:ok, value}

      _ ->
        :error
    end
  end

  def open(args, hello, timeout) do
    deadline = System.monotonic_time(:millisecond) + timeout

    with {:ok, _} <- remaining(deadline),
         {:ok, path} <- artifact(),
         {:ok, _} <- remaining(deadline),
         {:ok, ref} <- PortClient.connect(self(), %{path: path, args: ["direct" | args]}) do
      conn = %{ref: ref, request: 0, epoch: 0}

      case handshake(conn, hello, deadline) do
        {:ok, snapshot, attached} ->
          {:ok, snapshot, attached}

        {:error, error, _} ->
          PortClient.close(ref)
          {:error, error}
      end
    end
  end

  defp remaining(deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :transport, :reconcile)}
    end
  end

  def close(nil), do: :ok
  def close(%{ref: ref}), do: PortClient.close(ref)

  defp handshake(conn, hello, deadline) do
    with {:ok, timeout} <- remaining(deadline),
         {:ok, value, [%{kind: :attached, epoch: 1}], conn} <-
           request(conn, :hello, hello, timeout) do
      {:ok, value["state_summary"], %{conn | epoch: 1}}
    else
      {:error, error} -> {:error, error, conn}
      {:error, _, _} = error -> error
      _ -> {:error, Error.new(:protocol_mismatch, :attach), conn}
    end
  end

  def request(conn, kind, payload, timeout, event_target \\ nil)

  def request(conn, kind, payload, timeout, event_target) do
    req = conn.request + 1
    conn = %{conn | request: req}

    with {:ok, frame} <- Wire.encode(kind, req, conn.epoch, payload),
         :ok <- PortClient.send_frame(conn.ref, frame) do
      receive_response(
        conn,
        req,
        System.monotonic_time(:millisecond) + timeout,
        [],
        0,
        event_target
      )
    else
      {:error, :busy} -> {:error, Error.new(:busy, :transport, :safe), conn}
      {:error, :closed} -> {:error, Error.new(:guardian_lost, :transport, :reconcile), conn}
      _ -> {:error, Error.new(:invalid_spec, :transport), conn}
    end
  end

  defp receive_response(conn, req, deadline, frames, bytes, event_target) do
    ref = conn.ref
    remaining = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:transport, ^ref, {:frame, frame}} ->
        case Wire.decode(frame) do
          {:ok, %{request: 0, epoch: epoch, kind: :event, payload: event}}
          when epoch == conn.epoch and epoch > 0 ->
            # Keep lifecycle frames out of request-correlated read results.
            # The native event window permits at most one outstanding frame.
            forward_event(event_target, ref, epoch, event)

            receive_response(conn, req, deadline, frames, bytes, event_target)

          {:ok, %{request: 0, epoch: epoch, kind: kind} = f}
          when epoch == conn.epoch and kind in [:output, :gap, :stream_end] and
                 bytes + byte_size(frame) <= 262_144 and length(frames) < 8 ->
            receive_response(
              conn,
              req,
              deadline,
              [f | frames],
              bytes + byte_size(frame),
              event_target
            )

          {:ok,
           %{
             request: ^req,
             kind: :reply,
             epoch: epoch,
             payload: %{"status" => "ok", "result" => result}
           } = f}
          when epoch == conn.epoch ->
            {:ok, result, Enum.reverse([f | frames]), conn}

          {:ok,
           %{
             request: ^req,
             kind: :reply,
             epoch: epoch,
             payload: %{"status" => "error", "error" => error}
           }}
          when epoch == conn.epoch ->
            {:error, Error.from_wire(error), conn}

          {:ok, %{request: ^req, kind: :error, epoch: epoch, payload: error}}
          when epoch == conn.epoch ->
            {:error, Error.from_wire(error), conn}

          {:ok, %{request: ^req, kind: kind, payload: result} = f}
          when kind == :attached and conn.epoch == 0 ->
            {:ok, result, Enum.reverse([f | frames]), conn}

          {:ok, %{request: ^req, epoch: epoch, kind: kind, payload: result} = f}
          when epoch == conn.epoch and kind in [:snapshot_reply, :pong] ->
            {:ok, result, Enum.reverse([f | frames]), conn}

          {:ok, %{request: old}} when old > 0 and old < req ->
            receive_response(conn, req, deadline, frames, bytes, event_target)

          _ ->
            close(conn)
            {:error, Error.new(:protocol_mismatch, :transport, :reconcile), conn}
        end

      {:transport, ^ref, {:down, reason}} ->
        detail = if is_integer(reason), do: %{exit_status: reason}, else: %{reason: reason}
        {:error, Error.new(:guardian_lost, :transport, :reconcile, detail), conn}
    after
      remaining -> {:error, Error.new(:timeout, :transport, :reconcile), conn}
    end
  end

  defp forward_event({owner, generation}, _ref, epoch, event),
    do: send(owner, {:io_event, self(), generation, epoch, event})

  defp forward_event(nil, ref, epoch, event),
    do: send(self(), {:sub_native_event, ref, epoch, event})
end
