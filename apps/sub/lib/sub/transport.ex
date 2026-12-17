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

  def event(frame, epoch, maintenance_only \\ false) do
    case Wire.decode(frame) do
      {:ok, %{kind: :event, request: 0, epoch: ^epoch, payload: value}} ->
        {:ok, mark_event(value, maintenance_only)}

      _ ->
        :error
    end
  end

  def open(mode, args, hello, secret, timeout) do
    deadline = System.monotonic_time(:millisecond) + timeout
    open_until(mode, args, hello, secret, deadline, 0, nil)
  end

  # A live guardian can publish final and exit during HELLO/AUTH. A new
  # bridge resolves the same incarnation again, including its retained reader.
  # This is attachment-only: no START, input or control request is replayed.
  # Never retry authentication rejection, protocol errors or attachment_busy.
  defp open_until(mode, args, hello, secret, deadline, attempts, pin) do
    with {:ok, timeout} <- remaining(deadline),
         {:ok, path} <- helper_path(pin, timeout),
         {:ok, _} <- remaining(deadline),
         {:ok, ref} <- PortClient.connect(self(), %{path: path, args: [mode | args]}) do
      conn = %{ref: ref, request: 0, epoch: 0}

      case handshake(conn, hello, secret, deadline) do
        {:ok, snapshot, attached} ->
          maintenance_only = not is_nil(pin) or snapshot["maintenance_only"] == true

          {:ok, mark_snapshot(snapshot, maintenance_only),
           Map.put(attached, :maintenance_only, maintenance_only)}

        {:error, %Error{code: :compatible_helper_required, detail: %{"artifact" => required}}, _}
        when mode == "bridge" and is_nil(pin) and is_map(required) ->
          PortClient.close(ref)
          # The current native decoder declined before authentication or any
          # mutation. Select a separately trusted decoder once, never a path
          # supplied by recovery storage, and never replay an operation.
          hello = %{
            hello
            | client_nonce: Base.encode16(:crypto.strong_rand_bytes(32), case: :lower)
          }

          open_until(mode, args, hello, secret, deadline, attempts, required)

        {:error, %Error{code: :guardian_lost} = error, _conn}
        when mode == "bridge" and attempts < 2 ->
          PortClient.close(ref)

          if System.monotonic_time(:millisecond) < deadline do
            hello = %{
              hello
              | client_nonce: Base.encode16(:crypto.strong_rand_bytes(32), case: :lower)
            }

            open_until(mode, args, hello, secret, deadline, attempts + 1, pin)
          else
            {:error, error}
          end

        {:error, error, _conn} ->
          PortClient.close(ref)
          {:error, error}
      end
    end
  end

  defp helper_path(nil, _timeout), do: artifact()
  defp helper_path(pin, timeout), do: Artifacts.retained_executable(pin, timeout)

  defp remaining(deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :transport, :reconcile)}
    end
  end

  def admin(mode, data, timeout \\ 5000) do
    deadline = System.monotonic_time(:millisecond) + timeout

    case admin_at(mode, data, deadline, nil) do
      {:error, %Error{code: :compatible_helper_required, detail: %{"artifact" => pin}}}
      when mode == "forget" and is_map(pin) ->
        admin_at(mode, data, deadline, pin)

      result ->
        result
    end
  end

  defp admin_at(mode, data, deadline, pin) do
    with {:ok, timeout} <- remaining(deadline),
         {:ok, path} <- helper_path(pin, timeout),
         {:ok, _} <- remaining(deadline),
         {:ok, ref} <- PortClient.connect(self(), %{path: path, args: [mode]}) do
      try do
        with {:ok, remaining} <- remaining(deadline) do
          case request(%{ref: ref, request: 0, epoch: 0}, :hello, data, remaining) do
            {:ok, value, _frames, _} -> {:ok, value}
            {:error, error, _} -> {:error, error}
          end
        end
      after
        PortClient.close(ref)
      end
    end
  end

  def close(nil), do: :ok
  def close(%{ref: ref}), do: PortClient.close(ref)

  defp handshake(conn, hello, secret, deadline) do
    with {:ok, timeout} <- remaining(deadline),
         {:ok, value, frames, conn} <- request(conn, :hello, hello, timeout) do
      case frames do
        [%{kind: :attached, epoch: epoch}] when is_nil(secret) and epoch > 0 ->
          {:ok, value["state_summary"], %{conn | epoch: epoch}}

        [%{kind: :challenge}] when is_binary(secret) ->
          with {:ok, nonce} <- Base.decode16(value["server_nonce"] || "", case: :lower),
               true <- byte_size(nonce) == 32,
               {:ok, server_proof} <- Base.decode16(value["server_proof"] || "", case: :lower),
               true <- byte_size(server_proof) == 32,
               true <- value["major"] == 1 and value["minor"] == 0 do
            transcript = Wire.transcript(hello, nonce)
            expected = Wire.proof(secret, :server, transcript)

            if :crypto.hash_equals(expected, server_proof) do
              proof =
                Wire.proof(secret, :client, transcript)
                |> Base.encode16(case: :lower)

              case remaining(deadline) do
                {:ok, timeout} ->
                  authenticate(conn, proof, timeout)

                {:error, error} ->
                  {:error, error, conn}
              end
            else
              {:error, Error.new(:auth_failed, :attach), conn}
            end
          else
            _ -> {:error, Error.new(:auth_failed, :attach), conn}
          end

        _ ->
          {:error, Error.new(:protocol_mismatch, :attach), conn}
      end
    else
      {:error, error} -> {:error, error, conn}
      {:error, _, _} = error -> error
    end
  end

  defp authenticate(conn, proof, timeout) do
    case request(conn, :auth, %{client_proof: proof, role: "controller"}, timeout) do
      {:ok, attached, [%{kind: :attached, epoch: epoch}], conn} when epoch > 0 ->
        {:ok, attached["state_summary"], %{conn | epoch: epoch}}

      {:error, error, conn} ->
        {:error, error, conn}

      _ ->
        {:error, Error.new(:auth_failed, :attach), conn}
    end
  end

  def request(conn, kind, payload, timeout, event_target \\ nil)

  def request(%{maintenance_only: true} = conn, kind, _, _, _)
      when kind not in [:snapshot, :ping, :credit, :ack, :event_ack, :kill] do
    {:error, Error.new(:unsupported_capability, :request, :never, %{reason: :maintenance_only}),
     conn}
  end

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
            forward_event(
              event_target,
              ref,
              epoch,
              mark_event(event, Map.get(conn, :maintenance_only, false))
            )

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
          when kind in [:challenge, :attached] and conn.epoch == 0 ->
            {:ok, result, Enum.reverse([f | frames]), conn}

          {:ok, %{request: ^req, epoch: epoch, kind: kind, payload: result} = f}
          when epoch == conn.epoch and kind in [:snapshot_reply, :pong] ->
            result =
              mark_snapshot(
                result,
                kind == :snapshot_reply and Map.get(conn, :maintenance_only, false)
              )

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

  defp mark_snapshot(snapshot, true) when is_map(snapshot),
    do: Map.put(snapshot, "maintenance_only", true)

  defp mark_snapshot(snapshot, _), do: snapshot

  defp mark_event(%{"snapshot" => snapshot} = event, true) when is_map(snapshot),
    do: Map.put(event, "snapshot", mark_snapshot(snapshot, true))

  defp mark_event(event, _), do: event

  defp forward_event({owner, generation}, _ref, epoch, event),
    do: send(owner, {:io_event, self(), generation, epoch, event})

  defp forward_event(nil, ref, epoch, event),
    do: send(self(), {:sub_native_event, ref, epoch, event})
end
