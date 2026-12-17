defmodule Sub.Transport do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract, Sub.Wire], exports: []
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
      {:ok, %{kind: :event, request: 0, epoch: ^epoch, payload: value}} -> {:ok, value}
      _ -> :error
    end
  end

  def open(mode, args, hello, secret, timeout) do
    with {:ok, path} <- artifact(),
         {:ok, ref} <- PortClient.connect(self(), %{path: path, args: [mode | args]}) do
      conn = %{ref: ref, request: 0, epoch: 0}

      case handshake(conn, hello, secret, timeout) do
        {:ok, _snapshot, _conn} = ok ->
          ok

        {:error, error, _conn} ->
          PortClient.close(ref)
          {:error, error}
      end
    end
  end

  def admin(mode, data, timeout \\ 5000) do
    with {:ok, path} <- artifact(),
         {:ok, ref} <- PortClient.connect(self(), %{path: path, args: [mode]}) do
      try do
        case request(%{ref: ref, request: 0, epoch: 0}, :hello, data, timeout) do
          {:ok, value, _frames, _} -> {:ok, value}
          {:error, error, _} -> {:error, error}
        end
      after
        PortClient.close(ref)
      end
    end
  end

  def close(nil), do: :ok
  def close(%{ref: ref}), do: PortClient.close(ref)

  defp handshake(conn, hello, secret, timeout) do
    with {:ok, value, frames, conn} <- request(conn, :hello, hello, timeout) do
      case frames do
        [%{kind: :attached, epoch: epoch}] when is_nil(secret) and epoch > 0 ->
          {:ok, value["state_summary"], %{conn | epoch: epoch}}

        [%{kind: :challenge}] when is_binary(secret) ->
          with {:ok, nonce} <- Base.decode16(value["server_nonce"] || "", case: :lower),
               true <- byte_size(nonce) == 32,
               {:ok, server_proof} <- Base.decode16(value["server_proof"] || "", case: :lower),
               true <- byte_size(server_proof) == 32,
               true <- value["major"] == 1 and value["minor"] == 0 do
            transcript = transcript(hello, nonce)
            expected = :crypto.mac(:hmac, :sha256, secret, ["SP1/server", transcript])

            if :crypto.hash_equals(expected, server_proof) do
              proof =
                :crypto.mac(:hmac, :sha256, secret, ["SP1/client", transcript])
                |> Base.encode16(case: :lower)

              case request(conn, :auth, %{client_proof: proof, role: "controller"}, timeout) do
                {:ok, attached, [%{kind: :attached, epoch: epoch}], conn} when epoch > 0 ->
                  {:ok, attached["state_summary"], %{conn | epoch: epoch}}

                {:error, error, conn} ->
                  {:error, error, conn}

                _ ->
                  {:error, Error.new(:auth_failed, :attach), conn}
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
    end
  end

  defp transcript(hello, nonce) do
    fields = [:namespace_id, :session_id, :incarnation, :vm_identity, :client_nonce]

    [
      Enum.map(fields, &Base.decode16!(Map.fetch!(hello, &1), case: :lower)),
      nonce,
      <<1, 0, if(hello.takeover, do: 1, else: 0)>>
    ]
    |> IO.iodata_to_binary()
  end

  def request(conn, kind, payload, timeout, event_target \\ nil) do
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
          when kind in [:challenge, :attached] and conn.epoch == 0 ->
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

      {:transport, ^ref, {:down, _}} ->
        {:error, Error.new(:guardian_lost, :transport, :reconcile), conn}
    after
      remaining -> {:error, Error.new(:timeout, :transport, :reconcile), conn}
    end
  end

  defp forward_event({owner, generation}, _ref, epoch, event),
    do: send(owner, {:io_event, self(), generation, epoch, event})

  defp forward_event(nil, ref, epoch, event),
    do: send(self(), {:sub_native_event, ref, epoch, event})
end
