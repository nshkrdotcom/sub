defmodule SubInd.Transport do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [SubCore, SubCore.Context, SubInd.Contract, SubInd.Core],
    exports: [Adapter, Agent]

  alias SubCore.Contract.Error
  alias SubCore.Wire
  defdelegate channel(c), to: Wire
  defdelegate event(conn, frame), to: Wire

  defp remaining(deadline) do
    case SubCore.Deadline.remaining(deadline, System.monotonic_time(:millisecond)) do
      {:ok, n} -> {:ok, n}
      :expired -> {:error, :timeout}
    end
  end

  def close(nil), do: :ok
  def close(%{transport: adapter} = conn), do: adapter.close(conn)
  def normalize(%{transport: adapter} = conn, message), do: adapter.normalize(conn, message)
  def rearm(%{transport: adapter} = conn), do: adapter.rearm(conn)

  def enqueue(conn, kind, payload, deadline, trace) do
    context = SubCore.Context.new(trace)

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

  def send_frame(%{transport: adapter} = conn, frame, deadline) do
    # The port path obeys the same pre-send absolute deadline as TLS/TCP.
    with {:ok, left} <- remaining(deadline), do: adapter.send_frame(conn, frame, left)
  end

  # Handshake receives only this endpoint and its controller. Other queued
  # commands remain with Connection until attachment has settled.
  def receive_frame(%{port: port, controller: controller} = conn, deadline) do
    with {:ok, left} <- remaining(deadline) do
      receive do
        {^port, _} = message ->
          handshake_event(conn, message, deadline)

        {tag, ^port, _} = message when tag in [:tcp, :ssl, :tcp_error, :ssl_error, :EXIT] ->
          handshake_event(conn, message, deadline)

        {tag, ^port} = message when tag in [:tcp_closed, :ssl_closed] ->
          handshake_event(conn, message, deadline)

        {:EXIT, ^controller, _} ->
          exit(:shutdown)
      after
        left -> {:error, :timeout}
      end
    end
  end

  defp handshake_event(conn, message, deadline) do
    case normalize(conn, message) do
      {:data, frame} -> {:ok, frame}
      {:closed, reason} -> {:error, reason}
      :ignore -> receive_frame(conn, deadline)
    end
  end

  # Qualification can hold the real owner before receiving a reply. Compiled
  # out of normal builds; the callback remains scoped to that exact process.
  if Application.compile_env(:sub_ind, :transport_reply_loss_test_hook, false) do
    def before_receive(conn, kind, deadline) do
      case :persistent_term.get({__MODULE__, self()}, nil) do
        nil -> :ok
        observer -> observer.(conn, kind, deadline)
      end
    end
  else
    def before_receive(_, _, _), do: :ok
  end

  def handshake_request(conn, kind, payload, deadline, trace) do
    case enqueue(conn, kind, payload, deadline, trace) do
      {:ok, sent} -> handshake_response(sent, kind, deadline)
      {:error, e} -> {:error, e, conn}
    end
  end

  defp handshake_response(conn, kind, deadline) do
    with {:ok, raw} <- receive_frame(conn, deadline),
         {:ok, frame} <- Wire.decode(raw) do
      handshake_frame(conn, kind, deadline, frame)
    else
      {:error, :timeout} -> failure(conn, :timeout)
      _ -> failure(conn, :protocol_mismatch)
    end
  end

  defp handshake_frame(conn, kind, deadline, frame) do
    case frame do
      %{kind: :event} when conn.adapter == :tls and conn.request == 3 and kind == :snapshot ->
        with {:ok, value, next} <- event(conn, frame),
             :ok <- rearm(next) do
          handshake_response(Map.put(next, :initial_event, value), kind, deadline)
        else
          _ -> failure(conn, :protocol_mismatch)
        end

      _ ->
        handshake_reply(conn, kind, frame)
    end
  end

  defp handshake_reply(conn, kind, frame) do
    case Wire.response(conn, kind, frame) do
      {:ok, value, frames, next} ->
        case rearm(next) do
          :ok -> {:ok, value, frames, next}
          _ -> failure(conn, :guardian_lost)
        end

      error ->
        error
    end
  end

  defp failure(conn, code),
    do: {:error, Error.new(code, :transport, :reconcile), conn}
end
