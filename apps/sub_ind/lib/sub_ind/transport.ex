defmodule SubInd.Transport do
  @moduledoc false
  # SSL is explicitly started by the remote host application.
  @compile {:no_warn_undefined, :ssl}
  use Boundary,
    type: :strict,
    deps: [SubCore.Artifact, SubCore, SubInd.Contract, SubCore.NativeCommand],
    exports: []

  alias SubCore.Contract.Error
  alias SubCore.Wire
  alias SubInd.Transport.Artifacts
  defdelegate artifact(), to: Artifacts, as: :executable
  defdelegate remote(client, cmd, opts, at), to: SubInd.Transport.Agent, as: :call
  defdelegate target(), to: Artifacts
  defdelegate channel(c), to: Wire

  defdelegate binding_for(namespace, access), to: Artifacts
  defdelegate manage(host, namespace, action, at), to: SubInd.Transport.Management

  defdelegate independent_generation(path, namespace, at),
    to: SubInd.Transport.Independent,
    as: :generation

  defdelegate retire_independent_namespace(path, incarnation, audit, op, at),
    to: SubInd.Transport.Independent,
    as: :retire

  defdelegate prepare_independent(anchor, deadline),
    to: SubInd.Transport.Independent,
    as: :prepare

  def connect_independent(anchor, %{client: %{route: route}} = claim, at, progress, controller)
      when route != :local,
      do: SubInd.Transport.Agent.attach(anchor, claim, at, progress, controller)

  defdelegate connect_independent(anchor, takeover, at, progress, controller),
    to: SubInd.Transport.Independent,
    as: :connect

  # AF_UNIX stream using OTP's bounded packet-4 receive window. Only the
  # linked executor controls the socket. No auxiliary relay on Linux.
  def open_socket(endpoint, timeout, controller) do
    opts = [
      :binary,
      {:packet, 4},
      {:packet_size, SubCore.Wire.Frame.packet_limit()},
      {:active, :once},
      {:send_timeout, timeout},
      {:send_timeout_close, true}
    ]

    case :gen_tcp.connect({:local, String.to_charlist(endpoint)}, 0, opts, timeout) do
      {:ok, socket} ->
        {:ok,
         %{
           port: socket,
           adapter: :socket,
           controller: controller,
           request: 0,
           epoch: 0,
           event_pending: nil
         }}

      {:error, _} ->
        {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  rescue
    _ -> {:error, Error.new(:unreachable, :attach, :reconcile)}
  end

  defp remaining(deadline) do
    case SubCore.Deadline.remaining(deadline, System.monotonic_time(:millisecond)) do
      {:ok, n} -> {:ok, n}
      :expired -> {:error, :timeout}
    end
  end

  def close(%{adapter: :tls, port: s}), do: :ssl.close(s, 0)
  def close(nil), do: :ok
  def close(%{adapter: :socket, port: s}), do: :gen_tcp.close(s)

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

  def send_frame(conn, frame, deadline) do
    # The port path obeys the same pre-send absolute deadline as TLS/TCP.
    with {:ok, left} <- remaining(deadline), do: send_bytes(conn, frame, left)
  end

  defp send_bytes(%{adapter: :tls, port: socket}, frame, left) do
    with :ok <- :ssl.setopts(socket, send_timeout: left),
         :ok <- :ssl.send(socket, frame),
         do: :ok,
         else: (_ -> {:error, :closed})
  end

  defp send_bytes(%{adapter: :socket, port: socket}, frame, left) do
    with :ok <- :inet.setopts(socket, send_timeout: left),
         :ok <- :gen_tcp.send(socket, frame),
         do: :ok,
         else: (_ -> {:error, :closed})
  end

  defp send_bytes(%{port: port}, frame, _) do
    if Port.command(port, frame, [:nosuspend]), do: :ok, else: {:error, :busy}
  rescue
    ArgumentError -> {:error, :closed}
  end

  def rearm(%{adapter: :tls, port: s}), do: :ssl.setopts(s, active: :once)
  def rearm(%{adapter: :socket, port: s}), do: :inet.setopts(s, active: :once)
  def rearm(_), do: :ok

  # Bounded attach handshakes only. Steady session I/O belongs to Connection.
  # The caller validates before granting the next active-once receive window.
  def receive_frame(%{port: port, controller: controller, adapter: adapter}, deadline) do
    with {:ok, left} <- remaining(deadline) do
      receive do
        {^port, {:data, frame}} when adapter == :port -> {:ok, frame}
        {tag, ^port, frame} when {tag, adapter} in [{:tcp, :socket}, {:ssl, :tls}] -> {:ok, frame}
        {tag, ^port} when tag in [:tcp_closed, :ssl_closed] -> {:error, :closed}
        {tag, ^port, _} when tag in [:tcp_error, :ssl_error] -> {:error, :closed}
        {^port, {:exit_status, status}} -> {:error, status}
        {^port, :eof} -> {:error, :stdout_eof}
        {:EXIT, ^port, _} -> {:error, :closed}
        {:EXIT, ^controller, _} -> exit(:shutdown)
      after
        left -> {:error, :timeout}
      end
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
