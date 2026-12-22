defmodule SubInd.Transport do
  @moduledoc false
  # SSL is explicitly started by the remote host application.
  @compile {:no_warn_undefined, :ssl}
  use Boundary,
    type: :strict,
    deps: [SubCore.Artifact, SubCore, SubInd.Contract, SubCore.NativeCommand],
    exports: []

  alias SubCore.Contract.Error
  alias SubInd.Transport.Artifacts
  alias SubCore.Wire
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

  defdelegate prepare_independent(anchor, timeout), to: SubInd.Transport.Independent, as: :prepare

  def connect_independent(anchor, %{client: %{route: route}} = claim, timeout, controller)
      when route != :local, do: SubInd.Transport.Agent.attach(anchor, claim, timeout, controller)

  defdelegate connect_independent(anchor, takeover, timeout, controller),
    to: SubInd.Transport.Independent,
    as: :connect

  # AF_UNIX stream using OTP's bounded packet-4 receive window. Only the
  # linked executor controls the socket. No auxiliary relay on Linux.
  def open_socket(endpoint, timeout, controller) do
    opts = [
      :binary,
      {:packet, 4},
      {:packet_size, 262_144},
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
    case deadline - System.monotonic_time(:millisecond) do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :transport, :reconcile)}
    end
  end

  def close(%{adapter: :tls, port: s}), do: :ssl.close(s, 0)
  def close(nil), do: :ok

  def close(%{adapter: :socket, port: socket}), do: :gen_tcp.close(socket)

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

  def request(conn, kind, payload, timeout, event_target \\ nil, trace \\ nil, send_until \\ nil) do
    deadline = System.monotonic_time(:millisecond) + timeout
    req = conn.request + 1
    original = conn
    conn = Map.merge(conn, %{request: req, context: SubCore.NativeCommand.context(trace)})

    with {:ok, frame} <- Wire.encode(kind, req, conn.epoch, payload, conn.context),
         true <-
           kind != :event_ack or
             (is_integer(conn.event_pending) and payload[:event_seq] == conn.event_pending),
         until = min(send_until || deadline, deadline),
         {:ok, _} <- remaining(until),
         :ok <- send_frame(conn, frame, until) do
      conn = if kind == :event_ack, do: %{conn | event_pending: nil}, else: conn
      receive_response(conn, kind, deadline, event_target)
    else
      false -> mismatch(conn)
      {:error, :busy} -> {:error, Error.new(:busy, :transport, :safe), original}
      {:error, :closed} -> down(conn, :closed)
      {:error, %Error{} = e} -> {:error, e, conn}
      _ -> {:error, Error.new(:invalid_spec, :transport), original}
    end
  end

  def send_frame(%{adapter: :tls, port: s}, frame, deadline) do
    with {:ok, left} <- remaining(deadline),
         :ok <- :ssl.setopts(s, send_timeout: left),
         :ok <- :ssl.send(s, frame),
         do: :ok,
         else: (_ -> {:error, :closed})
  end

  def send_frame(%{adapter: :socket, port: socket}, frame, deadline) do
    with {:ok, left} <- remaining(deadline),
         :ok <- :inet.setopts(socket, send_timeout: left),
         :ok <- :gen_tcp.send(socket, frame) do
      :ok
    else
      # TCP send errors may follow partial progress. Close rather than
      # classify them as provably unaccepted.
      _ -> {:error, :closed}
    end
  end

  def send_frame(%{port: port}, frame, _deadline) do
    if Port.command(port, frame, [:nosuspend]), do: :ok, else: {:error, :busy}
  rescue
    ArgumentError -> {:error, :closed}
  end

  def rearm(%{adapter: :tls, port: s}), do: :ssl.setopts(s, active: :once)
  def rearm(%{adapter: :socket, port: socket}), do: :inet.setopts(socket, active: :once)
  def rearm(_), do: :ok

  def receive_frame(conn, deadline), do: receive_frame(conn, deadline, nil)

  defp receive_frame(conn, deadline, generation) do
    %{port: port, controller: controller, adapter: adapter} = conn

    with {:ok, left} <- remaining(deadline) do
      receive do
        {:run, token, {:request, ^generation, kind, payload}, until, trace}
        when not is_nil(generation) and kind in [:cancel, :kill] ->
          {:stop, token, kind, payload, until, trace}

        {^port, {:data, frame}} when adapter == :port ->
          {:ok, frame}

        {tag, ^port, frame} when {tag, adapter} in [{:tcp, :socket}, {:ssl, :tls}] ->
          case rearm(conn) do
            :ok -> {:ok, frame}
            _ -> {:error, :closed}
          end

        {tag, ^port} when tag in [:tcp_closed, :ssl_closed] ->
          {:error, :closed}

        {tag, ^port, _} when tag in [:tcp_error, :ssl_error] ->
          {:error, :closed}

        {^port, {:exit_status, status}} ->
          {:error, status}

        {^port, :eof} ->
          {:error, :stdout_eof}

        {:EXIT, ^port, _} ->
          {:error, :closed}

        {:EXIT, ^controller, _} ->
          exit(:shutdown)
      after
        left -> {:error, Error.new(:timeout, :transport, :reconcile)}
      end
    end
  end

  # Qualification can park the actual executor before it receives a native
  # reply. The hook is process-scoped and is compiled out of non-test builds.
  if Application.compile_env(:sub_ind, :transport_reply_loss_test_hook, false) do
    defp before_receive(conn, kind, deadline) do
      case :persistent_term.get({__MODULE__, self()}, nil) do
        nil -> :ok
        observer -> observer.(conn, kind, deadline)
      end
    end
  else
    defp before_receive(_, _, _), do: :ok
  end

  defp receive_response(conn, kind, deadline, target) do
    before_receive(conn, kind, deadline)
    # Test absolute deadline before every receive, including queued events.
    generation = if target && not Map.has_key?(conn, :stop), do: elem(target, 1)

    case receive_frame(conn, deadline, generation) do
      {:stop, token, control, payload, until, trace} ->
        # The earlier request retains its number until its full response has
        # been validated. The next frame uses a distinct monotonically increasing ID.
        stop_context = SubCore.NativeCommand.context(trace)

        result =
          with {:ok, frame} <-
                 Wire.encode(control, conn.request + 1, conn.epoch, payload, stop_context),
               {:ok, _} <- remaining(until),
               do: send_frame(conn, frame, min(until, deadline))

        conn =
          Map.put(
            conn,
            :stop,
            {token, control, if(result == :ok, do: {:sent, stop_context}, else: result), deadline}
          )

        if result == {:error, :closed},
          do: down(conn, :closed),
          else: receive_response(conn, kind, deadline, target)

      {:ok, frame} ->
        case Wire.decode(frame) do
          # On a recovered TLS stream the guardian can publish its one
          # outstanding event before SNAPSHOT 3. Deliver after installing
          # the new generation. Only the session may acknowledge it.
          {:ok, %{kind: :event} = decoded}
          when is_nil(target) and conn.adapter == :tls and conn.request == 3 and kind == :snapshot ->
            case event(conn, decoded) do
              {:ok, value, next} ->
                receive_response(Map.put(next, :initial_event, value), kind, deadline, target)

              _ ->
                mismatch(conn)
            end

          {:ok, %{kind: :event} = decoded} ->
            with {owner, generation} <- target,
                 {:ok, value, conn} <- event(conn, decoded) do
              send(owner, {:io_event, self(), generation, conn.epoch, value})
              receive_response(conn, kind, deadline, target)
            else
              _ -> mismatch(conn)
            end

          {:ok, f} ->
            Wire.response(conn, kind, f)

          _ ->
            mismatch(conn)
        end

      {:error, %Error{} = error} ->
        {:error, error, conn}

      {:error, reason} ->
        down(conn, reason)
    end
  end

  def stop_response(conn, kind, {:sent, context}, deadline, target) do
    receive_response(
      %{conn | request: conn.request + 1, context: context},
      kind,
      deadline,
      target
    )
  end

  def stop_response(conn, _, {:error, :busy}, _, _),
    do: {:error, Error.new(:busy, :transport, :safe), conn}

  def stop_response(conn, _, _, _, _),
    do: {:error, Error.new(:timeout, :request, :safe), conn}

  defp mismatch(conn), do: {:error, Error.new(:protocol_mismatch, :transport, :reconcile), conn}

  defp down(conn, reason) do
    detail = if is_integer(reason), do: %{exit_status: reason}, else: %{reason: reason}
    {:error, Error.new(:guardian_lost, :transport, :reconcile, detail), conn}
  end
end
