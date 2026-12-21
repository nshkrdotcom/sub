defmodule Sub.Transport do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract, Sub.Wire, Sub.NativeCommand], exports: []
  alias Sub.Contract.Error
  alias Sub.Transport.Artifacts
  alias Sub.Wire
  defdelegate artifact(), to: Artifacts, as: :executable
  defdelegate probe(), to: Artifacts
  defdelegate vm_identity(controller), to: Artifacts
  defdelegate target(), to: Artifacts
  defdelegate channel(c), to: Wire

  defdelegate binding_for(namespace, access), to: Artifacts
  defdelegate manage(namespace, action), to: Sub.Transport.Management

  defdelegate independent_generation(path, namespace),
    to: Sub.Transport.Independent,
    as: :generation

  defdelegate retire_independent_namespace(path, incarnation),
    to: Sub.Transport.Independent,
    as: :retire

  defdelegate prepare_independent(anchor, timeout), to: Sub.Transport.Independent, as: :prepare

  defdelegate connect_independent(anchor, takeover, timeout, controller),
    to: Sub.Transport.Independent,
    as: :connect

  # Keep the Port.open link: controller -> executor -> port is the custody
  # chain. The executor traps exits to distinguish port failure from controller
  # death; a hard-killed executor must still close its linked port.
  def open_port(path, args, controller) do
    platform_options =
      if match?({:win32, _}, :os.type()),
        do: [:eof, :overlapped_io],
        else: [:exit_status]

    port =
      Port.open(
        {:spawn_executable, String.to_charlist(path)},
        platform_options ++
          [
            :binary,
            {:packet, 4},
            :use_stdio,
            :hide,
            args: Enum.map(args, &String.to_charlist/1)
          ]
      )

    {:ok,
     %{
       port: port,
       adapter: :port,
       controller: controller,
       request: 0,
       epoch: 0,
       event_pending: nil
     }}
  rescue
    _ -> {:error, Error.new(:artifact_missing, :transport)}
  end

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

  def open(hello, timeout, controller) do
    deadline = System.monotonic_time(:millisecond) + timeout

    with {:ok, path, identity} <- Artifacts.direct(controller, deadline),
         {:ok, _} <- remaining(deadline),
         :ok <- alive(controller),
         args = [
           "direct",
           hello.namespace_id,
           hello.session_id,
           hello.incarnation,
           System.pid(),
           identity
         ],
         {:ok, conn} <- open_port(path, args, controller) do
      case handshake(conn, hello, deadline) do
        {:ok, snapshot, attached} ->
          {:ok, snapshot, attached}

        {:error, error, conn} ->
          close(conn)
          {:error, error}
      end
    end
  end

  defp alive(controller) do
    if Process.alive?(controller), do: :ok, else: exit(:shutdown)
  end

  defp remaining(deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :transport, :reconcile)}
    end
  end

  def close(nil), do: :ok

  def close(%{adapter: :socket, port: socket}), do: :gen_tcp.close(socket)

  def close(%{port: port}) do
    Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp handshake(conn, hello, deadline) do
    with :ok <- alive(conn.controller),
         {:ok, timeout} <- remaining(deadline),
         {:ok, value, [%{kind: :attached, epoch: 1}], conn} <-
           request(conn, :hello, hello, timeout, nil) do
      {:ok, value["state_summary"], %{conn | epoch: 1}}
    else
      {:error, error} -> {:error, error, conn}
      {:error, _, _} = error -> error
      _ -> mismatch(conn)
    end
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

  def request(conn, kind, payload, timeout, event_target \\ nil) do
    deadline = System.monotonic_time(:millisecond) + timeout
    req = conn.request + 1
    conn = %{conn | request: req}

    with {:ok, frame} <- Wire.encode(kind, req, conn.epoch, payload),
         true <-
           kind != :event_ack or
             (is_integer(conn.event_pending) and payload[:event_seq] == conn.event_pending),
         {:ok, _} <- remaining(deadline),
         :ok <- send_frame(conn, frame, deadline) do
      conn = if kind == :event_ack, do: %{conn | event_pending: nil}, else: conn
      receive_response(conn, kind, deadline, [], event_target)
    else
      false -> mismatch(conn)
      {:error, :busy} -> {:error, Error.new(:busy, :transport, :safe), conn}
      {:error, :closed} -> down(conn, :closed)
      {:error, %Error{} = e} -> {:error, e, conn}
      _ -> {:error, Error.new(:invalid_spec, :transport), conn}
    end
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

  def rearm(%{adapter: :socket, port: socket}), do: :inet.setopts(socket, active: :once)
  def rearm(_), do: :ok

  def receive_frame(conn, deadline), do: receive_frame(conn, deadline, nil)

  defp receive_frame(conn, deadline, generation) do
    %{port: port, controller: controller, adapter: adapter} = conn

    with {:ok, left} <- remaining(deadline) do
      receive do
        {:run, token, {:request, ^generation, kind, payload}, until}
        when not is_nil(generation) and kind in [:cancel, :kill] ->
          {:stop, token, kind, payload, until}

        {^port, {:data, frame}} when adapter == :port ->
          {:ok, frame}

        {:tcp, ^port, frame} when adapter == :socket ->
          case rearm(conn) do
            :ok -> {:ok, frame}
            _ -> {:error, :closed}
          end

        {:tcp_closed, ^port} when adapter == :socket ->
          {:error, :closed}

        {:tcp_error, ^port, _} when adapter == :socket ->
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
  if Application.compile_env(:sub, :transport_reply_loss_test_hook, false) do
    defp before_receive(conn, kind, deadline) do
      case :persistent_term.get({__MODULE__, self()}, nil) do
        nil -> :ok
        observer -> observer.(conn, kind, deadline)
      end
    end
  else
    defp before_receive(_, _, _), do: :ok
  end

  defp receive_response(conn, kind, deadline, frames, target) do
    before_receive(conn, kind, deadline)
    # Test absolute deadline before every receive, including queued events.
    generation = if target && not Map.has_key?(conn, :stop), do: elem(target, 1)

    case receive_frame(conn, deadline, generation) do
      {:stop, token, control, payload, until} ->
        # The earlier request retains its number until its full response has
        # been validated. The next frame uses a distinct monotonically increasing ID.
        result =
          with {:ok, frame} <- Wire.encode(control, conn.request + 1, conn.epoch, payload),
               {:ok, _} <- remaining(until),
               do: send_frame(conn, frame, min(until, deadline))

        conn = Map.put(conn, :stop, {token, control, result, deadline})

        if result == {:error, :closed},
          do: down(conn, :closed),
          else: receive_response(conn, kind, deadline, frames, target)

      {:ok, frame} ->
        case Wire.decode(frame) do
          {:ok, %{kind: :event} = decoded} ->
            with {owner, generation} <- target,
                 {:ok, value, conn} <- event(conn, decoded) do
              send(owner, {:io_event, self(), generation, conn.epoch, value})
              receive_response(conn, kind, deadline, frames, target)
            else
              _ -> mismatch(conn)
            end

          {:ok, %{request: 0, epoch: epoch, kind: channel_kind} = f}
          when kind == :credit and epoch == conn.epoch and frames == [] and
                 channel_kind in [:output, :gap, :stream_end] ->
            receive_response(conn, kind, deadline, [f], target)

          {:ok, f} ->
            response(conn, kind, frames, f)

          _ ->
            mismatch(conn)
        end

      {:error, %Error{} = error} ->
        {:error, error, conn}

      {:error, reason} ->
        down(conn, reason)
    end
  end

  def stop_response(conn, kind, :ok, deadline, target) do
    receive_response(%{conn | request: conn.request + 1}, kind, deadline, [], target)
  end

  def stop_response(conn, _, {:error, :busy}, _, _),
    do: {:error, Error.new(:busy, :transport, :safe), conn}

  def stop_response(conn, _, _, _, _),
    do: {:error, Error.new(:timeout, :request, :safe), conn}

  # Never skip an unexpected kind, epoch or request ID to reach a later reply.
  defp response(conn, kind, frames, %{request: req, epoch: epoch} = f)
       when req == conn.request do
    case {kind, f.kind, f.payload} do
      {:hello, :attached, value} when epoch == 1 and frames == [] and is_map(value) ->
        {:ok, value, [f], conn}

      {:snapshot, :snapshot_reply, value} when epoch == conn.epoch and is_map(value) ->
        {:ok, value, [f], conn}

      {:ping, :pong, value} when epoch == conn.epoch ->
        {:ok, value, [f], conn}

      {_, :reply, %{"status" => "error", "error" => error}}
      when epoch == conn.epoch and frames == [] and is_map(error) ->
        {:error, Error.from_wire(error), conn}

      {_, :error, error} when epoch == conn.epoch and frames == [] and is_map(error) ->
        {:error, Error.from_wire(error), conn}

      {kind, :reply, %{"status" => "ok", "result" => value}}
      when kind not in [:hello, :snapshot, :ping] and epoch == conn.epoch and is_map(value) and
             (kind != :credit or length(frames) == 1) ->
        {:ok, value, frames ++ [f], conn}

      _ ->
        mismatch(conn)
    end
  end

  defp response(conn, _, _, _), do: mismatch(conn)
  defp mismatch(conn), do: {:error, Error.new(:protocol_mismatch, :transport, :reconcile), conn}

  defp down(conn, reason) do
    detail = if is_integer(reason), do: %{exit_status: reason}, else: %{reason: reason}
    {:error, Error.new(:guardian_lost, :transport, :reconcile, detail), conn}
  end
end
