defmodule SubInd.Runtime.Connection do
  @moduledoc false
  use GenServer
  alias SubCore.Contract.Error
  alias SubCore.{Deadline, Wire}
  alias SubInd.Runtime.Ledger
  alias SubInd.Transport

  def start_link(owner, grant, config),
    do: GenServer.start_link(__MODULE__, {owner, grant, config})

  def activate(pid, grant), do: GenServer.call(pid, {:activate, grant})

  @impl true
  def init({owner, grant, config}) do
    Process.flag(:trap_exit, true)

    {:ok,
     %{
       owner: owner,
       monitor: Process.monitor(owner),
       grant: grant,
       config: config,
       active?: false,
       conn: nil,
       generation: nil,
       pending: []
     }}
  end

  @impl true
  def handle_call({:activate, grant}, {owner, _}, %{owner: owner, grant: grant} = s) do
    if Process.alive?(owner) and
         Ledger.activated?(owner, grant, self()) == true,
       do: {:reply, :ok, %{s | active?: true}},
       else: {:reply, {:error, :invalid_activation}, s}
  end

  def handle_call(_, _, s), do: {:reply, {:error, :invalid_activation}, s}

  @impl true
  def handle_info({:DOWN, ref, :process, owner, _}, %{monitor: ref, owner: owner} = s),
    do: {:stop, :normal, s}

  def handle_info({:EXIT, owner, _}, %{owner: owner} = s), do: {:stop, :normal, s}

  def handle_info({:run, token, {:connect, generation, claim}, at, _}, %{active?: true} = s) do
    # No resource may be opened after the local actor dies. Attach itself is a
    # bounded handshake; all subsequent work is handled one message at a time.
    case {Process.alive?(s.owner) and Process.alive?(claim.endpoint),
          Deadline.watchdog(at, now())} do
      {true, {:ok, progress}} ->
        s = disconnect(s, :guardian_lost)
        result = Transport.connect_independent(s.config.anchor, claim, at, progress, s.owner)

        connected(s, token, generation, result)

      _ ->
        complete(s, token, {:error, local_timeout()}, :disconnected)
        {:noreply, s}
    end
  end

  def handle_info(
        {:run, token, {:request, generation, kind, payload}, at, trace},
        %{active?: true, generation: generation, conn: conn} = s
      )
      when not is_nil(conn) do
    allowed =
      s.pending == [] or
        (length(s.pending) == 1 and kind in [:cancel, :kill] and
           elem(hd(s.pending), 1) not in [:cancel, :kill])

    cond do
      not Process.alive?(s.owner) ->
        {:stop, :normal, s}

      not allowed ->
        complete(
          s,
          token,
          {:error, Error.new(:busy, :transport, :safe, %{effect: :not_applied})},
          :connected
        )

        {:noreply, s}

      true ->
        case Deadline.watchdog(at, now()) do
          :expired ->
            complete(s, token, {:error, local_timeout()}, :connected)
            {:noreply, s}

          {:ok, progress} ->
            enqueue(s, token, {kind, payload}, at, trace, progress)
        end
    end
  end

  def handle_info({:run, token, _, _, _}, s) do
    complete(s, token, {:error, Error.new(:guardian_lost, :transport, :reconcile)}, :disconnected)
    {:noreply, s}
  end

  def handle_info({:close, generation}, %{generation: generation} = s),
    do: {:noreply, disconnect(s, :guardian_lost)}

  def handle_info({:close, _}, s), do: {:noreply, s}

  def handle_info({:wire_expired, token}, s) do
    if List.keymember?(s.pending, token, 0),
      do: {:noreply, disconnect(s, :timeout)},
      else: {:noreply, s}
  end

  def handle_info({tag, socket, raw}, %{conn: %{port: socket, adapter: adapter}} = s)
      when {tag, adapter} in [{:tcp, :socket}, {:ssl, :tls}], do: packet(s, raw)

  def handle_info({port, {:data, raw}}, %{conn: %{port: port, adapter: :port}} = s),
    do: packet(s, raw)

  def handle_info({tag, socket}, %{conn: %{port: socket}} = s)
      when tag in [:tcp_closed, :ssl_closed], do: {:noreply, disconnect(s, :guardian_lost)}

  def handle_info({tag, socket, _}, %{conn: %{port: socket}} = s)
      when tag in [:tcp_error, :ssl_error], do: {:noreply, disconnect(s, :guardian_lost)}

  def handle_info({port, _}, %{conn: %{port: port}} = s),
    do: {:noreply, disconnect(s, :guardian_lost)}

  def handle_info({:EXIT, port, _}, %{conn: %{port: port}} = s),
    do: {:noreply, disconnect(s, :guardian_lost)}

  # Old ports, sockets, timer tokens and generations have no authority.
  def handle_info(_, s), do: {:noreply, s}

  defp connected(s, token, generation, result) do
    case result do
      {:ok, snapshot, conn} ->
        send(s.owner, {:io_completed, self(), token, {:ok, snapshot, conn.epoch}, :connected})
        {initial, conn} = Map.pop(conn, :initial_event)
        if initial, do: send(s.owner, {:io_event, self(), generation, conn.epoch, initial})
        {:noreply, %{s | conn: conn, generation: generation}}

      {:error, error} ->
        complete(s, token, {:error, error}, :disconnected)
        {:noreply, s}
    end
  end

  defp enqueue(s, token, {kind, payload}, at, trace, progress) do
    case Transport.enqueue(s.conn, kind, payload, at, trace) do
      {:ok, sent} ->
        timer =
          Process.send_after(self(), {:wire_expired, token}, max(0, progress - now()))

        next = %{s | conn: sent, pending: s.pending ++ [{token, kind, sent, timer}]}
        send(s.owner, {:io_submitted, self(), token})
        Transport.before_receive(sent, kind, progress)
        {:noreply, next}

      {:error, %{detail: %{effect: :not_applied}} = error} ->
        complete(s, token, {:error, error}, :connected)
        {:noreply, s}

      {:error, error} ->
        send(s.owner, {:io_submitted, self(), token})
        complete(s, token, {:error, error}, :disconnected)
        {:noreply, disconnect(s, :guardian_lost)}
    end
  end

  defp packet(s, raw) do
    case Wire.decode(raw) do
      {:ok, %{kind: :event} = frame} ->
        event(s, frame)

      {:ok, frame} ->
        reply(s, frame)

      _ ->
        {:noreply, disconnect(s, :protocol_mismatch)}
    end
  end

  defp event(s, frame) do
    case Transport.event(s.conn, frame) do
      {:ok, value, conn} ->
        next = %{s | conn: conn}
        send(s.owner, {:io_event, self(), s.generation, conn.epoch, value})

        case Transport.rearm(conn) do
          :ok ->
            before_reply(next)
            {:noreply, next}

          _ ->
            {:noreply, disconnect(next, :guardian_lost)}
        end

      _ ->
        {:noreply, disconnect(s, :protocol_mismatch)}
    end
  end

  defp reply(%{pending: [{token, kind, sent, timer} | rest]} = s, frame) do
    case Wire.response(sent, kind, frame) do
      {:error, %{code: code}, _}
      when code in [:protocol_mismatch, :guardian_lost, :stale_attachment] ->
        {:noreply, disconnect(s, code)}

      result ->
        Process.cancel_timer(timer)
        next = %{s | pending: rest}

        value =
          case result do
            {:ok, value, frames, _} -> {:ok, value, frames}
            {:error, error, _} -> {:error, error}
          end

        # Preserve validated evidence at its current epoch. Failure to open
        # the next receive window is a later fact, ordered after this receipt.
        complete(next, token, value, :connected)

        case Transport.rearm(s.conn) do
          :ok -> {:noreply, next}
          _ -> {:noreply, disconnect(next, :guardian_lost)}
        end
    end
  end

  defp reply(s, _), do: {:noreply, disconnect(s, :protocol_mismatch)}

  defp before_reply(%{pending: [{_, kind, sent, timer} | _]}) do
    Transport.before_receive(sent, kind, now() + (Process.read_timer(timer) || 0))
  end

  defp before_reply(_), do: :ok

  defp complete(s, token, result, link),
    do: send(s.owner, {:io_completed, self(), token, result, link})

  defp disconnect(s, code) do
    if s.conn do
      :telemetry.execute([:sub_ind, :native, :failure], %{count: 1}, %{
        stage: :transport,
        outcome: code,
        transport: s.conn.adapter,
        operation:
          case s.pending do
            [{_, kind, _, _} | _] -> kind
            [] -> :idle
          end,
        lifetime: :independent
      })
    end

    Transport.close(s.conn)
    public = if code == :guardian_lost, do: :unreachable, else: code

    for {token, _, _, timer} <- s.pending do
      Process.cancel_timer(timer)
      complete(s, token, {:error, Error.new(public, :transport, :reconcile)}, :disconnected)
    end

    if s.conn && s.pending == [], do: send(s.owner, {:io_down, self(), s.generation})
    %{s | conn: nil, generation: nil, pending: []}
  end

  defp local_timeout, do: Error.new(:timeout, :transport, :safe, %{effect: :not_applied})
  defp now, do: System.monotonic_time(:millisecond)
  @impl true
  def terminate(_, s), do: Transport.close(s.conn)
end
