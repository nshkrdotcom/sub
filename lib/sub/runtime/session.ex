defmodule Sub.Runtime.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias Sub.{Core, Transport}
  alias Sub.Runtime.{Ledger, Namespace}
  alias SubCore.Contract.Error
  alias SubCore.{Slots, Wire}
  defdelegate submit(pid, table, op, timeout), to: SubCore.Slots
  @registry Sub.Runtime.Registry

  def start_link(config), do: GenServer.start_link(__MODULE__, config)

  @impl true
  def init(ticket) do
    case Namespace.start_config(ticket) do
      {:ok, config} -> initialize(config)
      :error -> :ignore
    end
  end

  defp initialize(config) do
    Process.flag(:trap_exit, true)
    handle = config.handle
    key = {handle.namespace, handle.id}
    admission = Slots.new()
    grant = make_ref()

    identity =
      Map.take(handle, [:namespace, :id, :incarnation])
      |> Map.put(:scope, config.spec.native.containment)

    with {:ok, _} <- Registry.register(@registry, key, registry_value(config, admission)),
         :ok <- Ledger.reserve(self(), grant, identity, config.spec.native.output_bytes) do
      startup_timer =
        Process.send_after(
          self(),
          :unclaimed_start,
          max(0, config.start_deadline - System.monotonic_time(:millisecond))
        )

      {:ok,
       %{
         client:
           Core.client(
             Map.put(
               config,
               :platform,
               if(match?({:win32, _}, :os.type()), do: "windows", else: "linux")
             )
           ),
         admission: admission,
         grant: grant,
         endpoint: config[:endpoint],
         launch_trace: config[:trace],
         artifact: config[:artifact],
         conn: nil,
         pending: [],
         generation: nil,
         spec_digest: config.spec_digest,
         start_deadline: config.start_deadline,
         startup_timer: startup_timer,
         startup_progress: nil,
         registry: @registry,
         product: :sub,
         calls: %{},
         watchers: %{},
         owner_ref: nil,
         subscribers: %{},
         timers: %{},
         stop?: false
       }}
    else
      {:error, %Error{} = error} ->
        # Admission refused after registration. Roll back before init returns
        # so a retry cannot find this actor during asynchronous exit cleanup.
        Registry.unregister(@registry, key)
        {:stop, error}

      {:error, {:already_registered, _}} ->
        {:stop, Error.new(:session_exists, :spawn, :safe)}
    end
  end

  defp registry_value(%{handle: h}, slots), do: {h, slots}

  defp admit(%{startup_timer: nil} = s, _from, slot, :start, _deadline) do
    Slots.release(s.admission, slot)
    {:reply, {:error, Error.new(:session_exists, :start)}, s}
  end

  defp admit(%{startup_timer: timer} = s, _from, slot, op, _deadline)
       when op != :start and not is_nil(timer) do
    Slots.release(s.admission, slot)
    {:reply, {:error, Error.new(:busy, :start, :safe)}, s}
  end

  defp admit(s, from, slot, op, deadline) do
    {s, deadline} = if op == :start, do: claim_startup(s, deadline), else: {s, deadline}
    admit_command(s, from, slot, op, deadline)
  end

  defp claim_startup(%{startup_timer: nil} = s, deadline), do: {s, deadline}

  defp claim_startup(s, deadline) do
    Process.cancel_timer(s.startup_timer)
    {%{s | startup_timer: nil}, min(deadline, s.start_deadline)}
  end

  defp admit_command(s, {caller, _} = from, slot, op, deadline) do
    {s, id} = SubCore.Session.admit(s, from, slot, op, deadline)
    transition(s, {:command, id, caller, op, deadline})
  end

  @impl true
  def handle_info({:admitted, slot, wake}, s),
    do: Slots.consume(s, slot, wake, &admit/5)

  if Application.compile_env(:sub, :transport_reply_loss_test_hook, false) do
    # Delay the entire ordered input stream from the ACK reply onward.
    # A following stop reply cannot overtake the withheld packet.
    def handle_info(:resume_input, %{held: packets} = s) do
      Enum.reduce_while(Enum.reverse(packets), {:noreply, Map.delete(s, :held)}, fn packet,
                                                                                    {:noreply, s} ->
        case handle_info(packet, s) do
          {:noreply, _} = next -> {:cont, next}
          other -> {:halt, other}
        end
      end)
    end

    def handle_info({port, {:data, _}} = packet, %{conn: %{port: port}, held: packets} = s),
      do: {:noreply, %{s | held: [packet | packets]}}

    def handle_info(
          {port, {:data, packet}} = msg,
          %{conn: %{port: port}, pending: [{_, :ack, _, _} | _]} = s
        ) do
      if observer = :persistent_term.get({Sub.Transport, self()}, nil) do
        send(observer, {:ack, self()})
        {:noreply, Map.put(s, :held, [msg])}
      else
        receive_packet(s, packet)
      end
    end
  end

  def handle_info({port, {:data, packet}}, %{conn: %{port: port}} = s),
    do: receive_packet(s, packet)

  def handle_info({port, _}, %{conn: %{port: port}} = s), do: lost(s, :guardian_lost)
  def handle_info({:EXIT, port, _}, %{conn: %{port: port}} = s), do: lost(s, :guardian_lost)

  def handle_info({:wire_expired, t}, s) do
    if List.keymember?(s.pending, t, 0), do: lost(s, :timeout), else: {:noreply, s}
  end

  def handle_info({:failed, t, e, link}, s), do: transition(s, {:completed, t, {:error, e}, link})

  # The caller can die after start_child succeeds but before sending :start.
  # No native acquisition is possible yet, so retire that reservation.
  def handle_info(:unclaimed_start, %{startup_timer: timer} = s) when not is_nil(timer) do
    :ok = Ledger.release_unstarted(self(), s.grant)
    {:stop, :normal, s}
  end

  def handle_info({:call_expired, id}, s), do: transition(s, {:expire, id, :timeout})

  def handle_info({:timeout, timer, {:client_timer, input}}, s) do
    if s.timers[input] == timer do
      transition(%{s | timers: Map.delete(s.timers, input)}, input)
    else
      {:noreply, s}
    end
  end

  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    case Map.pop(s.watchers, ref) do
      {{:caller, id}, watchers} ->
        transition(%{s | watchers: watchers}, {:expire, id, :down})

      {{:owner, token}, watchers} ->
        transition(%{s | watchers: watchers, owner_ref: nil}, {:owner_down, token})

      {{:subscriber, sub}, watchers} ->
        transition(%{s | watchers: watchers}, {:monitor_down, sub, pid})

      _ ->
        {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp receive_packet(%{conn: conn} = s, packet) do
    case Wire.decode(packet) do
      {:ok, %{kind: :event} = f} ->
        case Transport.event(conn, f) do
          {:ok, value, c} -> transition(%{s | conn: c}, {:event, s.generation, c.epoch, value})
          _ -> lost(s, :protocol_mismatch)
        end

      {:ok, f} ->
        case s.pending do
          [{token, kind, sent, timer} | rest] ->
            complete(s, f, conn, token, kind, sent, timer, rest)

          [] ->
            lost(s, :protocol_mismatch)
        end

      _ ->
        lost(s, :protocol_mismatch)
    end
  end

  defp complete(s, f, conn, token, kind, sent, timer, rest) do
    Process.cancel_timer(timer)

    case Wire.response(sent, kind, f) do
      {:ok, value, _, _} when kind == :hello ->
        transition(
          %{s | conn: %{conn | epoch: 1}, pending: rest},
          {:completed, token, {:ok, value["state_summary"]}, :connected}
        )

      {:ok, value, frames, _} ->
        transition(
          %{s | pending: rest},
          {:completed, token, {:ok, value, frames}, :connected}
        )

      {:error, %Error{code: code}, _}
      when code in [:protocol_mismatch, :guardian_lost, :stale_attachment] ->
        lost(s, code)

      {:error, e, _} ->
        transition(%{s | pending: rest}, {:completed, token, {:error, e}, :connected})
    end
  end

  defp transition(s, input) do
    facts = %{
      now: System.monotonic_time(:millisecond),
      op_id: operation_id(input),
      monitor_ref: monitor_ref(input),
      spec_digest: s.spec_digest
    }

    {client, effects} = Core.client_step(s.client, input, facts)
    s = Enum.reduce(effects, %{s | client: client}, &interpret/2)
    if s.stop?, do: {:stop, :normal, s}, else: {:noreply, s}
  end

  defp lost(s, code) do
    :telemetry.execute([:sub, :native, :failure], %{count: 1}, %{
      stage: :transport,
      outcome: code,
      transport: :port,
      lifetime: s.client.lifetime,
      operation:
        case s.pending do
          [{_, k, _, _} | _] -> k
          [] -> :idle
        end
    })

    closed = close(s)

    if s.pending == [],
      do: transition(closed, {:down, s.generation}),
      else: {:noreply, fail_pending(s, closed, Error.new(code, :transport, :reconcile))}
  end

  defp fail_pending(s, closed, error) do
    for {t, _, _, timer} <- s.pending do
      Process.cancel_timer(timer)
      send(self(), {:failed, t, error, :disconnected})
    end

    closed
  end

  defp close(s) do
    Transport.close(s.conn)
    %{s | conn: nil, pending: [], generation: nil}
  end

  defp dispatch(s, token, kind, payload, deadline) do
    call =
      pending_call(s, token)

    trace =
      case s.calls[call.id] do
        %{from: {_, {:async, _, _, ctx}}} -> ctx
        _ -> nil
      end

    trace = if kind in [:hello, :start], do: s.launch_trace, else: trace
    now = System.monotonic_time(:millisecond)

    progress =
      watchdog(s, kind, deadline, now)

    admission =
      if kind == :start, do: Ledger.engage(self(), s.grant, s.client.start_operation), else: :ok

    result =
      enqueue(s, {kind, payload, deadline, trace}, progress, admission)

    case result do
      {:ok, sent} ->
        {:ok, until} = progress

        timer =
          Process.send_after(
            self(),
            {:wire_expired, token},
            max(0, until - System.monotonic_time(:millisecond))
          )

        %{
          s
          | conn: sent,
            pending: s.pending ++ [{token, kind, sent, timer}],
            client: SubCore.Calls.submitted(s.client, token)
        }

      {:error, e} ->
        failed(s, token, kind, e)
    end
  end

  defp failed(s, token, kind, e) do
    s =
      if e.detail[:effect] == :not_applied,
        do: s,
        else: %{s | client: SubCore.Calls.submitted(s.client, token)}

    if kind in [:hello, :cancel, :kill, :event_ack] or e.code != :busy do
      next = fail_pending(s, close(s), Error.new(:guardian_lost, :transport, :reconcile))
      send(self(), {:failed, token, e, :disconnected})
      next
    else
      send(self(), {:failed, token, e, :connected})
      s
    end
  end

  defp enqueue(s, {kind, payload, deadline, trace}, progress, admission) do
    cond do
      progress == :expired or (kind == :start and not Process.alive?(s.endpoint)) ->
        {:error, Error.new(:timeout, :spawn, :safe, %{effect: :not_applied})}

      admission != :ok ->
        admission

      true ->
        Transport.enqueue(s.conn, kind, payload, deadline, trace)
    end
  end

  defp watchdog(s, kind, deadline, now) do
    if kind in [:hello, :start] and s.startup_progress do
      with {:ok, _} <- SubCore.Deadline.remaining(s.startup_progress, now),
           do: {:ok, s.startup_progress}
    else
      SubCore.Deadline.watchdog(deadline, now)
    end
  end

  defp pending_call(s, token) do
    case s.client.stop_flight do
      {call, %{token: ^token}} -> call
      _ -> s.client.active
    end
  end

  defp interpret({:io, token, :connect, deadline}, s) do
    result =
      with true <- Process.alive?(s.endpoint),
           {:ok, progress} <-
             SubCore.Deadline.watchdog(
               deadline,
               System.monotonic_time(:millisecond)
             ),
           {:ok, conn, hello} <- Transport.open(s.artifact, s.client.handle) do
        {:ok, conn, hello, progress}
      else
        {:error, error} -> {:error, error}
        _ -> {:error, Error.new(:timeout, :spawn, :safe, %{effect: :not_applied})}
      end

    case result do
      {:ok, conn, hello, progress} ->
        dispatch(
          %{s | conn: conn, generation: token, startup_progress: progress},
          token,
          :hello,
          hello,
          deadline
        )

      {:error, error} ->
        send(self(), {:failed, token, error, :disconnected})
        s
    end
  end

  defp interpret({:io, t, {:request, gen, kind, payload}, at}, %{generation: gen} = s)
       when not is_nil(gen), do: dispatch(s, t, kind, payload, at)

  defp interpret({:io, t, _, _}, s) do
    send(self(), {:failed, t, Error.new(:guardian_lost, :transport, :reconcile), :disconnected})
    s
  end

  defp interpret({:close, gen}, %{generation: gen} = s),
    do: fail_pending(s, close(s), Error.new(:guardian_lost, :transport, :reconcile))

  defp interpret({:close, _}, s), do: s

  defp interpret(:release_rejected, s) do
    :ok = Ledger.release_rejected(self(), s.grant, s.client.start_operation)
    s
  end

  defp interpret(:release_unstarted, s) do
    :ok = Ledger.release_unstarted(self(), s.grant)
    s
  end

  defp interpret({:shrink, proof}, s) do
    :ok = Ledger.shrink(self(), s.grant, proof)
    s
  end

  defp interpret(:stop, s) do
    # A successful forget must not leave a discoverable actor between replying
    # and the asynchronous Registry cleanup on process exit.
    h = s.client.handle
    Registry.unregister(@registry, {h.namespace, h.id})

    # The namespace monitor may not have observed this actor's exit yet.
    # Retire an already inactive direct slot before acknowledging forget.
    :ok = Ledger.release_terminal(self(), s.grant)

    %{s | stop?: true}
  end

  defp interpret(effect, s), do: SubCore.Session.interpret(effect, s)

  defp operation_id({:command, _, _, {:write, _, opts}, _}), do: opts[:op_id]

  defp operation_id({:command, _, _, op, _}) do
    if operation_name(op) == :start,
      do: :crypto.strong_rand_bytes(16)
  end

  defp operation_id(_), do: nil
  defp monitor_ref({:command, _, _, :monitor, _}), do: make_ref()
  defp monitor_ref(_), do: nil

  defp operation_name(t) when is_tuple(t), do: elem(t, 0)
  defp operation_name(a), do: a

  @impl true
  def format_status(status),
    do: status |> Map.put(:state, :redacted) |> Map.put(:message, :redacted)

  @impl true
  def terminate(_, s), do: Transport.close(s.conn)
end
