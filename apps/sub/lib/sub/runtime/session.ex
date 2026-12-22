defmodule Sub.Runtime.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias SubCore.Contract.Error
  alias Sub.Core
  alias Sub.Runtime.{Namespace, Ledger}
  alias Sub.Transport
  alias SubCore.Wire
  alias SubCore.Slots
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
    admission = :ets.new(:sub_admission, [:set, :public, write_concurrency: true])

    with {:ok, _} <- Registry.register(@registry, key, registry_value(config, admission)),
         :ok <- Ledger.reserve(self(), config.spec.native.output_bytes) do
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
         endpoint: config[:endpoint],
         launch_trace: config[:trace],
         artifact: config[:artifact],
         conn: nil,
         pending: [],
         generation: nil,
         spec_digest: config.spec_digest,
         start_deadline: config.start_deadline,
         startup_timer: startup_timer,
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

  @impl true
  def handle_call({:admitted, slot, token}, {caller, _} = from, s) do
    if map_size(s.calls) == 0, do: Slots.reap_idle(s.admission, 0)

    case Slots.claim(s.admission, slot, token, caller) do
      {:ok, op, deadline} -> admit(s, from, slot, op, deadline)
      :expired -> {:reply, {:error, Error.new(:timeout, :request, :safe)}, s}
    end
  end

  defp admit(%{startup_timer: nil} = s, _from, slot, :start, _deadline) do
    :ets.delete(s.admission, slot)
    {:reply, {:error, Error.new(:session_exists, :start)}, s}
  end

  defp admit(%{startup_timer: timer} = s, _from, slot, op, _deadline)
       when op != :start and not is_nil(timer) do
    :ets.delete(s.admission, slot)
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
    id = make_ref()
    mon = Process.monitor(caller)

    timer =
      Process.send_after(
        self(),
        {:call_expired, id},
        max(0, deadline - System.monotonic_time(:millisecond))
      )

    record = %{
      from: from,
      slot: slot,
      mon: mon,
      timer: timer,
      operation: operation_name(op),
      started: System.monotonic_time()
    }

    s = %{
      s
      | calls: Map.put(s.calls, id, record),
        watchers: Map.put(s.watchers, mon, {:caller, id})
    }

    transition(s, {:command, id, caller, op, deadline})
  end

  @impl true
  def handle_info(
        {:admitted, slot, {:sub_ticket, caller, pid, {token, _}, _} = ticket, target, ctx},
        s
      )
      when pid == self() do
    from = {caller, {:async, ticket, target, ctx}}

    case handle_call({:admitted, slot, token}, from, s) do
      {:reply, result, s} ->
        Slots.reply(from, result)
        {:noreply, s}

      response ->
        response
    end
  end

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
    :ok = Ledger.release_unstarted(self())
    {:stop, :normal, s}
  end

  def handle_info({:call_expired, id}, s), do: transition(s, {:expire, id, :timeout})

  def handle_info({:client_timer, input}, s) do
    if Map.has_key?(s.timers, input) do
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
      case s.client.stop_flight do
        {call, %{token: ^token}} -> call
        _ -> s.client.active
      end

    trace =
      case s.calls[call.id] do
        %{from: {_, {:async, _, _, ctx}}} -> ctx
        _ -> nil
      end

    trace = if kind in [:hello, :start], do: s.launch_trace, else: trace
    if kind == :start, do: :ok = Ledger.engage(self())

    result =
      if kind == :start and not Process.alive?(s.endpoint),
        do: {:error, Error.new(:timeout, :spawn, :safe)},
        else: Transport.enqueue(s.conn, kind, payload, deadline, trace)

    case result do
      {:ok, sent} ->
        timer = Process.send_after(self(), {:wire_expired, token}, 5000)
        %{s | conn: sent, pending: s.pending ++ [{token, kind, sent, timer}]}

      {:error, e} ->
        if kind == :start, do: :ok = Ledger.release_rejected(self())

        if kind in [:hello, :cancel, :kill, :event_ack] or e.code != :busy do
          next = fail_pending(s, close(s), Error.new(:guardian_lost, :transport, :reconcile))
          send(self(), {:failed, token, e, :disconnected})
          next
        else
          send(self(), {:failed, token, e, :connected})
          s
        end
    end
  end

  defp interpret({:io, token, :connect, deadline}, s) do
    ready = Process.alive?(s.endpoint) and System.monotonic_time(:millisecond) < deadline

    case if(ready,
           do: Transport.open(s.artifact, s.client.handle),
           else: {:error, Error.new(:timeout, :spawn, :safe)}
         ) do
      {:ok, conn, hello} ->
        dispatch(%{s | conn: conn, generation: token}, token, :hello, hello, deadline)

      {:error, e} ->
        send(self(), {:failed, token, e, :disconnected})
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
    :ok = Ledger.release_rejected(self())
    s
  end

  defp interpret(:release_unstarted, s) do
    :ok = Ledger.release_unstarted(self())
    s
  end

  defp interpret({:reply, id, result}, s), do: reply(s, id, result)
  defp interpret({:finish, id, result}, s), do: s |> reply(id, result) |> release(id)
  defp interpret({:release, id}, s), do: release(s, id)

  defp interpret({:schedule, input, delay}, s) do
    ref = Process.send_after(self(), {:client_timer, input}, delay)
    %{s | timers: Map.put(s.timers, input, ref)}
  end

  defp interpret({:cancel_timer, input}, s) do
    {ref, timers} = Map.pop(s.timers, input)
    if ref, do: Process.cancel_timer(ref)
    %{s | timers: timers}
  end

  defp interpret({:watch_owner, owner, token}, s) do
    s = unwatch(s, s.owner_ref)
    ref = if owner, do: Process.monitor(owner)
    watchers = if ref, do: Map.put(s.watchers, ref, {:owner, token}), else: s.watchers
    %{s | owner_ref: ref, watchers: watchers}
  end

  defp interpret({:watch_monitor, ref, pid}, s) do
    {:ok, _} = Registry.register(@registry, {:monitor, ref}, s.client.handle)
    mon = Process.monitor(pid)

    %{
      s
      | subscribers: Map.put(s.subscribers, ref, mon),
        watchers: Map.put(s.watchers, mon, {:subscriber, ref})
    }
  end

  defp interpret({:unwatch_monitor, ref}, s) do
    Registry.unregister(@registry, {:monitor, ref})
    {mon, subscribers} = Map.pop(s.subscribers, ref)
    unwatch(%{s | subscribers: subscribers}, mon)
  end

  defp interpret({:notify, ref, pid, seq, event}, s) do
    send(pid, {:sub, ref, s.client.handle.id, seq, event})
    s
  end

  defp interpret({:shrink, bytes}, s) do
    Ledger.shrink(self(), bytes)
    s
  end

  defp interpret({:telemetry, event, measurements, metadata}, s) do
    :telemetry.execute(event, measurements, metadata)
    s
  end

  defp interpret(:stop, s) do
    # A successful forget must not leave a discoverable actor between replying
    # and the asynchronous Registry cleanup on process exit.
    h = s.client.handle
    Registry.unregister(@registry, {h.namespace, h.id})

    # The namespace monitor may not have observed this actor's exit yet.
    # Retire an already inactive direct slot before acknowledging forget.
    Ledger.release_terminal(self())

    %{s | stop?: true}
  end

  defp reply(s, id, result) do
    case s.calls do
      %{^id => %{from: from} = record} when not is_nil(from) ->
        Slots.reply(from, result)

        if record.operation not in [:read, :write, :ack, :op_status, :status] do
          :telemetry.execute(
            [:sub, :operation, :stop],
            %{duration: System.monotonic_time() - record.started},
            %{
              operation: record.operation,
              status: if(match?({:error, _}, result), do: :error, else: :ok),
              lifetime: s.client.lifetime
            }
          )
        end

        s = unwatch(s, record.mon)
        Process.cancel_timer(record.timer)
        put_in(s.calls[id].from, nil)

      _ ->
        s
    end
  end

  defp release(s, id) do
    case Map.pop(s.calls, id) do
      {nil, _} ->
        s

      {record, calls} ->
        Process.cancel_timer(record.timer)
        :ets.delete(s.admission, record.slot)
        unwatch(%{s | calls: calls}, record.mon)
    end
  end

  defp unwatch(s, nil), do: s

  defp unwatch(s, ref) do
    Process.demonitor(ref, [:flush])
    %{s | watchers: Map.delete(s.watchers, ref)}
  end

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
