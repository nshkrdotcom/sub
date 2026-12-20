defmodule Sub.Runtime.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias Sub.Contract.Error
  alias Sub.Core
  alias Sub.Runtime.{Effects, Namespace}
  @registry Sub.Runtime.Registry
  @ordinary_slots 1..60
  @progress_slots 61..63
  @stop_slot 64
  @independent_idle_ms 2000

  # Each slot is either an unclaimed request {slot, token, caller, deadline, op}
  # or an actor-owned reservation {slot, token}. Only the session removes rows.
  # The mailbox carries tokens, not request payloads. A dead submitter cannot
  # strand an anonymous credit: the next demand can reap its unclaimed row.
  def submit(pid, table, op, timeout) do
    deadline = System.monotonic_time(:millisecond) + timeout
    token = make_ref()
    slots = slots_for(op)

    slot = reserve_slot(table, slots, token, deadline, op)

    slot =
      if is_nil(slot) and reclaimable(table) != [] do
        :ok = GenServer.call(pid, :reap_admission, remaining(deadline))
        reserve_slot(table, slots, token, deadline, op)
      else
        slot
      end

    if slot do
      GenServer.call(pid, {:admitted, slot, token}, remaining(deadline))
    else
      {:error, Error.new(:busy, :request, :safe)}
    end
  rescue
    ArgumentError -> {:error, Error.new(:guardian_lost, :request, :reconcile)}
  catch
    :exit, {:timeout, _} -> {:error, Error.new(:timeout, :request, :reconcile)}
    :exit, _ -> {:error, Error.new(:guardian_lost, :request, :reconcile)}
  end

  defp remaining(deadline), do: max(1, deadline - System.monotonic_time(:millisecond) + 1000)

  defp reserve_slot(table, slots, token, deadline, op) do
    Enum.find(slots, fn slot ->
      :ets.insert_new(table, {slot, token, self(), deadline, op})
    end)
  end

  # Keep one stop-only slot even if both ordinary and progress calls fill up.
  # Progress calls can also use ordinary capacity, but never the stop slot.
  defp slots_for({:control, kind, _}) when kind in [:kill, :cancel],
    do: [@stop_slot | Enum.to_list(1..63)]

  defp slots_for(op) do
    if progress?(op),
      do: Enum.to_list(@progress_slots) ++ Enum.to_list(@ordinary_slots),
      else: @ordinary_slots
  end

  defp progress?({:control, :interrupt, _}), do: true
  defp progress?({:ack, _, _}), do: true
  defp progress?({:ack_monitor, _, _}), do: true
  defp progress?({:demonitor, _}), do: true
  defp progress?({:close_stdin, _}), do: true
  defp progress?(:forget), do: true
  defp progress?(_), do: false

  defp reclaimable(table) do
    now = System.monotonic_time(:millisecond)

    # Project metadata only; do not copy unclaimed binary payloads into the actor.
    for [slot, caller, deadline] <- :ets.match(table, {:"$1", :_, :"$2", :"$3", :_}),
        deadline <= now or not Process.alive?(caller),
        do: slot
  end

  defp reap(table) do
    Enum.each(reclaimable(table), &:ets.delete(table, &1))
  end

  def start_link(config), do: GenServer.start_link(__MODULE__, config)

  @impl true
  def init(ticket) do
    case Namespace.start_config(ticket) do
      {:ok, config} -> initialize(config)
      :error -> :ignore
    end
  end

  defp initialize(config) do
    handle = config.handle
    key = {handle.namespace, handle.id}
    admission = :ets.new(:sub_admission, [:set, :public, write_concurrency: true])

    with {:ok, _} <- Registry.register(@registry, key, registry_value(config, admission)),
         {:ok, worker} <- start_worker(config) do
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
         worker: worker,
         spec_digest: config.spec_digest,
         start_deadline: config.start_deadline,
         startup_timer: startup_timer,
         calls: %{},
         watchers: %{},
         owner_ref: nil,
         subscribers: %{},
         timers: %{},
         idle_timer: nil,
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

  defp registry_value(%{lifetime: :independent, handle: h, anchor: a}, slots), do: {h, slots, a}
  defp registry_value(%{handle: h}, slots), do: {h, slots}

  defp start_worker(%{lifetime: :independent} = config),
    do: Namespace.reserve_independent(self(), Map.drop(config, [:spec]))

  defp start_worker(%{lifetime: :terminate_on_vm_exit, spec: spec} = config) do
    with :ok <- Namespace.reserve(self(), spec.native.output_bytes) do
      {:ok, Effects.start_link(self(), Map.drop(config, [:spec]))}
    end
  end

  @impl true
  def handle_call(:reap_admission, _from, s) do
    reap(s.admission)
    {:reply, :ok, s}
  end

  def handle_call({:admitted, slot, token}, {caller, _} = from, s) do
    reap(s.admission)

    case :ets.lookup(s.admission, slot) do
      [{^slot, ^token, ^caller, deadline, op}] ->
        if deadline > System.monotonic_time(:millisecond) and Process.alive?(caller) do
          :ets.insert(s.admission, {slot, token})
          admit(s, from, slot, op, deadline)
        else
          :ets.delete(s.admission, slot)
          {:reply, {:error, Error.new(:timeout, :request, :safe)}, s}
        end

      _ ->
        {:reply, {:error, Error.new(:timeout, :request, :safe)}, s}
    end
  end

  defp admit(
         %{client: %{lifetime: :independent}} = s,
         from,
         slot,
         {:independent_connect, _} = op,
         deadline
       ) do
    {s, deadline} = claim_startup(s, deadline)
    admit_command(s, from, slot, op, deadline)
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
  def handle_info({:io_completed, worker, token, result, link}, %{worker: worker} = s),
    do: transition(s, {:completed, token, result, link})

  def handle_info({:io_down, worker, gen}, %{worker: worker} = s), do: transition(s, {:down, gen})

  def handle_info({:io_event, worker, gen, epoch, value}, %{worker: worker} = s),
    do: transition(s, {:event, gen, epoch, value})

  # The caller can die after start_child succeeds but before sending :start.
  # No native acquisition is possible yet, so retire that reservation.
  def handle_info(:unclaimed_start, %{startup_timer: timer} = s) when not is_nil(timer) do
    if s.client.lifetime == :terminate_on_vm_exit, do: :ok = Namespace.release_unstarted(self())
    {:stop, :normal, s}
  end

  def handle_info({:retire_independent, token}, %{idle_timer: {token, _}} = s) do
    s = %{s | idle_timer: nil}

    if idle_independent?(s) do
      {:stop, :normal, stop_independent(s)}
    else
      {:noreply, refresh_idle(s)}
    end
  end

  def handle_info({:retire_independent, _}, s), do: {:noreply, s}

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

  defp transition(s, input) do
    facts = %{
      now: System.monotonic_time(:millisecond),
      op_id: operation_id(input),
      monitor_ref: monitor_ref(input),
      spec_digest: s.spec_digest
    }

    {client, effects} = Core.client_step(s.client, input, facts)
    s = Enum.reduce(effects, %{s | client: client}, &interpret/2)

    cond do
      s.stop? and s.client.lifetime == :independent ->
        {:stop, :normal, stop_independent(s)}

      s.stop? ->
        {:stop, :normal, s}

      true ->
        {:noreply, refresh_idle(s)}
    end
  end

  # A disconnected snapshot is never a local authority, even if a caller or
  # subscriber remains alive. A connected actor with neither owner nor
  # subscribers retires when its outstanding requests have settled. The
  # transport's independent deadline bounds an in-flight operation separately.
  defp idle_independent?(%{client: %{lifetime: :independent} = c} = s) do
    is_nil(s.startup_timer) and is_nil(c.flight) and is_nil(c.active) and
      map_size(s.calls) == 0 and
      (is_nil(c.connection) or (is_nil(c.owner) and map_size(c.monitors) == 0))
  end

  defp idle_independent?(_), do: false

  defp refresh_idle(s) do
    case {idle_independent?(s), s.idle_timer} do
      {true, nil} ->
        token = make_ref()
        ref = Process.send_after(self(), {:retire_independent, token}, @independent_idle_ms)
        %{s | idle_timer: {token, ref}}

      {false, {_, ref}} ->
        Process.cancel_timer(ref)
        %{s | idle_timer: nil}

      _ ->
        s
    end
  end

  defp stop_independent(s) do
    # Normal explicit stop can leave admitted calls queued behind it. They
    # must not receive success or disappear without an operational outcome.
    h = s.client.handle
    Registry.unregister(@registry, {h.namespace, h.id})
    error = {:error, Error.new(:guardian_lost, :request, :reconcile)}
    Enum.reduce(Map.keys(s.calls), s, fn id, acc -> acc |> reply(id, error) |> release(id) end)
  end

  defp interpret(
         {:io, token, {:request, _, :start, _} = action, deadline},
         %{client: %{lifetime: :terminate_on_vm_exit}} = s
       ) do
    :ok = Namespace.engage(self())
    send(s.worker, {:run, token, action, deadline})
    s
  end

  defp interpret(:release_rejected, s) do
    :ok = Namespace.release_rejected(self())
    s
  end

  defp interpret(:release_unstarted, s) do
    :ok = Namespace.release_unstarted(self())
    s
  end

  defp interpret({:io, token, action, deadline}, s) do
    send(s.worker, {:run, token, action, deadline})
    s
  end

  defp interpret({:close, gen}, s) do
    send(s.worker, {:close, gen})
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
    Namespace.shrink(self(), bytes)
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
    if s.client.lifetime == :terminate_on_vm_exit, do: Namespace.release_terminal(self())

    %{s | stop?: true}
  end

  defp reply(s, id, result) do
    case s.calls do
      %{^id => %{from: from} = record} when not is_nil(from) ->
        GenServer.reply(from, result)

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

  defp operation_id({:command, _, _, op, _}) do
    if operation_name(op) in [:start, :write],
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
  def terminate(_, s) do
    # The executor owns the port. Its death closes the native transport.
    # For independent custody the worker owns only the local attachment.
    # Terminate even if trapped in I/O; closing that port/socket is not a
    # native cancellation or proof of cleanup. Direct shutdown is unchanged.
    if s.client.lifetime == :independent do
      Process.unlink(s.worker)
      Process.exit(s.worker, :kill)
    else
      Process.exit(s.worker, :shutdown)
    end

    :ok
  end
end
