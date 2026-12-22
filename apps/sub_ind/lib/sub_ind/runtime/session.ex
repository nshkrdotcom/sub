defmodule SubInd.Runtime.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias SubCore.Contract.Error
  alias SubInd.Core
  alias SubInd.Runtime.{Namespace, Ledger}
  alias SubCore.Slots
  defdelegate submit(pid, table, op, timeout), to: SubCore.Slots
  @registry SubInd.Runtime.Registry
  @independent_idle_ms 2000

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
    key = SubInd.Contract.Handle.key(handle)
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
               if(!config[:remote],
                 do: if(match?({:win32, _}, :os.type()), do: "windows", else: "linux")
               )
             )
           ),
         admission: admission,
         worker: worker,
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

  defp start_worker(%{lifetime: :independent} = config),
    do: Ledger.reserve_independent(self(), Map.drop(config, [:spec]))

  @impl true
  def handle_call({:admitted, slot, token}, {caller, _} = from, s) do
    if map_size(s.calls) == 0, do: Slots.reap_idle(s.admission, 1)

    case Slots.claim(s.admission, slot, token, caller) do
      {:ok, op, deadline} -> admit(s, from, slot, op, deadline)
      :expired -> {:reply, {:error, Error.new(:timeout, :request, :safe)}, s}
    end
  end

  defp admit(
         %{client: %{connection: %{generation: gen}}} = s,
         from,
         slot,
         {:bound, {gen, _}, op},
         at
       ),
       do: admit(s, from, slot, op, at)

  defp admit(s, _from, slot, {:bound, _, _}, _) do
    :ets.delete(s.admission, slot)
    {:reply, {:error, Error.new(:stale_attachment, :request, :safe)}, s}
  end

  defp admit(
         %{client: %{lifetime: :independent}} = s,
         from,
         slot,
         {:claim, _, _} = op,
         deadline
       ) do
    {s, deadline} = claim_startup(s, deadline)
    admit_command(s, from, slot, op, deadline)
  end

  defp admit(%{startup_timer: timer} = s, _from, slot, _op, _deadline)
       when not is_nil(timer) do
    :ets.delete(s.admission, slot)
    {:reply, {:error, Error.new(:busy, :start, :safe)}, s}
  end

  defp admit(s, from, slot, op, deadline) do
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

    case op do
      {:claim, mode, claim} ->
        s = put_in(s.calls[id], Map.put(record, :claim, claim))
        transition(s, {:command, id, claim.endpoint, {:independent_connect, mode}, deadline})

      _ ->
        transition(s, {:command, id, caller, op, deadline})
    end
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

  def handle_info({:io_completed, worker, token, result, link}, %{worker: worker} = s),
    do: transition(s, {:completed, token, result, link})

  def handle_info({:io_down, worker, gen}, %{worker: worker} = s), do: transition(s, {:down, gen})

  def handle_info({:io_event, worker, gen, epoch, value}, %{worker: worker} = s),
    do: transition(s, {:event, gen, epoch, value})

  # The caller can die after start_child succeeds but before sending :start.
  # No native acquisition is possible yet, so retire that reservation.
  def handle_info(:unclaimed_start, %{startup_timer: timer} = s) when not is_nil(timer) do
    {:stop, :normal, s}
  end

  def handle_info({:retire_independent, token}, %{idle_timer: {token, _}} = s) do
    s = %{s | idle_timer: nil}

    if Core.idle_independent?(s) do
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
      monitor_ref: monitor_ref(input)
    }

    {client, effects} = Core.client_step(s.client, input, facts)

    if client.connection != s.client.connection do
      if client.connection,
        do: :ets.insert(s.admission, {:generation, client.connection.generation}),
        else: :ets.delete(s.admission, :generation)
    end

    s = Enum.reduce(effects, %{s | client: client}, &interpret/2)

    if s.stop? or Core.retire_unobserved?(s) do
      {:stop, :normal, stop_independent(s)}
    else
      {:noreply, refresh_idle(s)}
    end
  end

  defp refresh_idle(s) do
    case {Core.idle_independent?(s), s.idle_timer} do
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
    Registry.unregister(@registry, SubInd.Contract.Handle.key(h))
    error = {:error, Error.new(:guardian_lost, :request, :reconcile)}
    Enum.reduce(Map.keys(s.calls), s, fn id, acc -> acc |> reply(id, error) |> release(id) end)
  end

  defp interpret({:io, token, action, deadline}, s) do
    action =
      case action do
        {:connect, gen, _} -> {:connect, gen, s.calls[s.client.active.id].claim}
        other -> other
      end

    call =
      case s.client.stop_flight do
        {stop, %{token: ^token}} -> stop
        _ -> s.client.active
      end

    trace =
      case s.calls[call.id] do
        %{from: {_, {:async, _, _, ctx}}} -> ctx
        _ -> nil
      end

    send(s.worker, {:run, token, action, deadline, trace})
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
    send(pid, {:sub_ind, ref, s.client.handle.id, seq, event})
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
    Registry.unregister(@registry, SubInd.Contract.Handle.key(h))

    %{s | stop?: true}
  end

  defp reply(s, id, result) do
    case s.calls do
      %{^id => %{from: from} = record} when not is_nil(from) ->
        Slots.reply(from, result)

        if record.operation not in [:read, :write, :ack, :op_status, :status] do
          :telemetry.execute(
            [:sub_ind, :operation, :stop],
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
    Process.unlink(s.worker)
    Process.exit(s.worker, :kill)

    :ok
  end
end
