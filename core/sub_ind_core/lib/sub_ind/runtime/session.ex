defmodule SubInd.Runtime.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias SubCore.Contract.Error
  alias SubCore.Effects.Slots
  alias SubInd.Contract.Handle
  alias SubInd.Core
  alias SubInd.Runtime.{Connection, Ledger, Namespace}
  defdelegate submit(pid, table, op, timeout), to: SubCore.Effects.Slots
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
    key = Handle.key(handle)
    admission = Slots.new()

    with {:ok, _} <- Registry.register(@registry, key, registry_value(config, admission)),
         {:ok, worker, grant} <- start_worker(config) do
      startup_timer =
        Process.send_after(
          self(),
          :unclaimed_start,
          max(0, config.start_deadline - System.monotonic_time(:millisecond))
        )

      {:ok,
       %{
         client: Core.client(config),
         admission: admission,
         worker: worker,
         grant: grant,
         start_deadline: config.start_deadline,
         startup_timer: startup_timer,
         registry: @registry,
         product: :sub_ind,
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

  defp start_worker(%{lifetime: :independent} = config) do
    grant = make_ref()

    with :ok <- Ledger.reserve(self(), grant),
         {:ok, worker} <- Connection.start_link(self(), grant, Map.drop(config, [:spec])) do
      case activate(worker, grant) do
        :ok ->
          {:ok, worker, grant}

        error ->
          Process.unlink(worker)
          Process.exit(worker, :kill)
          error
      end
    end
  end

  defp activate(worker, grant) do
    with :ok <- Ledger.register(self(), grant, worker),
         :ok <- Ledger.activate(self(), grant, worker),
         do: Connection.activate(worker, grant)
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
    Slots.release(s.admission, slot)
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
    Slots.release(s.admission, slot)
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
    {s, id} = SubCore.Effects.SessionEffects.admit(s, from, slot, op, deadline)

    case op do
      {:claim, mode, claim} ->
        s = put_in(s.calls[id][:claim], claim)
        transition(s, {:command, id, claim.endpoint, {:independent_connect, mode}, deadline})

      _ ->
        transition(s, {:command, id, caller, op, deadline})
    end
  end

  @impl true
  def handle_info({:admitted, slot, wake}, s),
    do: Slots.consume(s, slot, wake, &admit/5)

  def handle_info({:io_submitted, worker, token}, %{worker: worker} = s),
    do: transition(s, {:submitted, token})

  def handle_info({:io_completed, worker, token, result, link}, %{worker: worker} = s),
    do: transition(s, {:completed, token, result, link})

  def handle_info({:io_down, worker, gen, reason}, %{worker: worker} = s),
    do: transition(s, {:down, gen, reason})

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
    Registry.unregister(@registry, Handle.key(h))
    error = {:error, Error.new(:guardian_lost, :request, :reconcile)}

    Enum.reduce(Map.keys(s.calls), s, fn id, acc ->
      SubCore.Effects.SessionEffects.interpret({:finish, id, error}, acc)
    end)
  end

  defp interpret({:io, token, action, deadline}, s) do
    action =
      case action do
        {:connect, gen, _} -> {:connect, gen, s.calls[s.client.active.id].claim}
        other -> other
      end

    call =
      case {s.client.stop_flight, s.client.progress_flight} do
        {{stop, %{token: ^token}}, _} -> stop
        {_, {progress, %{token: ^token}}} -> progress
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

  defp interpret(:stop, s) do
    # A successful forget must not leave a discoverable actor between replying
    # and the asynchronous Registry cleanup on process exit.
    h = s.client.handle
    Registry.unregister(@registry, Handle.key(h))

    %{s | stop?: true}
  end

  defp interpret(effect, s), do: SubCore.Effects.SessionEffects.interpret(effect, s)

  defp operation_id({:command, _, _, {:write, _, opts}, _}), do: opts[:op_id]
  defp operation_id(_), do: nil
  defp monitor_ref({:command, _, _, :monitor, _}), do: make_ref()
  defp monitor_ref(_), do: nil

  @impl true
  def format_status(status),
    do: status |> Map.put(:state, :redacted) |> Map.put(:message, :redacted)

  @impl true
  def terminate(_, s) do
    # The connection and each registered data owner observe this exact
    # process. They retain disposal receipts; killing them would erase the
    # only owner of an overlapped operation or an unresolved bridge.
    Process.unlink(s.worker)
    send(s.worker, {:owner_retire, self()})
    :ok
  end
end
