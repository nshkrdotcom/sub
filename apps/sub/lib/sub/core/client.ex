defmodule Sub.Core.Client do
  @moduledoc false
  alias Sub.Contract.{
    Channel,
    Cursor,
    Error,
    Event,
    Result,
    Status,
    WriteReceipt,
    WriteStatus
  }

  alias Sub.Core.{Delivery, Monitors, Observation}
  @max_cursor 18_446_744_073_709_551_615
  @control_fields ~w(namespace_id session_id incarnation phase pid containment_actual root_exit final startup_operation startup_failure cleanup accepted_input written_input stdin_closed event_seq stdin_close_requested control_request stop_reason attachment_epoch attached freshness streams retained_bytes capabilities)
  @event_tags ~w(snapshot finalized monitor_overrun)a

  # Only client coordination is kept here. Process phase, final result, stream
  # offsets and attachment epoch are observations, never locally advanced.
  def new(config) do
    %{
      handle: config.handle,
      expected: Observation.expected(config),
      lifetime: config.lifetime,
      spec: config[:spec],
      anchor: config[:anchor],
      start_state: :disabled,
      owner_death: config[:owner_death] || :detach,
      owner: nil,
      owner_action: nil,
      connection: nil,
      snapshot: nil,
      latest_write: nil,
      queue: [],
      waiting: %{},
      active: nil,
      flight: nil,
      stop_flight: nil,
      serial: 0,
      monitors: %{},
      event_ack: nil,
      last_event: -1,
      cleanup_reported?: false,
      retention_scheduled?: false,
      retention_ms: retention_ms(config[:spec]),
      stopping?: false
    }
  end

  defp retention_ms(%{native: %{retention_ms: ms}}), do: ms
  defp retention_ms(_), do: 86_400_000

  # facts.now, op_id and monitor_ref are supplied by the shell. The reducer
  # never calls a clock, allocates a reference, sends a message or opens a port.
  def step(s, input, facts) do
    {s, effects} = reduce(s, input, facts)
    {s, pending} = pump(s, facts)
    {s, effects ++ pending}
  end

  defp reduce(s, {:command, id, caller, op, deadline}, f) do
    active_count = if s.active && s.active.id, do: 1, else: 0

    cond do
      op == :start and not is_nil(s.spec) and deadline <= f.now ->
        {%{s | stopping?: true},
         [:release_unstarted, :stop, {:finish, id, error(:timeout, :request, :safe)}]}

      match?({:independent_connect, _}, op) and deadline <= f.now ->
        {s, [{:finish, id, error(:timeout, :attach, :safe)}]}

      deadline <= f.now ->
        {s, [{:finish, id, error(:timeout, :request, :safe)}]}

      length(s.queue) + map_size(s.waiting) + active_count + if(s.stop_flight, do: 1, else: 0) >=
          64 ->
        {s, [{:finish, id, error(:busy, :request, :safe)}]}

      true ->
        call = %{
          id: id,
          caller: caller,
          op: op,
          deadline: deadline,
          op_id: f.op_id,
          monitor_ref: f.monitor_ref,
          abandoned?: false,
          sent_start?: false,
          sent?: false
        }

        {%{s | queue: enqueue(s.queue, call)}, []}
    end
  end

  defp reduce(%{active: %{id: id} = call} = s, {:expire, id, reason}, f) when not is_nil(id) do
    if call.abandoned? do
      {s, []}
    else
      reply = if reason == :timeout, do: [{:reply, id, timeout_result(s)}], else: []
      s = put_in(s.active.abandoned?, true)

      if s.flight do
        {s, reply}
      else
        prepend(finish(s, timeout_result(s), f), reply)
      end
    end
  end

  defp reduce(%{stop_flight: {call, flight}} = s, {:expire, id, reason}, _f) when call.id == id do
    effects =
      if reason == :timeout and not call.abandoned?,
        do: [{:reply, id, timeout_result(%{s | active: call})}],
        else: []

    {%{s | stop_flight: {%{call | abandoned?: true}, flight}}, effects}
  end

  defp reduce(s, {:expire, id, reason}, _f) do
    effect =
      if reason == :timeout,
        do: {:finish, id, error(:timeout, :request, :safe)},
        else: {:release, id}

    case Map.pop(s.waiting, id) do
      {%{}, waiting} ->
        {%{s | waiting: waiting}, [effect]}

      {nil, _} ->
        case Enum.split_with(s.queue, &(&1.id == id)) do
          {[_], rest} -> {%{s | queue: rest}, [effect]}
          _ -> {s, []}
        end
    end
  end

  defp reduce(
         %{flight: %{token: token, continuation: next, action: action}} = s,
         {:completed, token, result, link},
         f
       ) do
    s = %{s | flight: nil}

    case action do
      {:connect, generation, _takeover} ->
        {:connecting, next} = next

        case result do
          {:ok, snapshot, epoch} when is_integer(epoch) and epoch > 0 ->
            s = %{
              s
              | connection: %{generation: generation, epoch: epoch},
                event_ack: nil
            }

            case accept_snapshot(s, snapshot) do
              {:ok, s, effects} ->
                prepend(continue(s, next, {:ok, s.snapshot}, f), effects)

              _ ->
                {s, effects} = disconnect(s)
                prepend(continue(s, next, error(:protocol_mismatch, :attach), f), effects)
            end

          {:error, _} = e ->
            continue(stale(s), next, e, f)
        end

      {:request, generation, _, _} ->
        current? = match?(%{generation: ^generation}, s.connection)

        result =
          if not current? and match?({:ok, _, _}, result),
            do: error(:stale_attachment, :transport, :reconcile),
            else: result

        {s, effects} = if link == :disconnected, do: disconnected_waiters(stale(s)), else: {s, []}
        prepend(continue(s, next, result, f), effects)

      _ ->
        {s, effects} = if link == :disconnected, do: disconnected_waiters(stale(s)), else: {s, []}
        prepend(continue(s, next, result, f), effects)
    end
  end

  defp reduce(s, {:completed, _, _, _}, _f), do: {s, []}

  defp reduce(%{connection: %{generation: gen}} = s, {:down, gen}, _f),
    do: disconnected_waiters(stale(s))

  defp reduce(
         %{lifetime: :terminate_on_vm_exit, retention_scheduled?: true} = s,
         :expire_direct,
         _f
       ),
       do: {%{s | stopping?: true}, [:stop]}

  defp reduce(s, :expire_direct, _f), do: {s, []}
  defp reduce(s, {:down, _}, _f), do: {s, []}

  defp reduce(
         %{connection: %{generation: gen, epoch: epoch}} = s,
         {:event, gen, epoch,
          %{"event_seq" => seq, "tag" => tag, "snapshot" => snapshot} = value},
         _f
       )
       when is_integer(seq) and seq >= 0 and is_map(snapshot) do
    with true <- snapshot["event_seq"] === seq,
         {:ok, s, effects} <- accept_snapshot(s, snapshot) do
      snap = s.snapshot

      tag =
        if snap.phase == :finalized,
          do: :finalized,
          else: Enum.find(@event_tags, :monitor_overrun, &(Atom.to_string(&1) == tag))

      event = %Event{tag: tag, snapshot: snap, detail: value["data"]}
      {monitors, notices} = Monitors.notify(s.monitors, seq, event)

      resumed = s.waiting |> Map.values() |> Enum.sort_by(& &1.deadline)

      {%{
         s
         | monitors: monitors,
           event_ack: {gen, seq},
           last_event: seq,
           waiting: %{},
           queue: s.queue ++ resumed
       }, effects ++ notices}
    else
      :stale -> {%{s | event_ack: {gen, seq}}, []}
      _ -> disconnect(s)
    end
  end

  defp reduce(%{connection: %{generation: gen}} = s, {:event, gen, _, _}, _f), do: disconnect(s)
  defp reduce(s, {:event, _, _, _}, _f), do: {s, []}

  defp reduce(%{owner: %{token: token}} = s, {:owner_down, token}, _f) do
    action = if s.owner_death == :terminate, do: :cancel, else: :detach
    {%{s | owner: nil, owner_action: action}, []}
  end

  defp reduce(s, {:owner_down, _}, _f), do: {s, []}

  defp reduce(s, {:monitor_down, ref, pid}, _f) do
    {monitors, effects} = Monitors.remove(s.monitors, ref, pid)
    {%{s | monitors: monitors}, effects}
  end

  # Preserve control order while passing queued data and observations.
  defp enqueue(queue, %{op: {:control, kind, _}} = call) do
    {controls, rest} =
      Enum.split_while(queue, fn
        %{op: {:control, other, _}} -> kind == :interrupt or other != :interrupt
        _ -> false
      end)

    controls ++ [call | rest]
  end

  defp enqueue(queue, call), do: queue ++ [call]

  defp pump(%{stopping?: true} = s, _), do: {s, []}
  # Native replies stay FIFO. Only a monotone stop can follow an outstanding
  # exchange. Never split a launch, a forget or an implicit-offset WRITE.
  defp pump(%{active: nil, flight: nil, stop_flight: {call, flight}} = s, _) do
    {%{s | active: call, flight: flight, stop_flight: nil}, []}
  end

  defp pump(
         %{
           stop_flight: nil,
           connection: %{generation: gen},
           flight: %{action: {:request, gen, current, _}},
           active: active,
           queue: [%{op: {:control, kind, _}} = stop | rest]
         } = s,
         f
       )
       when kind in [:cancel, :kill] and current not in [:start, :cancel, :kill] and
              active.op != :forget and stop.deadline > f.now do
    if current == :snapshot and match?({:write, _, _}, active.op) do
      {s, []}
    else
      {next, effects} = command(%{s | active: stop, flight: nil, queue: rest}, stop.op, f)

      {%{next | active: active, flight: s.flight, stop_flight: {next.active, next.flight}},
       effects}
    end
  end

  defp pump(%{active: active} = s, _) when not is_nil(active), do: {s, []}
  defp pump(%{flight: flight} = s, _) when not is_nil(flight), do: {s, []}

  defp pump(%{owner_action: action} = s, f) when not is_nil(action) do
    s = %{s | owner_action: nil}

    case action do
      :detach ->
        pump(s, f)

      :cancel ->
        if s.connection do
          s = internal(s, :owner_cancel, f)

          request(
            s,
            :cancel,
            %{scope: :containment, reason: :owner_down},
            :internal,
            :local,
            f
          )
        else
          pump(s, f)
        end
    end
  end

  defp pump(%{event_ack: {gen, seq}, connection: %{generation: gen}} = s, f) do
    s = internal(%{s | event_ack: nil}, :native_ack, f)
    request(s, :event_ack, %{event_seq: seq}, {:event_ack, seq}, :local, f)
  end

  defp pump(%{queue: [call | rest]} = s, f) do
    s = %{s | active: call, queue: rest}

    {s, effects} =
      if expired?(s, f), do: finish(s, timeout_result(s), f), else: command(s, call.op, f)

    prepend(pump(s, f), effects)
  end

  defp pump(s, _), do: {s, []}

  defp internal(s, op, f),
    do: %{
      s
      | active: %{
          id: nil,
          op: op,
          deadline: f.now + 5000,
          abandoned?: false,
          sent_start?: false,
          sent?: false
        }
    }

  defp command(s, :start, f) do
    if s.spec do
      {s, effects} = adopt(s, s.spec.owner)
      prepend(connect(s, false, :start_connected, f), effects)
    else
      finish(s, error(:session_exists, :start, :reconcile), f)
    end
  end

  defp command(%{lifetime: :independent, connection: nil} = s, {:independent_connect, mode}, f) do
    {s, effects} = adopt(s, s.active.caller)
    prepend(connect(s, mode == :recover, {:independent_connected, mode}, f), effects)
  end

  defp command(%{lifetime: :independent} = s, {:independent_connect, _}, f) do
    finish(s, error(:attachment_busy, :attach, :safe), f)
  end

  defp command(%{lifetime: :independent} = s, {:independent_start, raw}, f) do
    a = s.anchor

    cond do
      s.start_state != :ready or is_nil(s.connection) ->
        finish(s, start_unknown(s), f)

      hex(:crypto.hash(:sha256, raw)) != a.digest ->
        finish(s, error(:invalid_spec, :start), f)

      true ->
        # The exact encoded spec is the admitted byte string, not a fresh
        # environment resolution. Only the envelope is constructed here.
        payload =
          "{\"op_id\":\"" <>
            hex(a.operation_id) <>
            "\",\"spec_digest\":\"" <>
            a.digest <> "\",\"spec\":" <> raw <> "}"

        request(
          %{s | start_state: :uncertain},
          :start,
          {:encoded, payload},
          :independent_started,
          :mutate,
          f
        )
    end
  end

  defp command(%{lifetime: :independent} = s, :reconcile_start, f) do
    request(s, :op_status, %{op_id: hex(s.anchor.operation_id)}, :reconciled_start, :observe, f)
  end

  defp command(%{lifetime: :independent} = s, :disconnect_independent, f) do
    {s, effects} = disconnect(s)
    prepend(finish(s, :ok, f, true), effects)
  end

  defp command(s, {:attach, opts}, f) do
    owner = Keyword.get(opts, :owner, s.active.caller)

    if s.connection do
      {s, effects} = adopt(s, owner)
      prepend(request(s, :snapshot, %{}, {:status, :public}, :observe, f), effects)
    else
      finish(s, error(:guardian_lost, :attach), f)
    end
  end

  defp command(s, :detach, f) do
    {s, effects} = adopt(s, nil)
    prepend(finish(s, :ok, f), effects)
  end

  defp command(s, :status, f), do: request(s, :snapshot, %{}, {:status, :public}, :observe, f)

  defp command(s, {:wait, scope}, f) when scope in [:root, :final],
    do: request(s, :snapshot, %{}, {:status, {:wait, scope}}, :observe, f)

  defp command(s, {:await_write, <<_::128>> = op}, f),
    do: request(s, :op_status, %{op_id: hex(op)}, {:write_status, op, :wait}, :observe, f)

  defp command(s, :forget, f), do: request(s, :snapshot, %{}, {:status, :forget}, :observe, f)

  defp command(s, :monitor, f) do
    if map_size(s.monitors) >= 64,
      do: finish(s, error(:busy, :monitor, :safe), f),
      else: request(s, :snapshot, %{}, {:status, :monitor}, :observe, f)
  end

  defp command(s, {:ack_monitor, ref, seq}, f) do
    case Monitors.acknowledge(s.monitors, ref, s.active.caller, seq) do
      {:ok, monitors, effects} -> prepend(finish(%{s | monitors: monitors}, :ok, f), effects)
      {:error, _} = e -> finish(s, e, f)
    end
  end

  defp command(s, {:demonitor, ref}, f) do
    {monitors, effects} = Monitors.remove(s.monitors, ref, s.active.caller)
    prepend(finish(%{s | monitors: monitors}, :ok, f), effects)
  end

  # Independent callers must retain the effect identity and offset before
  # sending. Native validates both; no replacement VM guesses a new offset.
  defp command(%{lifetime: :independent} = s, {:write, bytes, opts}, f) do
    case {Keyword.get(opts, :op_id), Keyword.get(opts, :expected_offset)} do
      {<<_::128>> = op, offset} when is_integer(offset) ->
        write_request(s, op, offset, bytes, f)

      _ ->
        finish(s, error(:invalid_spec, :write), f)
    end
  end

  defp command(s, {:write, bytes, opts}, f) do
    op = Keyword.get(opts, :op_id, s.active.op_id)

    case Keyword.fetch(opts, :expected_offset) do
      {:ok, offset} -> write_request(s, op, offset, bytes, f)
      :error -> request(s, :snapshot, %{}, {:write_offset, op, bytes}, :observe, f)
    end
  end

  defp command(s, {:close_stdin, _opts}, f) do
    request(s, :close_stdin, %{}, {:state_request, :close_stdin}, :mutate, f)
  end

  defp command(s, {:op_status, <<_::128>> = op}, f),
    do: request(s, :op_status, %{op_id: hex(op)}, {:write_status, op, :once}, :observe, f)

  defp command(s, {:read, channel, cursor, bytes}, f) do
    ch = Channel.code(channel)

    request(
      s,
      :credit,
      <<ch, cursor::64, bytes::32>>,
      {:read, channel, cursor, bytes},
      :observe,
      f
    )
  end

  defp command(s, {:ack, channel, cursor}, f) do
    ch = Channel.code(channel)
    request(s, :ack, <<ch, cursor::64>>, {:ack, Atom.to_string(channel), cursor}, :mutate, f)
  end

  defp command(s, {:control, :interrupt, _opts}, f) do
    request(s, :interrupt, %{scope: :containment}, :interrupted, :mutate, f)
  end

  defp command(s, {:control, kind, _opts}, f) do
    request(s, kind, %{scope: :containment}, {:state_request, kind}, :mutate, f)
  end

  defp command(s, _, f), do: finish(s, error(:invalid_spec, :request), f)

  defp connect(s, takeover, next, f) do
    if expired?(s, f),
      do: finish(s, timeout_result(s), f),
      else:
        run(put_in(s.active.sent?, true), {:connect, s.serial + 1, takeover}, {:connecting, next})
  end

  defp request(s, kind, payload, next, policy, f) do
    cond do
      expired?(s, f) ->
        finish(s, timeout_result(s), f)

      s.connection != nil ->
        s =
          s |> put_in([:active, :sent?], true) |> put_in([:active, :observed_event], s.last_event)

        s = if kind == :start, do: put_in(s.active.sent_start?, true), else: s

        run(
          s,
          {:request, s.connection.generation, kind, payload},
          {:requested, kind, payload, next, policy}
        )

      true ->
        continue(s, next, connection_error(s), f)
    end
  end

  defp run(s, action, continuation) do
    token = s.serial + 1
    flight = %{token: token, action: action, continuation: continuation}
    {%{s | serial: token, flight: flight}, [{:io, token, action, s.active.deadline}]}
  end

  defp continue(s, {:requested, _, _, next, _}, result, f), do: continue(s, next, result, f)

  defp continue(s, {:independent_connected, :initial}, {:ok, _}, f) do
    if s.connection.epoch == 1 and s.snapshot.phase == :prepared do
      finish(%{s | start_state: :ready}, {:ok, s.handle}, f)
    else
      {s, effects} = disconnect(s)
      prepend(finish(s, start_unknown(s), f, true), effects)
    end
  end

  defp continue(s, {:independent_connected, :recover}, {:ok, _}, f),
    do: finish(%{s | start_state: :disabled}, {:ok, s.handle}, f)

  defp continue(s, {:independent_connected, _}, {:error, _} = e, f),
    do: finish(s, e, f, true)

  defp continue(s, kind, {:ok, snapshot, _}, f)
       when kind in [:independent_started, :reconciled_start] do
    case accept_snapshot(s, snapshot) do
      {:ok, s, effects} ->
        if snapshot["startup_operation"] == hex(s.anchor.operation_id) and
             s.snapshot.phase != :prepared do
          prepend(finish(%{s | start_state: :resolved}, {:ok, s.snapshot}, f), effects)
        else
          prepend(finish(s, start_unknown(s), f), effects)
        end

      _ ->
        {s, effects} = disconnect(s)
        prepend(finish(s, start_unknown(s), f), effects)
    end
  end

  defp continue(
         s,
         :independent_started,
         {:error,
          %Error{
            code: :busy,
            stage: :start,
            retry: :safe,
            detail: %{"reason" => "admission_busy_unaccepted"}
          } = e},
         f
       ) do
    # Only a delivered explicit native rejection authorizes another START.
    # A caller that already timed out must reconcile, even if we saw busy.
    s = if expired?(s, f), do: s, else: %{s | start_state: :ready}
    finish(s, {:error, bind_start(s, e)}, f)
  end

  defp continue(s, kind, {:error, %Error{} = e}, f)
       when kind in [:independent_started, :reconciled_start] do
    if e.code in [
         :unreachable,
         :guardian_lost,
         :transport_down,
         :stale_attachment,
         :timeout,
         :protocol_mismatch,
         :operation_expired
       ] or e.stage == :transport do
      finish(s, start_unknown(s), f)
    else
      finish(%{s | start_state: :resolved}, {:error, bind_start(s, e)}, f)
    end
  end

  defp continue(s, :interrupted, {:ok, %{"sent" => true}, _}, f), do: finish(s, :ok, f)

  defp continue(s, {:state_request, :close_stdin}, {:ok, value, _}, f) do
    valid =
      try do
        is_map(value) and value["stdin_close_requested"] == true and
          is_boolean(value["stdin_closed"]) and cursor?(Cursor.parse(value["accepted_input"]))
      rescue
        _ -> false
      end

    if valid,
      do:
        finish(
          s,
          {:ok, Map.take(value, ~w(stdin_close_requested stdin_closed accepted_input))},
          f
        ),
      else: finish(s, error(:protocol_mismatch, :close_stdin, :reconcile), f)
  end

  defp continue(s, {:state_request, kind}, {:ok, value, _}, f) when kind in [:cancel, :kill] do
    with {:ok, s, effects} <- accept_snapshot(s, value, kind) do
      prepend(finish(s, {:ok, Map.take(value, @control_fields)}, f), effects)
    else
      _ -> finish(s, error(:protocol_mismatch, :control, :reconcile), f)
    end
  end

  defp continue(s, {:state_request, _}, {:error, e}, f),
    do: finish(s, {:error, %{e | operation_id: nil, session_id: s.handle.id}}, f)

  defp continue(s, :start_connected, {:ok, _}, f) do
    spec = s.spec
    payload = %{op_id: hex(s.active.op_id), spec: spec.native, spec_digest: f.spec_digest}

    request(
      put_in(s.expected.operation, hex(s.active.op_id)),
      :start,
      payload,
      :started,
      :local,
      f
    )
  end

  defp continue(s, :started, {:ok, v, _}, f) do
    case accept_snapshot(s, v) do
      {:ok, %{snapshot: %{phase: phase, pid: pid}} = s, effects}
      when is_integer(pid) and phase in [:running, :finalizing, :finalized] and
             :erlang.map_get("startup_failure", v) == nil ->
        prepend(finish(%{s | spec: nil}, {:ok, s.handle}, f), effects)

      _ ->
        {s, effects} = disconnect(s)
        prepend(finish(%{s | spec: nil}, start_unknown(s), f), effects)
    end
  end

  defp continue(s, :started, {:error, %Error{code: code} = e}, f) do
    verified? =
      case e do
        %Error{
          stage: :start,
          retry: :never,
          detail: %{"operation" => op, "outcome" => outcome, "reason" => reason}
        } ->
          op == hex(s.active.op_id) and
            {code, reason, outcome} in [
              {:unsupported_capability, "startup_profile", "refused"},
              {:spawn_failed, "no_root_acquired", "refused"},
              {:spawn_failed, "no_root_acquired", "no_execution"}
            ]

        _ ->
          false
      end

    effects = if verified?, do: [:release_rejected], else: []

    prepend(
      finish(
        %{s | spec: nil},
        if(verified?,
          do: {:error, %{e | session_id: s.handle.id, operation_id: s.active.op_id}},
          else: start_unknown(s)
        ),
        f
      ),
      effects
    )
  end

  defp continue(s, {:status, purpose}, {:ok, v, _}, f) do
    case accept_snapshot(s, v) do
      {:ok, s, effects} ->
        prepend(status_result(s, purpose, f), effects)

      _ ->
        {s, effects} = disconnect(s)
        prepend(finish(s, error(:protocol_mismatch, :transport, :reconcile), f), effects)
    end
  end

  defp continue(s, {:write_offset, op, bytes}, {:ok, snap, _}, f) do
    case accept_snapshot(s, snap) do
      {:ok, s, effects} ->
        prepend(write_request(s, op, s.snapshot.accepted_input, bytes, f), effects)

      _ ->
        invalid_write(s, op, f)
    end
  end

  defp continue(s, {:write_result, op, offset, length}, {:ok, value, _}, f) do
    with {:ok, %{input_offset: ^offset, accepted_bytes: ^length} = receipt} <-
           WriteReceipt.decode(value, op),
         {:ok, latest} <- WriteReceipt.observe(s.latest_write, receipt) do
      finish(%{s | latest_write: latest}, {:ok, receipt}, f)
    else
      _ -> invalid_write(s, op, f)
    end
  end

  defp continue(s, {:write_status, op, mode}, {:ok, value, _}, f) do
    with {:ok, receipt} <- WriteReceipt.decode(value, op),
         {:ok, latest} <- WriteReceipt.observe(s.latest_write, receipt) do
      s = %{s | latest_write: latest}

      if mode == :wait and receipt.state == :accepted do
        park(s, f)
      else
        finish(s, {:ok, struct!(WriteStatus, Map.from_struct(receipt))}, f)
      end
    else
      _ -> invalid_write(s, op, f)
    end
  end

  defp continue(s, {:write_offset, op, _}, {:error, e}, f), do: write_error(s, e, op, f)
  defp continue(s, {:write_result, op, _, _}, {:error, e}, f), do: write_error(s, e, op, f)
  defp continue(s, {:write_status, op, _}, {:error, e}, f), do: write_error(s, e, op, f)

  defp continue(s, {:read, _, _, _}, {:error, %Error{code: :busy, retry: :safe}}, f),
    do: park(s, f)

  defp continue(s, {:read, channel, cursor, bytes}, {:ok, r, frames}, f) do
    value = Delivery.parse(channel, cursor, bytes, r, frames)

    finish(s, value, f)
  end

  defp continue(s, {:ack, channel, cursor}, {:ok, value, _}, f) do
    with %{"ack" => echo, "channel" => ^channel} <- value,
         true <- echo == Integer.to_string(cursor),
         {:ok, snap} <-
           Observation.acknowledge(s.snapshot, channel, cursor, value["terminal_retained_bytes"]) do
      effects =
        if s.lifetime == :terminate_on_vm_exit and snap.retained_bytes < s.snapshot.retained_bytes,
          do: [{:shrink, snap.retained_bytes}],
          else: []

      prepend(finish(%{s | snapshot: snap}, :ok, f), effects)
    else
      :defer -> finish(s, :ok, f)
      _ -> finish(s, error(:protocol_mismatch, :ack, :reconcile), f)
    end
  end

  defp continue(s, :ok, {:ok, _, _}, f), do: finish(s, :ok, f)

  defp continue(s, {:event_ack, seq}, {:ok, %{"event_seq" => seq}, _}, f),
    do: finish(s, :ok, f)

  defp continue(s, {:event_ack, _}, _, f),
    do: finish(s, error(:protocol_mismatch, :transport, :reconcile), f)

  defp continue(s, :internal, {:ok, value, frames}, f),
    do: continue(s, {:state_request, :cancel}, {:ok, value, frames}, f)

  defp continue(s, :internal, _, f), do: finish(s, :ok, f)
  defp continue(s, _, {:error, _} = e, f), do: finish(s, e, f)
  defp continue(s, _, _, f), do: finish(s, error(:protocol_mismatch, :transport, :reconcile), f)

  defp write_request(s, op, offset, bytes, f) do
    request(
      s,
      :write,
      <<op::binary, offset::64, bytes::binary>>,
      {:write_result, op, offset, byte_size(bytes)},
      :mutate,
      f
    )
  end

  defp invalid_write(s, op, f),
    do: write_error(s, Error.new(:protocol_mismatch, :write, :reconcile), op, f)

  defp write_error(s, e, op, f),
    do: finish(s, {:error, %{e | operation_id: op, session_id: s.handle.id}}, f)

  defp status_result(s, :public, f), do: finish(s, {:ok, s.snapshot}, f)

  defp status_result(s, {:wait, :root}, f) do
    if s.snapshot.root_exit, do: finish(s, {:ok, s.snapshot.root_exit}, f), else: park(s, f)
  end

  defp status_result(s, {:wait, :final}, f) do
    if s.snapshot.final, do: finish(s, {:ok, s.snapshot.final}, f), else: park(s, f)
  end

  defp status_result(s, :monitor, f) do
    if expired?(s, f) do
      finish(s, timeout_result(s), f)
    else
      ref = s.active.monitor_ref

      case Monitors.subscribe(s.monitors, ref, s.active.caller, s.snapshot) do
        {:ok, monitors, effects} ->
          prepend(finish(%{s | monitors: monitors}, {:ok, ref}, f), effects)

        {:error, _} = e ->
          finish(s, e, f)
      end
    end
  end

  defp status_result(s, :forget, f) do
    cond do
      expired?(s, f) ->
        finish(s, timeout_result(s), f)

      s.snapshot.phase != :finalized ->
        finish(s, error(:not_finalized, :forget), f)

      not cleanup_confirmed?(s.snapshot) ->
        finish(s, error(:cleanup_unconfirmed, :forget), f)

      true ->
        {s, effects} = disconnect(s)

        prepend(finish(s, :ok, f, true), effects)
    end
  end

  defp control_rank(:none), do: 0
  defp control_rank(:cancel), do: 1
  defp control_rank(:kill), do: 2

  defp accept_snapshot(s, v, required \\ :none) do
    case Observation.decode(s, v) do
      {:ok, snap} ->
        cond do
          s.snapshot != nil and s.snapshot.event_seq > snap.event_seq ->
            :stale

          control_rank(snap.control_request) < control_rank(required) ->
            :error

          s.snapshot != nil and
              control_rank(snap.control_request) < control_rank(s.snapshot.control_request) ->
            :error

          not Observation.advances?(s.snapshot, snap) ->
            :error

          true ->
            s = %{s | snapshot: snap}
            {s, telemetry} = final_telemetry(s, snap)

            {s, notices} =
              if snap.phase == :finalized do
                {monitors, effects} =
                  Monitors.notify(s.monitors, snap.event_seq, %Event{
                    tag: :finalized,
                    snapshot: snap
                  })

                {%{s | monitors: monitors}, effects}
              else
                {s, []}
              end

            shrink =
              if s.lifetime == :terminate_on_vm_exit and snap.phase == :finalized and
                   cleanup_confirmed?(snap), do: [{:shrink, snap.retained_bytes}], else: []

            {s, expiry} = if snap.phase == :finalized, do: direct_retention(s), else: {s, []}
            {:ok, s, telemetry ++ notices ++ shrink ++ expiry}
        end

      :error ->
        :error
    end
  end

  defp final_telemetry(%{cleanup_reported?: false} = s, %Status{
         phase: :finalized,
         final: %Result{} = result
       }) do
    {confirmation, reason} =
      case result.cleanup do
        {:confirmed, strength} -> {:confirmed, strength}
        {:unconfirmed, reason, _} -> {:unconfirmed, reason}
      end

    measurements = %{elapsed_ms: result.elapsed_ms}

    {%{s | cleanup_reported?: true},
     [
       {:telemetry, [:sub, :cleanup, :stop], measurements,
        %{confirmation: confirmation, reason: reason, lifetime: s.lifetime}}
     ]}
  end

  defp final_telemetry(s, _), do: {s, []}

  defp cleanup_confirmed?(%Status{cleanup: {:confirmed, _}}), do: true
  defp cleanup_confirmed?(_), do: false

  defp adopt(s, owner) do
    token = s.serial + 1

    {%{s | serial: token, owner: if(owner, do: %{pid: owner, token: token})},
     [{:watch_owner, owner, token}]}
  end

  # Expiry is local retention policy, not a process lifecycle transition. The
  # direct guardian also enforces a native monotonic expiry after finalization.
  defp direct_retention(
         %{snapshot: %Status{final: %Result{}, cleanup: {:unconfirmed, _, _}}} = s
       ),
       do: {s, []}

  defp direct_retention(%{lifetime: :terminate_on_vm_exit, retention_scheduled?: false} = s) do
    {%{s | retention_scheduled?: true}, [{:schedule, :expire_direct, s.retention_ms}]}
  end

  defp direct_retention(s), do: {s, []}

  defp stale(s) do
    snapshot = if s.snapshot, do: %{s.snapshot | freshness: :stale}, else: nil
    %{s | connection: nil, snapshot: snapshot, event_ack: nil}
  end

  defp disconnect(s) do
    effects = if s.connection, do: [{:close, s.connection.generation}], else: []
    prepend(disconnected_waiters(stale(s)), effects)
  end

  defp disconnected_waiters(s) do
    effects =
      Enum.map(s.waiting, fn {id, _} ->
        {:finish, id, connection_error(s)}
      end)

    {%{s | waiting: %{}}, effects}
  end

  # One outstanding event window wakes parked callers. If a newer event
  # arrived during a request, retry once rather than losing that wakeup.
  defp park(s, f) do
    cond do
      expired?(s, f) ->
        finish(s, timeout_result(s), f)

      is_nil(s.connection) ->
        finish(s, connection_error(s), f)

      s.last_event > Map.get(s.active, :observed_event, -1) ->
        {%{s | active: nil, queue: s.queue ++ [s.active]}, []}

      true ->
        {%{s | active: nil, waiting: Map.put(s.waiting, s.active.id, s.active)}, []}
    end
  end

  defp finish(s, result, f, stop? \\ false) do
    {s, effects} =
      case result do
        {:error, %Error{code: :protocol_mismatch}} -> disconnect(s)
        _ -> {s, []}
      end

    prepend(finish_call(s, result, f, stop?), effects)
  end

  defp finish_call(s, result, f, stop?) do
    call = s.active

    # A native launch rejection with cleanup evidence belongs to an existing
    # guardian. Keep its connection until it publishes the immutable result.
    # Pre-START or ambiguous transport failures cannot be treated as that result.
    retain_launch_failure? =
      call.sent_start? and s.connection != nil and
        match?({:error, %Error{stage: :spawn, detail: %{"cleanup" => _}}}, result)

    stop? =
      stop? or
        (match?({:independent_connect, _}, call.op) and call.sent? and expired?(s, f)) or
        (call.op == :start and s.lifetime == :terminate_on_vm_exit and
           (expired?(s, f) or (match?({:error, _}, result) and not retain_launch_failure?)))

    effects =
      cond do
        is_nil(call.id) -> []
        call.abandoned? -> [{:release, call.id}]
        expired?(s, f) -> [{:finish, call.id, timeout_result(s)}]
        true -> [{:finish, call.id, result}]
      end

    s = %{s | active: nil, stopping?: stop?}
    {s, if(stop?, do: [:stop | effects], else: effects)}
  end

  defp timeout_result(%{active: %{op: :start, sent_start?: true}} = s), do: start_unknown(s)

  defp timeout_result(%{active: %{op: {:independent_start, _}, sent_start?: true}} = s),
    do: start_unknown(s)

  defp timeout_result(%{active: %{sent?: sent} = call} = s) do
    op_id =
      case call.op do
        {kind, op} when kind in [:op_status, :await_write] -> op
        {:write, _, opts} -> Keyword.get(opts, :op_id, call.op_id)
        {:independent_start, _} -> s.anchor.operation_id
        :reconcile_start -> s.anchor.operation_id
        _ -> nil
      end

    {:error,
     %{
       Error.new(:timeout, :request, if(sent, do: :reconcile, else: :safe))
       | session_id: s.handle.id,
         operation_id: op_id
     }}
  end

  defp bind_start(s, e), do: %{e | session_id: s.handle.id, operation_id: s.anchor.operation_id}

  defp start_unknown(%{lifetime: :independent} = s),
    do: {:error, bind_start(s, Error.new(:outcome_unknown, :start, :reconcile))}

  defp start_unknown(s),
    do: {:error, %{Error.new(:outcome_unknown, :start, :reconcile) | session_id: s.handle.id}}

  defp connection_error(%{lifetime: :independent}),
    do: error(:unreachable, :transport, :reconcile)

  defp connection_error(_), do: error(:guardian_lost, :transport, :reconcile)

  defp expired?(s, f), do: s.active.abandoned? or s.active.deadline <= f.now

  defp prepend({s, effects}, previous), do: {s, previous ++ effects}
  defp cursor?(n), do: is_integer(n) and n >= 0 and n <= @max_cursor
  defp error(code, stage, retry \\ :never), do: {:error, Error.new(code, stage, retry)}
  defp hex(b), do: Base.encode16(b, case: :lower)
end
