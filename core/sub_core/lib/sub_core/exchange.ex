defmodule SubCore.Exchange do
  @moduledoc false
  alias SubCore.Contract.{Channel, Cursor, Error, Event, Result}
  alias SubCore.Contract.Status
  require Cursor

  alias SubCore.{Delivery, Monitors, Observation}
  import SubCore.Calls

  @control_fields ~w(lease namespace_id session_id incarnation phase pid containment_actual root_exit final startup_operation startup_failure cleanup accepted_input written_input stdin_closed event_seq stdin_close_requested control_request stop_reason attachment_epoch attached freshness streams retained_bytes interaction capabilities)
  @event_tags ~w(snapshot finalized monitor_overrun)a

  # Only client coordination is kept here. Process phase, final result, stream
  # offsets and attachment epoch are observations, never locally advanced.
  def new(config) do
    %{
      handle: config.handle,
      expected: expected(config),
      lifetime: config.lifetime,
      anchor: config[:anchor],
      start_state: :disabled,
      acquisition: :not_acquired,
      start_operation: nil,
      spec: config[:spec],
      owner_death: config[:owner_death] || :detach,
      owner: nil,
      owner_action: nil,
      connection: nil,
      last_disconnect: nil,
      snapshot: nil,
      latest_write: nil,
      queue: [],
      waiting: %{},
      active: nil,
      flight: nil,
      stop_flight: nil,
      progress_flight: nil,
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

  defp reduce(s, {:submitted, token}, _), do: {submitted(s, token), []}

  defp reduce(s, {:command, id, caller, op, deadline}, f) do
    cond do
      match?({:independent_connect, _}, op) and deadline <= f.now ->
        {s, [{:finish, id, error(:timeout, :attach, :safe)}]}

      op == :start and not is_nil(s.spec) and deadline <= f.now ->
        {%{s | stopping?: true},
         [:release_unstarted, :stop, {:finish, id, error(:timeout, :request, :safe)}]}

      true ->
        enqueue_call(s, id, caller, op, deadline, f)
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

  defp reduce(%{progress_flight: {call, flight}} = s, {:expire, id, reason}, _f)
       when call.id == id do
    effects =
      if reason == :timeout and not call.abandoned?,
        do: [{:reply, id, timeout_result(%{s | active: call})}],
        else: []

    {%{s | progress_flight: {%{call | abandoned?: true}, flight}}, effects}
  end

  defp reduce(s, {:expire, id, reason}, _f), do: expire(s, id, reason)

  defp reduce(
         %{stop_flight: {call, %{token: token} = flight}} = s,
         {:completed, token, result, link},
         facts
       ) do
    ordinary = {s.active, s.flight}

    {next, effects} =
      reduce(
        %{s | active: call, flight: flight, stop_flight: nil},
        {:completed, token, result, link},
        facts
      )

    {active, original_flight} = ordinary
    {%{next | active: active, flight: original_flight}, effects}
  end

  defp reduce(
         %{progress_flight: {call, %{token: token} = flight}} = s,
         {:completed, token, result, link},
         facts
       ) do
    ordinary = {s.active, s.flight}

    {next, effects} =
      reduce(
        %{s | active: call, flight: flight, progress_flight: nil},
        {:completed, token, result, link},
        facts
      )

    {active, original_flight} = ordinary
    {%{next | active: active, flight: original_flight}, effects}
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
        connected(s, generation, result, next, f)

      :connect ->
        result =
          case result do
            {:ok, snapshot} -> {:ok, snapshot, 1}
            error -> error
          end

        connected(s, token, result, next, f)

      {:request, generation, _, _} ->
        {s, effects, result} = complete_request(s, generation, result, link)
        prepend(continue(s, next, result, f), effects)

      _ ->
        {s, effects} = if link == :disconnected, do: disconnected_waiters(stale(s)), else: {s, []}
        prepend(continue(s, next, result, f), effects)
    end
  end

  defp reduce(s, {:completed, _, _, _}, _f), do: {s, []}

  defp reduce(%{connection: %{generation: gen}} = s, {:down, gen, reason}, _f) do
    disconnected_waiters(stale(%{s | last_disconnect: %{operation: :control, reason: reason}}))
  end

  defp reduce(
         %{retention_scheduled?: true} = s,
         :expire_direct,
         _f
       ),
       do: {%{s | stopping?: true}, [:stop]}

  defp reduce(s, :expire_direct, _f), do: {s, []}
  defp reduce(s, {:down, _, _}, _f), do: {s, []}

  defp reduce(
         %{connection: %{generation: gen, epoch: epoch}} = s,
         {:event, gen, epoch,
          %{"event_seq" => seq, "tag" => tag, "snapshot" => snapshot} = value},
         _f
       )
       when is_integer(seq) and seq >= 0 and is_map(snapshot) do
    with true <- snapshot["event_seq"] === seq,
         {:ok, s, effects} <- accept_snapshot(s, snapshot, :none, :event) do
      snap = s.snapshot

      tag =
        if s.lifetime != :independent and snap.phase == :finalized,
          do: :finalized,
          else: Enum.find(@event_tags, :monitor_overrun, &(Atom.to_string(&1) == tag))

      event = %Event{tag: tag, snapshot: snap, detail: value["data"]}
      {monitors, notices} = Monitors.notify(s.monitors, seq, event)

      s = %{s | monitors: monitors, event_ack: {gen, seq}, last_event: seq}
      {resume_waiters(s), effects ++ notices}
    else
      :stale ->
        {%{s | event_ack: {gen, seq}}, []}

      _ ->
        disconnect(%{
          s
          | last_disconnect: %{operation: :event, reason: :invalid_snapshot, event_seq: seq}
        })
    end
  end

  defp reduce(%{connection: %{generation: gen}} = s, {:event, gen, _, _}, _f),
    do: disconnect(%{s | last_disconnect: %{operation: :event, reason: :invalid_event}})

  defp reduce(s, {:event, _, _, _}, _f), do: {s, []}

  defp reduce(%{owner: %{token: token}, lifetime: :independent} = s, {:owner_down, token}, _),
    do: {%{s | owner: nil}, []}

  defp reduce(%{owner: %{token: token}} = s, {:owner_down, token}, _f) do
    action = if s.owner_death == :terminate, do: :cancel, else: :detach
    {%{s | owner: nil, owner_action: action}, []}
  end

  defp reduce(s, {:owner_down, _}, _f), do: {s, []}

  defp reduce(s, {:monitor_down, ref, pid}, _f) do
    {monitors, effects} = Monitors.remove(s.monitors, ref, pid)
    {%{s | monitors: monitors}, effects}
  end

  defp complete_request(s, generation, result, link) do
    current? = match?(%{generation: ^generation}, s.connection)

    result =
      if not current? and match?({:ok, _, _}, result),
        do: error(:stale_attachment, :transport, :reconcile),
        else: result

    {s, effects} = if link == :disconnected, do: disconnected_waiters(stale(s)), else: {s, []}
    {s, effects, result}
  end

  defp connected(s, generation, {:ok, snapshot, epoch}, next, f)
       when is_integer(epoch) and epoch > 0 do
    s = %{
      s
      | connection: %{generation: generation, epoch: epoch},
        event_ack: nil,
        last_disconnect: nil
    }

    case accept_snapshot(s, snapshot) do
      {:ok, s, effects} ->
        prepend(continue(s, next, {:ok, s.snapshot}, f), effects)

      _ ->
        {s, effects} = disconnect(s)
        prepend(continue(s, next, error(:protocol_mismatch, :attach), f), effects)
    end
  end

  defp connected(s, _, {:error, _} = e, next, f), do: continue(stale(s), next, e, f)

  defp pump(%{stopping?: true} = s, _), do: {s, []}
  # A protected monotone stop may overtake an ordinary data exchange or a
  # pending START. Its fixed correlation slot does not complete the original
  # operation or turn an accepted write into a negative result.
  defp pump(%{active: nil, flight: nil, stop_flight: {call, flight}} = s, _) do
    {%{s | active: call, flight: flight, stop_flight: nil}, []}
  end

  defp pump(%{active: nil, flight: nil, progress_flight: {call, flight}} = s, _) do
    {%{s | active: call, flight: flight, progress_flight: nil}, []}
  end

  defp pump(
         %{
           lifetime: :independent,
           progress_flight: nil,
           connection: %{generation: generation},
           flight: %{action: {:request, generation, kind, _}},
           active: active
         } = s,
         facts
       )
       when kind != :ping do
    case Enum.split_while(s.queue, fn call -> not match?({:renew, _}, call.op) end) do
      {before, [%{op: {:renew, _}, generation: ^generation} = progress | after_progress]}
      when progress.deadline > facts.now ->
        {next, effects} =
          command(
            %{s | active: progress, flight: nil, queue: before ++ after_progress},
            progress.op,
            facts
          )

        {%{next | active: active, flight: s.flight, progress_flight: {next.active, next.flight}},
         effects}

      _ ->
        pump_without_progress(s, facts)
    end
  end

  defp pump(s, facts), do: pump_without_progress(s, facts)

  defp pump_without_progress(
         %{
           stop_flight: nil,
           connection: %{generation: gen},
           flight: %{action: {:request, gen, current, _}},
           active: active,
           queue: [%{op: {:control, kind, _}} = stop | rest]
         } = s,
         f
       )
       when kind in [:cancel, :kill] and current not in [:cancel, :kill] and
              active.op != :forget and stop.deadline > f.now and stop.generation == gen do
    if current == :snapshot and match?({:write, _, _}, active.op) do
      {s, []}
    else
      {next, effects} = command(%{s | active: stop, flight: nil, queue: rest}, stop.op, f)

      {%{next | active: active, flight: s.flight, stop_flight: {next.active, next.flight}},
       effects}
    end
  end

  defp pump_without_progress(%{active: active} = s, _) when not is_nil(active), do: {s, []}
  defp pump_without_progress(%{flight: flight} = s, _) when not is_nil(flight), do: {s, []}

  defp pump_without_progress(%{owner_action: action} = s, f) when not is_nil(action) do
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

  defp pump_without_progress(%{event_ack: {gen, seq}, connection: %{generation: gen}} = s, f) do
    s = internal(%{s | event_ack: nil}, :native_ack, f)
    request(s, :event_ack, %{event_seq: seq}, {:event_ack, seq}, :local, f)
  end

  defp pump_without_progress(%{queue: [call | rest]} = s, f) do
    s = %{s | active: call, queue: rest}

    {s, effects} =
      cond do
        expired?(s, f) ->
          finish(s, timeout_result(s), f)

        s.connection && call.generation != s.connection.generation ->
          finish(s, error(:stale_attachment, :request, :safe), f)

        true ->
          command(s, call.op, f)
      end

    prepend(pump(s, f), effects)
  end

  defp pump_without_progress(s, _), do: {s, []}

  defp command(%{connection: nil, lifetime: :independent} = s, {:independent_connect, mode}, f) do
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
            ~s(","spec_digest":") <>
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

  defp command(%{lifetime: :independent} = s, {:renew, n}, f),
    do:
      request(
        s,
        :ping,
        %{renew: true, renewal_seq: Integer.to_string(n), session_id: hex(s.handle.id)},
        {:renew, n},
        :mutate,
        f
      )

  defp command(%{lifetime: :independent} = s, :reconcile_start, f) do
    request(s, :op_status, %{op_id: hex(s.anchor.operation_id)}, :reconciled_start, :observe, f)
  end

  defp command(%{lifetime: :independent} = s, :disconnect_independent, f) do
    {s, effects} = disconnect(s)
    prepend(finish(s, :ok, f, true), effects)
  end

  defp command(s, :start, f) do
    if s.spec do
      {s, effects} = adopt(s, s.spec.owner)
      prepend(run(put_in(s.active.sent?, true), :connect, :start_connected), effects)
    else
      finish(s, error(:session_exists, :start, :reconcile), f)
    end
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
        dispatch(s, kind, payload, next, policy)

      true ->
        continue(s, next, connection_error(s), f)
    end
  end

  defp continue(s, {:requested, _, _, next, _}, result, f), do: continue(s, next, result, f)

  defp continue(s, {:renew, n}, {:ok, value, _}, f) do
    if value["renewal_seq"] == Integer.to_string(n) and value["lease_state"] == "active" and
         value["remaining_ms"] in 0..300_000,
       do: finish(s, {:ok, value}, f),
       else: finish(s, error(:protocol_mismatch, :renew, :reconcile), f)
  end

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
          s = %{s | start_state: :resolved}

          result =
            if kind == :reconciled_start and is_integer(s.snapshot.pid) and
                 s.snapshot.interaction["selected"] do
              request(
                s,
                :bind_data,
                %{remaining_ms: min(10_000, max(1, s.active.deadline - f.now))},
                {:rebound_start, s.snapshot},
                :observe,
                f
              )
            else
              finish(s, {:ok, s.snapshot}, f)
            end

          prepend(result, effects)
        else
          prepend(finish(s, start_unknown(s), f), effects)
        end

      _ ->
        {s, effects} = disconnect(s)
        prepend(finish(s, start_unknown(s), f), effects)
    end
  end

  defp continue(s, {:rebound_start, snapshot}, {:ok, %{"data_ready" => true}, []}, f),
    do: finish(s, {:ok, snapshot}, f)

  defp continue(s, {:rebound_start, _}, {:error, %Error{} = error}, f),
    do: finish(s, {:error, bind_start(s, error)}, f)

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
        %{"stdin_close_requested" => true, "stdin_closed" => closed, "accepted_input" => offset} =
          value

        Cursor.parse(offset)
        is_boolean(closed)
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
    case accept_snapshot(s, value, kind) do
      {:ok, s, effects} ->
        prepend(finish(s, {:ok, Map.take(value, @control_fields)}, f), effects)

      _ ->
        finish(s, error(:protocol_mismatch, :control, :reconcile), f)
    end
  end

  defp continue(s, {:state_request, _}, {:error, e}, f),
    do: finish(s, {:error, %{e | operation_id: nil, session_id: s.handle.id}}, f)

  # The prepared snapshot belongs to this attachment. A separate probe can be stale.
  defp continue(%{spec: %{native: %{terminal: grid}}} = s, :start_connected, {:ok, prepared}, f) do
    cap = prepared.capabilities

    if prepared.phase == :prepared and cap.supported == true and
         cap.terminal_revision === grid.revision and
         {cap.platform, cap.terminal} in [{:linux, :unix_pty}, {:windows, :conpty}] do
      send_start(s, f)
    else
      prepend(finish(s, error(:unsupported_capability, :start), f), [:release_unstarted])
    end
  end

  defp continue(s, :start_connected, {:ok, _}, f), do: send_start(s, f)

  defp continue(s, :started, {:ok, v, _}, f) do
    case accept_snapshot(s, v) do
      {:ok, %{snapshot: %{phase: phase, pid: pid}} = s, effects}
      when is_integer(pid) and phase in [:running, :finalizing, :finalized] and
             :erlang.map_get("startup_failure", v) == nil ->
        prepend(
          finish(%{s | spec: nil, acquisition: :acquired_or_pending}, {:ok, s.handle}, f),
          effects
        )

      _ ->
        {s, effects} = disconnect(s)
        prepend(finish(%{s | spec: nil}, start_unknown(s), f), effects)
    end
  end

  defp continue(s, :started, {:error, %Error{code: code} = e}, f) do
    # Classify custody before constructing the public error. A live failed
    # launch still owns cleanup; transport ambiguity never becomes rejection.
    disposition =
      acquisition(s, e, code)

    s = %{s | spec: nil, acquisition: disposition}
    effects = if disposition == :not_acquired, do: [:release_rejected], else: []

    result =
      case disposition do
        :not_acquired ->
          {:error, %{e | session_id: s.handle.id, operation_id: s.start_operation}}

        :acquired_or_pending ->
          {:error,
           %{e | session_id: s.handle.id, operation_id: s.start_operation, retry: :reconcile}}

        :unknown ->
          start_unknown(s)
      end

    prepend(finish(s, result, f), effects)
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

  defp continue(s, step, {:ok, value, _}, f)
       when elem(step, 0) in [:write_result, :write_status] do
    case observe_write(s, step, value) do
      {:ok, s, reply} -> finish(s, {:ok, reply}, f)
      {:park, s} -> park(s, f)
      {:error, op} -> invalid_write(s, op, f)
    end
  end

  defp continue(s, {:write_offset, op, _}, {:error, e}, f), do: write_error(s, e, op, f)
  defp continue(s, {:write_result, op, _, _}, {:error, e}, f), do: write_error(s, e, op, f)
  defp continue(s, {:write_status, op, _}, {:error, e}, f), do: write_error(s, e, op, f)

  defp continue(s, {:read, _, _, _}, {:error, %Error{code: :busy, retry: :safe}}, f),
    do: park(s, f)

  defp continue(s, {:read, channel, cursor, bytes}, {:ok, _r, frames}, f) do
    value = Delivery.parse(channel, cursor, bytes, frames)

    finish(s, value, f)
  end

  defp continue(s, {:ack, channel, cursor}, {:ok, value, _}, f) do
    with %{"ack" => echo, "channel" => ^channel} <- value,
         true <- echo == Integer.to_string(cursor),
         {:ok, snap} <-
           Observation.acknowledge(s.snapshot, channel, cursor, value) do
      effects =
        if s.lifetime != :independent and snap.retained_bytes < s.snapshot.retained_bytes,
          do: [{:shrink, snap}],
          else: []

      prepend(finish(%{s | snapshot: snap}, :ok, f), effects)
    else
      :defer -> finish(s, :ok, f)
      _ -> finish(s, error(:protocol_mismatch, :ack, :reconcile), f)
    end
  end

  defp continue(s, :forget_settled, {:ok, %{"await_settlement" => true} = echo, _}, f)
       when map_size(echo) == 1 do
    if expired?(s, f), do: finish(s, timeout_result(s), f), else: forget(s, f)
  end

  defp continue(s, :ok, {:ok, _, _}, f), do: finish(s, :ok, f)

  defp continue(s, {:event_ack, seq}, {:ok, %{"event_seq" => seq}, _}, f),
    do: finish(s, :ok, f)

  defp continue(s, {:event_ack, seq}, result, f) do
    reason =
      case result do
        {:error, %Error{detail: %{reason: reason}}} -> reason
        {:error, %Error{code: code}} -> code
        _ -> :protocol_mismatch
      end

    loss = %{operation: :event_ack, reason: reason, event_seq: seq}

    finish(
      %{s | last_disconnect: s.last_disconnect || loss},
      error(:protocol_mismatch, :transport, :reconcile),
      f
    )
  end

  defp continue(s, :internal, {:ok, value, frames}, f),
    do: continue(s, {:state_request, :cancel}, {:ok, value, frames}, f)

  defp continue(s, :internal, _, f), do: finish(s, :ok, f)
  defp continue(s, _, {:error, _} = e, f), do: finish(s, e, f)
  defp continue(s, _, _, f), do: finish(s, error(:protocol_mismatch, :transport, :reconcile), f)

  defp acquisition(s, e, code) do
    case e do
      %Error{detail: %{effect: :not_applied}} ->
        :not_acquired

      %Error{
        stage: :start,
        retry: :never,
        detail: %{"operation" => op, "outcome" => outcome, "reason" => reason}
      } ->
        cond do
          op != hex(s.start_operation) ->
            :unknown

          {code, reason, outcome} in [
            {:unsupported_capability, "startup_profile", "refused"},
            {:spawn_failed, "no_root_acquired", "refused"},
            {:spawn_failed, "no_root_acquired", "no_execution"}
          ] ->
            :not_acquired

          outcome in ["acquired", "uncertain"] and not is_nil(s.connection) ->
            :acquired_or_pending

          true ->
            :unknown
        end

      _ ->
        :unknown
    end
  end

  defp write_request(s, op, offset, bytes, f) when Cursor.chunk(offset, byte_size(bytes)) do
    request(
      s,
      :write,
      <<op::binary, offset::64, bytes::binary>>,
      {:write_result, op, offset, byte_size(bytes)},
      :mutate,
      f
    )
  end

  defp write_request(s, op, _, _, f), do: write_error(s, Error.new(:invalid_spec, :write), op, f)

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

      s.lifetime == :independent ->
        # The final snapshot can precede durable native settlement. Use the
        # same correlated barrier as management reclaim before releasing custody.
        request(s, :ping, %{await_settlement: true}, :forget_settled, :observe, f)

      true ->
        forget(s, f)
    end
  end

  defp forget(s, f) do
    {s, effects} = disconnect(s)
    prepend(finish(s, :ok, f, true), effects)
  end

  defp send_start(s, f) do
    spec = s.spec
    payload = %{op_id: hex(s.active.op_id), spec: spec.native, spec_digest: f.spec_digest}

    request(
      %{put_in(s.expected.operation, hex(s.active.op_id)) | start_operation: s.active.op_id},
      :start,
      payload,
      :started,
      :local,
      f
    )
  end

  defp accept_snapshot(s, v, required \\ :none, source \\ :request) do
    transport =
      cond do
        s.handle.mode in [:remote_direct, :remote_independent] -> "agent_tls"
        s.lifetime != :independent -> "port"
        v["capabilities"]["platform"] == "windows" -> "local_pipe"
        true -> "local_socket"
      end

    case Observation.decode(s, v, transport) do
      {:ok, raw} ->
        snap = Status.from_wire(raw)

        case advance(s, snap, required) do
          :stale when source == :request ->
            if control_rank(snap.control_request) >= control_rank(required) and
                 Observation.advances?(snap, s.snapshot), do: {:ok, s, []}, else: :error

          result ->
            result
        end

      :error ->
        :error
    end
  end

  defp advance(s, snap, required) do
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
        publish_snapshot(s, snap)
    end
  end

  defp publish_snapshot(s, snap) do
    s = %{s | snapshot: snap}
    {s, telemetry} = final_telemetry(s, snap)

    if s.lifetime != :independent and snap.phase == :finalized do
      {monitors, notices} =
        Monitors.notify(s.monitors, snap.event_seq, %Event{tag: :finalized, snapshot: snap})

      shrink = if cleanup_confirmed?(snap), do: [{:shrink, snap}], else: []
      {s, expiry} = direct_retention(%{s | monitors: monitors})
      # Persist the exact validated proof before any external notice.
      {:ok, s, shrink ++ telemetry ++ notices ++ expiry}
    else
      {:ok, s, telemetry}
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
       {:telemetry, [if(s.lifetime == :independent, do: :sub_ind, else: :sub), :cleanup, :stop],
        measurements, %{confirmation: confirmation, reason: reason, lifetime: s.lifetime}}
     ]}
  end

  defp final_telemetry(s, _), do: {s, []}

  defp cleanup_confirmed?(%Status{cleanup: {:confirmed, _}}), do: true
  defp cleanup_confirmed?(_), do: false

  # Expiry is local retention policy, not a process lifecycle transition. The
  # direct guardian also enforces a native monotonic expiry after finalization.
  defp direct_retention(
         %{snapshot: %Status{final: %Result{}, cleanup: {:unconfirmed, _, _}}} = s
       ),
       do: {s, []}

  defp direct_retention(%{retention_scheduled?: false} = s) do
    {%{s | retention_scheduled?: true}, [{:schedule, :expire_direct, s.retention_ms}]}
  end

  defp direct_retention(s), do: {s, []}

  defp disconnect(s), do: disconnect(s, connection_error(s))
  defp disconnected_waiters(s), do: disconnected_waiters(s, connection_error(s))

  # One outstanding event window wakes parked callers. If a newer event
  # arrived during a request, retry once rather than losing that wakeup.
  defp park(s, f) do
    cond do
      expired?(s, f) ->
        finish(s, timeout_result(s), f)

      is_nil(s.connection) ->
        finish(s, connection_error(s), f)

      true ->
        park_call(s)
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
    expired = expired?(s, f)

    retain_custody? =
      match?(%{acquisition: :acquired_or_pending, connection: conn} when not is_nil(conn), s)

    stop? =
      stop? or (match?({:independent_connect, _}, call.op) and call.sent? and expired) or
        (call.op == :start and not retain_custody? and
           (expired or match?({:error, _}, result)))

    finish_call(s, result, f, stop?, if(expired, do: timeout_result(s)))
  end

  defp timeout_result(%{active: %{op: {:independent_start, _}, sent_start?: true}} = s),
    do: start_unknown(s)

  defp timeout_result(%{active: %{op: :start, sent_start?: true}} = s), do: start_unknown(s)

  defp timeout_result(%{active: %{sent?: sent} = call} = s) do
    op_id =
      case call.op do
        {kind, op} when kind in [:op_status, :await_write] -> op
        :reconcile_start -> s.anchor.operation_id
        {:independent_start, _} -> s.anchor.operation_id
        {:write, _, opts} -> Keyword.get(opts, :op_id, call.op_id)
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
    do:
      {:error,
       %{
         Error.new(:outcome_unknown, :start, :reconcile)
         | session_id: s.handle.id,
           operation_id: s.start_operation || s.active.op_id
       }}

  defp connection_error(%{lifetime: :independent, last_disconnect: loss}) do
    detail = if loss, do: %{last_disconnect: loss}, else: %{}
    {:error, Error.new(:unreachable, :transport, :reconcile, detail)}
  end

  defp connection_error(_), do: error(:guardian_lost, :transport, :reconcile)

  defp expected(%{lifetime: :independent} = config) do
    a = config[:anchor]

    %{
      platform: config[:platform],
      scope: nil,
      limit: if(a, do: a.bytes, else: 67_108_864),
      channels: nil,
      operation: a && hex(a.operation_id)
    }
  end

  defp expected(config) do
    n = config[:spec] && config.spec.native

    %{
      platform: config[:platform],
      scope: n && Atom.to_string(n.containment),
      limit: if(n, do: n.output_bytes, else: 67_108_864),
      channels: n && for(c <- [:stdout, :stderr], n[c] == :capture, do: Atom.to_string(c)),
      operation: nil
    }
  end
end
