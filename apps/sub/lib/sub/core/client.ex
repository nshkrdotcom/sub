defmodule Sub.Core.Client do
  @moduledoc false
  alias Sub.Contract.{
    Channel,
    Cursor,
    Error,
    Event,
    ReadResult,
    Result,
    Stats,
    Status,
    WriteReceipt,
    WriteStatus
  }

  alias Sub.Core.{Delivery, Metrics, Monitors}
  @max_cursor 18_446_744_073_709_551_615
  @detach_reconnect_ms 1000
  @event_tags ~w(started attachment_changed stdin_closed stream_closed root_exited cancellation_stage containment_finalized finalized recovery_required gap monitor_overrun)a

  # Only client coordination is kept here. Process phase, final result, stream
  # offsets and attachment epoch are observations, never locally advanced.
  def new(config) do
    %{
      handle: config.handle,
      lifetime: config.lifetime,
      spec: config[:spec],
      owner_death: config[:owner_death] || :detach,
      owner: nil,
      owner_action: nil,
      connection: nil,
      snapshot: nil,
      snapshot_generation: nil,
      delivered: %{},
      queue: [],
      waiting: %{},
      active: nil,
      flight: nil,
      serial: 0,
      retry: nil,
      monitors: %{},
      poll: nil,
      poll_due?: false,
      sample_metrics?: config[:sample_metrics] == true,
      metrics_timer: nil,
      metrics_due?: false,
      native_events?: false,
      event_ack: nil,
      cleanup_reported?: false,
      retention_scheduled?: false,
      retention_ms: retention_ms(config[:spec]),
      detached?: false,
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
    {s, timers} = poll_timer(s)
    {s, metrics} = metrics_timer(s)
    {s, effects ++ pending ++ timers ++ metrics}
  end

  defp reduce(s, {:command, id, caller, op, deadline}, f) do
    active_count = if s.active && s.active.id, do: 1, else: 0

    cond do
      deadline <= f.now ->
        {s, [{:finish, id, error(:timeout, :request, :safe)}]}

      length(s.queue) + map_size(s.waiting) + active_count >= 64 ->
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

        {%{s | queue: s.queue ++ [call]}, []}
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

  defp reduce(s, {:expire, id, reason}, _f) do
    effect =
      if reason == :timeout,
        do: {:finish, id, error(:timeout, :request, :safe)},
        else: {:release, id}

    case Map.pop(s.waiting, id) do
      {%{token: token}, waiting} ->
        {%{s | waiting: waiting}, [{:cancel_timer, {:wake, id, token}}, effect]}

      {nil, _} ->
        case Enum.split_with(s.queue, &(&1.id == id)) do
          {[_], rest} -> {%{s | queue: rest}, [effect]}
          _ -> {s, []}
        end
    end
  end

  defp reduce(s, {:wake, id, token}, _f) do
    case s.waiting do
      %{^id => %{token: ^token, call: call}} ->
        {%{s | waiting: Map.delete(s.waiting, id), queue: s.queue ++ [call]}, []}

      _ ->
        {s, []}
    end
  end

  defp reduce(
         %{flight: %{token: token, continuation: next, action: action}} = s,
         {:completed, token, result, link},
         f
       ) do
    s = %{s | flight: nil}

    case action do
      {:connect, generation, takeover} ->
        {:connecting, next, retry_until} = next

        case result do
          {:ok, snapshot, epoch} when is_integer(epoch) and epoch > 0 ->
            s = %{
              s
              | connection: %{generation: generation, epoch: epoch},
                native_events?: false,
                event_ack: nil,
                detached?: false
            }

            case accept_snapshot(s, snapshot) do
              {:ok, s, effects} ->
                prepend(continue(s, next, {:ok, s.snapshot}, f), effects)

              :error ->
                {s, effects} = disconnect(s)
                prepend(continue(s, next, error(:protocol_mismatch, :attach), f), effects)
            end

          {:error, %Error{code: :attachment_busy, retry: :safe}} = e when not takeover ->
            retry_detached_connect(stale(s), next, retry_until, e, f)

          {:error, _} = e ->
            continue(stale(s), next, e, f)
        end

      {:request, generation, _, _} ->
        current? = match?(%{generation: ^generation}, s.connection)

        result =
          if not current? and match?({:ok, _, _}, result),
            do: error(:stale_attachment, :transport, :reconcile),
            else: result

        s = if link == :disconnected, do: stale(s), else: s
        continue(s, next, result, f)

      _ ->
        s = if link == :disconnected, do: stale(s), else: s
        continue(s, next, result, f)
    end
  end

  defp reduce(s, {:completed, _, _, _}, _f), do: {s, []}

  defp reduce(%{retry: %{token: token, request: req}} = s, {:retry, token}, f) do
    {kind, payload, next, policy} = req
    request(%{s | retry: nil}, kind, payload, next, policy, f)
  end

  defp reduce(%{retry: %{token: token, connect: {next, until, error}}} = s, {:retry, token}, f) do
    s = %{s | retry: nil}

    if f.now < until do
      connect(s, false, next, until, f)
    else
      continue(s, next, error, f)
    end
  end

  defp reduce(s, {:retry, _}, _f), do: {s, []}

  defp reduce(%{connection: %{generation: gen}} = s, {:down, gen}, _f),
    do: direct_retention(stale(s))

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
    with true <- snapshot["event_seq"] == seq,
         {:ok, snap} <- decode_snapshot(s, snapshot),
         {:ok, s, effects} <- accept_snapshot(s, snapshot) do
      tag =
        if snap.phase == :finalized,
          do: :finalized,
          else: Enum.find(@event_tags, :monitor_overrun, &(Atom.to_string(&1) == tag))

      event = %Event{tag: tag, snapshot: snap, detail: value["data"]}
      {monitors, notices} = Monitors.notify(s.monitors, seq, event)
      telemetry = if tag == :cancellation_stage, do: cancel_telemetry(value["data"]), else: []

      {%{s | monitors: monitors, native_events?: true, event_ack: {gen, seq}},
       effects ++ notices ++ telemetry}
    else
      _ -> disconnect(s)
    end
  end

  defp reduce(%{connection: %{generation: gen}} = s, {:event, gen, _, _}, _f), do: disconnect(s)
  defp reduce(s, {:event, _, _, _}, _f), do: {s, []}

  defp reduce(%{owner: %{token: token}} = s, {:owner_down, token}, f) do
    action = if s.owner_death == :terminate, do: {:cancel, f.op_id}, else: :detach
    {%{s | owner: nil, owner_action: action}, []}
  end

  defp reduce(s, {:owner_down, _}, _f), do: {s, []}

  defp reduce(s, {:monitor_down, ref, pid}, _f) do
    {monitors, effects} = Monitors.remove(s.monitors, ref, pid)
    {%{s | monitors: monitors}, effects}
  end

  defp reduce(%{poll: token} = s, {:poll, token}, _f) when not is_nil(token),
    do: {%{s | poll: nil, poll_due?: true}, []}

  defp reduce(s, {:poll, _}, _f), do: {s, []}

  defp reduce(
         %{metrics_timer: {gen, token}, connection: %{generation: gen}} = s,
         {:sample_metrics, gen, token},
         _f
       ),
       do: {%{s | metrics_timer: nil, metrics_due?: true}, []}

  defp reduce(s, {:sample_metrics, _, _}, _f), do: {s, []}

  defp pump(%{stopping?: true} = s, _), do: {s, []}
  defp pump(%{active: active} = s, _) when not is_nil(active), do: {s, []}
  defp pump(%{flight: flight} = s, _) when not is_nil(flight), do: {s, []}

  defp pump(%{owner_action: action} = s, f) when not is_nil(action) do
    s = %{s | owner_action: nil}

    case action do
      :detach ->
        if s.lifetime == :recover do
          {s, pending} = invalidate_waiters(s)
          {s, effects} = disconnect(%{s | delivered: %{}, detached?: true})
          prepend(pump(s, f), pending ++ effects)
        else
          pump(s, f)
        end

      {:cancel, op} ->
        if s.connection do
          s = internal(s, :owner_cancel, f)

          request(
            s,
            :cancel,
            %{op_id: hex(op), scope: :containment, reason: :owner_down},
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
    request(s, :event_ack, %{event_seq: seq}, :event_ack, :local, f)
  end

  defp pump(%{queue: [call | rest]} = s, f) do
    s = %{s | active: call, queue: rest}

    {s, effects} =
      if expired?(s, f), do: finish(s, timeout_result(s), f), else: command(s, call.op, f)

    prepend(pump(s, f), effects)
  end

  defp pump(%{poll_due?: true} = s, f) do
    s = %{s | poll_due?: false}

    if needs_poll?(s) and not (s.connection != nil and s.native_events?) do
      request(internal(s, :poll, f), :snapshot, %{}, {:status, :poll}, :observe, f)
    else
      pump(s, f)
    end
  end

  defp pump(%{metrics_due?: true} = s, f) do
    s = %{s | metrics_due?: false}

    if needs_metrics?(s) do
      request(internal(s, :metrics_sample, f), :stats, %{}, :metrics_sample, :local, f)
    else
      {s, []}
    end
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

  defp command(s, {:attach, opts}, f) do
    takeover = Keyword.get(opts, :takeover, false)
    owner = Keyword.get(opts, :owner, s.active.caller)

    cond do
      not (is_pid(owner) or is_nil(owner)) or not is_boolean(takeover) ->
        finish(s, error(:invalid_spec, :attach), f)

      s.connection != nil and (not takeover or s.lifetime == :terminate_on_vm_exit) ->
        {s, effects} = adopt(%{s | detached?: false}, owner)
        prepend(request(s, :snapshot, %{}, {:status, :public}, :observe, f), effects)

      s.lifetime == :terminate_on_vm_exit ->
        finish(s, error(:guardian_lost, :attach), f)

      true ->
        {s, pending} = invalidate_waiters(s)
        {s, effects} = disconnect(%{s | delivered: %{}})
        prepend(connect(s, takeover, {:attach_connected, owner}, f), pending ++ effects)
    end
  end

  defp command(s, :detach, f) do
    {s, owner_effects} = adopt(%{s | delivered: %{}, detached?: true}, nil)
    {s, pending} = invalidate_waiters(s)
    owner_effects = owner_effects ++ pending

    if s.lifetime == :recover and s.connection != nil do
      generation = s.connection.generation
      prepend(run(stale(s), {:detach, generation}, :detached), owner_effects)
    else
      prepend(finish(s, :ok, f), owner_effects)
    end
  end

  defp command(s, :recovery_observation, f) do
    if s.lifetime == :recover and s.connection != nil,
      do: request(s, :snapshot, %{}, {:status, :public}, :local, f),
      else: finish(s, error(:not_found, :recover), f)
  end

  defp command(s, :list_observation, f) do
    if s.connection,
      do: request(s, :snapshot, %{}, {:status, :public}, :local, f),
      else: finish(s, error(:unreachable, :recover, :safe), f)
  end

  defp command(s, :status, f), do: request(s, :snapshot, %{}, {:status, :public}, :observe, f)

  defp command(s, {:wait, scope}, f) when scope in [:root, :final],
    do: request(s, :snapshot, %{}, {:status, {:wait, scope}}, :observe, f)

  defp command(s, {:await_write, <<_::128>> = op}, f),
    do: request(s, :op_status, %{op_id: hex(op)}, {:write_status, :wait}, :observe, f)

  defp command(s, :stats, f), do: request(s, :stats, %{}, :stats, :observe, f)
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

  defp command(s, {:write, bytes, opts}, f) do
    op = Keyword.get(opts, :op_id, s.active.op_id)

    if is_binary(bytes) and byte_size(bytes) in 1..65_536 and match?(<<_::128>>, op),
      do: request(s, :snapshot, %{}, {:write_offset, op, bytes, opts}, :observe, f),
      else: finish(s, error(:invalid_spec, :write), f)
  end

  defp command(s, {:close_stdin, opts}, f) do
    op = Keyword.get(opts, :op_id, s.active.op_id)

    if match?(<<_::128>>, op),
      do: request(s, :close_stdin, %{op_id: hex(op)}, :value, :mutate, f),
      else: finish(s, error(:invalid_spec, :close_stdin), f)
  end

  defp command(s, {:op_status, <<_::128>> = op}, f),
    do: request(s, :op_status, %{op_id: hex(op)}, {:write_status, :once}, :observe, f)

  defp command(s, {mode, channel, cursor, bytes}, f) when mode in [:read, :read_once] do
    ch = Channel.code(channel)

    if ch in 1..3 and cursor?(cursor) and is_integer(bytes) and bytes in 1..131_072,
      do:
        request(
          s,
          :credit,
          <<ch, cursor::64, bytes::32>>,
          {:read, channel, cursor, bytes, mode},
          :observe,
          f
        ),
      else: finish(s, error(:invalid_spec, :read), f)
  end

  defp command(s, {:ack, channel, cursor}, f) do
    ch = Channel.code(channel)

    if ch in 1..3 and cursor?(cursor),
      do: request(s, :ack, <<ch, cursor::64>>, {:ack, channel, ch, cursor}, :mutate, f),
      else: finish(s, error(:invalid_spec, :ack), f)
  end

  defp command(s, {:control, kind, opts}, f) do
    op = Keyword.get(opts, :op_id, s.active.op_id)
    scope = Keyword.get(opts, :scope, :containment)

    if kind in [:interrupt, :terminate, :kill, :cancel] and match?(<<_::128>>, op) and
         scope in [:root, :containment],
       do: request(s, kind, %{op_id: hex(op), scope: scope}, :value, :mutate, f),
       else: finish(s, error(:invalid_spec, :control), f)
  end

  defp command(s, {:resize, rows, cols}, f) do
    if is_integer(rows) and rows in 1..32767 and is_integer(cols) and cols in 1..32767,
      do:
        request(
          s,
          :resize,
          %{op_id: hex(s.active.op_id), rows: rows, cols: cols},
          :ok,
          :mutate,
          f
        ),
      else: finish(s, error(:invalid_spec, :resize), f)
  end

  defp command(s, _, f), do: finish(s, error(:invalid_spec, :request), f)

  defp connect(s, takeover, next, f) do
    # Closing a relay is local evidence only. Its guardian can still hold the
    # previous controller epoch until it observes EOF. A fresh recovery actor
    # must report a busy controller immediately; only a locally detached actor
    # gets a short grace period, and never authorization to take over.
    retry_until =
      if s.lifetime == :recover and s.detached? and s.snapshot != nil and not takeover do
        min(s.active.deadline, f.now + @detach_reconnect_ms)
      end

    connect(s, takeover, next, retry_until, f)
  end

  defp connect(s, takeover, next, retry_until, f) do
    if expired?(s, f) do
      finish(s, timeout_result(s), f)
    else
      run(
        put_in(s.active.sent?, true),
        {:connect, s.serial + 1, takeover},
        {:connecting, next, retry_until}
      )
    end
  end

  defp retry_detached_connect(s, next, until, error, f) do
    if is_integer(until) and f.now < until and not expired?(s, f) do
      token = s.serial + 1
      retry = %{token: token, connect: {next, until, error}}

      {%{s | serial: token, retry: retry}, [{:schedule, {:retry, token}, min(10, until - f.now)}]}
    else
      continue(s, next, error, f)
    end
  end

  defp request(s, kind, payload, next, policy, f) do
    cond do
      expired?(s, f) ->
        finish(s, timeout_result(s), f)

      s.connection != nil ->
        s = put_in(s.active.sent?, true)
        s = if kind == :start, do: put_in(s.active.sent_start?, true), else: s

        run(
          s,
          {:request, s.connection.generation, kind, payload},
          {:requested, kind, payload, next, policy}
        )

      s.lifetime == :recover and policy != :local ->
        connect(s, false, {:resume, kind, payload, next, policy}, f)

      true ->
        continue(s, next, error(:guardian_lost, :transport, :reconcile), f)
    end
  end

  defp run(s, action, continuation) do
    token = s.serial + 1
    flight = %{token: token, action: action, continuation: continuation}
    {%{s | serial: token, flight: flight}, [{:io, token, action, s.active.deadline}]}
  end

  defp continue(s, {:resume, kind, payload, next, policy}, {:ok, _}, f),
    do: request(s, kind, payload, next, policy, f)

  defp continue(s, {:resume, kind, payload, next, policy}, {:error, _} = e, f),
    do: continue(s, {:requested, kind, payload, next, policy}, e, f)

  defp continue(
         s,
         {:requested, kind, payload, next, :observe},
         {:error, %Error{code: :guardian_lost}},
         f
       )
       when s.lifetime == :recover do
    if expired?(s, f) do
      finish(s, timeout_result(s), f)
    else
      token = s.serial + 1
      retry = %{token: token, request: {kind, payload, next, :observe}}

      {%{s | serial: token, retry: retry},
       [{:schedule, {:retry, token}, min(10, s.active.deadline - f.now)}]}
    end
  end

  defp continue(s, {:requested, _, _, next, _}, result, f), do: continue(s, next, result, f)

  defp continue(s, :start_connected, {:ok, _}, f) do
    spec = s.spec
    payload = %{op_id: hex(s.active.op_id), spec: spec.native, spec_digest: f.spec_digest}
    request(s, :start, payload, :started, :local, f)
  end

  defp continue(s, :started, {:ok, v, _}, f) do
    case accept_snapshot(s, v) do
      {:ok, %{snapshot: %{phase: phase}} = s, effects}
      when phase in [:running, :finalizing, :finalized] ->
        prepend(finish(%{s | spec: nil}, {:ok, s.handle}, f), effects)

      _ ->
        finish(%{s | spec: nil}, start_unknown(s), f)
    end
  end

  defp continue(s, :started, {:error, %Error{code: code} = e}, f) do
    result =
      if code in [
           :guardian_lost,
           :timeout,
           :protocol_mismatch,
           :transport_down,
           :stale_attachment
         ], do: start_unknown(s), else: {:error, %{e | session_id: s.handle.id}}

    finish(%{s | spec: nil}, result, f)
  end

  defp continue(s, {:attach_connected, owner}, {:ok, _}, f) do
    if expired?(s, f) do
      finish(s, timeout_result(s), f)
    else
      {s, effects} = adopt(s, owner)
      prepend(request(s, :snapshot, %{}, {:status, :public}, :observe, f), effects)
    end
  end

  defp continue(s, {:status, purpose}, {:ok, v, _}, f) do
    case accept_snapshot(s, v) do
      {:ok, s, effects} ->
        prepend(status_result(s, purpose, f), effects)

      :error ->
        {s, effects} = disconnect(s)
        prepend(finish(s, error(:protocol_mismatch, :transport, :reconcile), f), effects)
    end
  end

  defp continue(s, {:status, :poll}, {:error, _}, f), do: finish(s, :ok, f)

  defp continue(s, {:write_offset, op, bytes, opts}, {:ok, snap, _}, f) do
    case accept_snapshot(s, snap) do
      {:ok, s, effects} ->
        offset = Keyword.get(opts, :expected_offset, s.snapshot.accepted_input)

        if cursor?(offset),
          do:
            prepend(
              request(
                s,
                :write,
                <<op::binary, offset::64, bytes::binary>>,
                {:write_result, op},
                :mutate,
                f
              ),
              effects
            ),
          else: prepend(finish(s, error(:invalid_spec, :write), f), effects)

      :error ->
        finish(s, error(:protocol_mismatch, :write), f)
    end
  end

  defp continue(s, {:write_result, op}, {:ok, r, _}, f) do
    value =
      try do
        case WriteReceipt.from_wire(r) do
          %WriteReceipt{op_id: ^op} = receipt -> {:ok, receipt}
          _ -> error(:protocol_mismatch, :write, :reconcile)
        end
      rescue
        _ -> error(:protocol_mismatch, :write, :reconcile)
      end

    finish(s, value, f)
  end

  defp continue(s, {:write_result, op}, {:error, e}, f),
    do: finish(s, {:error, %{e | operation_id: op, session_id: s.handle.id}}, f)

  defp continue(s, {:write_status, mode}, {:ok, value, _}, f) do
    result =
      try do
        {:ok, WriteStatus.from_wire(value)}
      rescue
        _ -> error(:protocol_mismatch, :write)
      end

    if mode == :wait and match?({:ok, %WriteStatus{state: :accepted}}, result),
      do: park(s, f),
      else: finish(s, result, f)
  end

  defp continue(s, {:read, _, _, _, :read}, {:error, %Error{code: :busy, retry: :safe}}, f),
    do: park(s, f)

  defp continue(s, {:read, channel, cursor, bytes, _mode}, {:ok, r, frames}, f) do
    value = Delivery.parse(channel, cursor, bytes, r, frames)

    s =
      if s.lifetime == :recover and not expired?(s, f),
        do: %{s | delivered: Delivery.note(s.delivered, s.snapshot, channel, value)},
        else: s

    finish(s, value, f)
  end

  defp continue(s, {:ack, _, _, cursor}, {:ok, value, _}, f) do
    effects =
      with :terminate_on_vm_exit <- s.lifetime,
           %Status{phase: :finalized, retained_bytes: retained} = snap <- s.snapshot,
           true <- cleanup_confirmed?(snap),
           true <- is_map(value) and value["ack"] == Integer.to_string(cursor),
           bytes when is_integer(bytes) and bytes >= 0 <- value["terminal_retained_bytes"],
           true <- is_integer(retained) and bytes <= retained do
        [{:shrink, bytes}]
      else
        _ -> []
      end

    prepend(finish(s, :ok, f), effects)
  end

  defp continue(s, {:ack, channel, ch, cursor}, {:error, %Error{code: code}} = e, f)
       when code in [:guardian_lost, :invalid_spec] do
    if s.lifetime == :recover and Map.get(s.delivered, channel, -1) >= cursor,
      do: request(s, :snapshot, %{}, {:ack_snapshot, channel, ch, cursor, e}, :observe, f),
      else: finish(s, e, f)
  end

  defp continue(s, {:ack_snapshot, channel, ch, cursor, original}, {:ok, v, _}, f) do
    case accept_snapshot(s, v) do
      {:ok, s, effects} ->
        ack = Delivery.native_ack(s.snapshot, channel)

        result =
          cond do
            s.snapshot.phase != :finalized or ack > cursor -> finish(s, original, f)
            ack == cursor -> finish(s, :ok, f)
            true -> redeliver(s, channel, ch, ack, cursor, f)
          end

        prepend(result, effects)

      :error ->
        finish(s, error(:protocol_mismatch, :ack), f)
    end
  end

  defp continue(s, {:ack_credit, channel, ch, from, cursor, bytes}, {:ok, r, frames}, f) do
    case Delivery.parse(channel, from, bytes, r, frames) do
      {:ok, %ReadResult{next_cursor: next}} when next > from ->
        redeliver(s, channel, ch, next, cursor, f)

      _ ->
        finish(s, error(:invalid_spec, :ack), f)
    end
  end

  defp continue(s, :metrics_sample, {:ok, m, _}, f),
    do: prepend(finish(s, :ok, f), Metrics.effects(m, s.lifetime))

  defp continue(s, :metrics_sample, _, f), do: finish(s, :ok, f)

  defp continue(s, :stats, {:ok, m, _}, f) when is_map(m) do
    freshness = Enum.find([:sampled, :final], :stale, &(Atom.to_string(&1) == m["freshness"]))

    finish(
      s,
      {:ok,
       %Stats{
         source: m["source"],
         freshness: freshness,
         fields: Map.drop(m, ["source", "freshness"])
       }},
      f
    )
  end

  defp continue(s, :value, {:ok, value, _}, f), do: finish(s, {:ok, value}, f)
  defp continue(s, :ok, {:ok, _, _}, f), do: finish(s, :ok, f)

  defp continue(s, :event_ack, result, f),
    do: finish(%{s | native_events?: match?({:ok, _, _}, result) and s.connection != nil}, :ok, f)

  defp continue(s, :internal, _, f), do: finish(s, :ok, f)
  defp continue(s, :detached, result, f), do: finish(s, result, f)
  defp continue(s, :forgot, result, f), do: finish(s, result, f, result == :ok)
  defp continue(s, _, {:error, _} = e, f), do: finish(s, e, f)
  defp continue(s, _, _, f), do: finish(s, error(:protocol_mismatch, :transport, :reconcile), f)

  defp status_result(s, :public, f), do: finish(s, {:ok, s.snapshot}, f)

  defp status_result(s, {:wait, :root}, f) do
    if s.snapshot.root_exit, do: finish(s, {:ok, s.snapshot.root_exit}, f), else: park(s, f)
  end

  defp status_result(s, {:wait, :final}, f) do
    if s.snapshot.final, do: finish(s, {:ok, s.snapshot.final}, f), else: park(s, f)
  end

  defp status_result(s, :poll, f) do
    tag = if s.snapshot.phase == :finalized, do: :finalized, else: :monitor_overrun

    {monitors, effects} =
      Monitors.notify(s.monitors, s.snapshot.event_seq, %Event{tag: tag, snapshot: s.snapshot})

    prepend(finish(%{s | monitors: monitors}, :ok, f), effects)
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

        result =
          if s.lifetime == :recover, do: run(s, :forget, :forgot), else: finish(s, :ok, f, true)

        prepend(result, effects)
    end
  end

  defp redeliver(s, channel, ch, from, cursor, f) when from < cursor do
    bytes = min(cursor - from, 65_536)

    request(
      s,
      :credit,
      <<ch, from::64, bytes::32>>,
      {:ack_credit, channel, ch, from, cursor, bytes},
      :local,
      f
    )
  end

  defp redeliver(s, _, ch, _, cursor, f), do: request(s, :ack, <<ch, cursor::64>>, :ok, :local, f)

  defp decode_snapshot(%{connection: %{epoch: epoch}} = s, v) when is_map(v) do
    with true <- v["namespace_id"] == hex(s.handle.namespace),
         true <- v["session_id"] == hex(s.handle.id),
         true <- v["incarnation"] == hex(s.handle.incarnation),
         true <- v["freshness"] == "authoritative",
         true <- Cursor.parse(v["attachment_epoch"]) == epoch,
         seq when is_integer(seq) and seq >= 0 <- v["event_seq"],
         %Status{phase: phase} = snap <- Status.from_wire(v),
         true <- phase != :unknown,
         true <-
           cursor?(snap.accepted_input) and cursor?(snap.written_input) and
             snap.written_input <= snap.accepted_input,
         true <- is_boolean(snap.attached?),
         true <- phase == :finalized == match?(%Result{}, snap.final),
         true <-
           is_nil(snap.final) or
             (snap.final.id == s.handle.id and snap.final.incarnation == s.handle.incarnation) do
      {:ok, snap}
    else
      _ -> :error
    end
  rescue
    _ -> :error
  end

  defp decode_snapshot(_, _), do: :error

  defp accept_snapshot(s, v) do
    case decode_snapshot(s, v) do
      {:ok, snap} ->
        gen = s.connection.generation

        cond do
          s.snapshot_generation == gen and not is_nil(s.snapshot) and
              s.snapshot.event_seq > snap.event_seq ->
            {:ok, s, []}

          s.snapshot && s.snapshot.final && snap.final != s.snapshot.final ->
            :error

          true ->
            s = %{s | snapshot: snap, snapshot_generation: gen}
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
                   cleanup_confirmed?(snap), do: [{:shrink, snap.retained_bytes || 0}], else: []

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
        :not_requested -> {:not_requested, :not_requested}
        _ -> {:unknown, :unknown}
      end

    measurements =
      if is_integer(result.elapsed_ms), do: %{elapsed_ms: result.elapsed_ms}, else: %{}

    {%{s | cleanup_reported?: true},
     [
       {:telemetry, [:sub, :cleanup, :stop], measurements,
        %{confirmation: confirmation, reason: reason, lifetime: s.lifetime}}
     ]}
  end

  defp final_telemetry(s, _), do: {s, []}

  defp cancel_telemetry(%{
         "stage" => stage,
         "scope" => scope,
         "outcome" => outcome,
         "elapsed_ms" => elapsed
       })
       when stage in ["interrupt", "terminate", "kill"] and scope in ["root", "containment"] and
              outcome in ["delivered", "unsupported", "failed", "no_process"] and
              is_integer(elapsed) and elapsed >= 0,
       do: [
         {:telemetry, [:sub, :cancel, :stage], %{elapsed_ms: elapsed},
          %{stage: stage, scope: scope, outcome: outcome}}
       ]

  defp cancel_telemetry(_), do: []

  defp cleanup_confirmed?(%Status{cleanup: :not_requested}), do: true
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
    %{s | connection: nil, snapshot: snapshot, native_events?: false, event_ack: nil}
  end

  defp disconnect(s) do
    effects = if s.connection, do: [{:close, s.connection.generation}], else: []
    {stale(s), effects}
  end

  defp invalidate_waiters(s) do
    effects =
      Enum.flat_map(s.waiting, fn {id, %{token: token}} ->
        [
          {:cancel_timer, {:wake, id, token}},
          {:finish, id, error(:stale_attachment, :attach, :reconcile)}
        ]
      end)

    {resumed, queue} = Enum.split_with(s.queue, &Map.get(&1, :parked?, false))

    resumed_effects =
      Enum.map(resumed, &{:finish, &1.id, error(:stale_attachment, :attach, :reconcile)})

    {%{s | waiting: %{}, queue: queue}, effects ++ resumed_effects}
  end

  # A read without data or an unfinished wait yields the active transport
  # slot. It retains its admitted call slot and deadline while other callers
  # can write, close stdin, cancel or read the other channel.
  defp park(s, f) do
    if expired?(s, f) do
      finish(s, timeout_result(s), f)
    else
      call = Map.put(s.active, :parked?, true)
      token = s.serial + 1
      waiter = %{call: call, token: token}

      {%{s | serial: token, active: nil, waiting: Map.put(s.waiting, call.id, waiter)},
       [{:schedule, {:wake, call.id, token}, min(10, call.deadline - f.now)}]}
    end
  end

  defp finish(s, result, f, stop? \\ false) do
    call = s.active

    # A native launch rejection with cleanup evidence belongs to an existing
    # guardian. Keep its connection until it publishes the immutable result.
    # Pre-START or ambiguous transport failures cannot be treated as that result.
    retain_launch_failure? =
      call.sent_start? and s.connection != nil and
        match?({:error, %Error{stage: :spawn, detail: %{"cleanup" => _}}}, result)

    stop? =
      stop? or
        (call.op == :start and s.lifetime == :terminate_on_vm_exit and
           match?({:error, _}, result) and not retain_launch_failure?)

    effects =
      cond do
        is_nil(call.id) -> []
        call.abandoned? -> [{:release, call.id}]
        expired?(s, f) -> [{:finish, call.id, timeout_result(s)}]
        true -> [{:finish, call.id, result}]
      end

    effects = if s.retry, do: [{:cancel_timer, {:retry, s.retry.token}} | effects], else: effects
    s = %{s | active: nil, retry: nil, stopping?: stop?}
    {s, if(stop?, do: [:stop | effects], else: effects)}
  end

  defp timeout_result(%{active: %{op: :start, sent_start?: true}} = s), do: start_unknown(s)

  defp timeout_result(%{active: %{sent?: sent} = call} = s) do
    op_id =
      case call.op do
        {:write, _, opts} -> Keyword.get(opts, :op_id, call.op_id)
        {:close_stdin, opts} -> Keyword.get(opts, :op_id, call.op_id)
        {:control, _, opts} -> Keyword.get(opts, :op_id, call.op_id)
        {:resize, _, _} -> call.op_id
        _ -> nil
      end

    {:error,
     %{
       Error.new(:timeout, :request, if(sent, do: :reconcile, else: :safe))
       | session_id: s.handle.id,
         operation_id: op_id
     }}
  end

  defp start_unknown(s),
    do: {:error, %{Error.new(:outcome_unknown, :start, :reconcile) | session_id: s.handle.id}}

  defp expired?(s, f), do: s.active.abandoned? or s.active.deadline <= f.now

  defp needs_poll?(s),
    do:
      map_size(s.monitors) > 0 and not s.detached? and
        not match?(%Status{phase: :finalized}, s.snapshot)

  defp poll_timer(s) do
    cond do
      s.stopping? ->
        {s, []}

      needs_poll?(s) and is_nil(s.poll) and not s.poll_due? ->
        token = s.serial + 1
        {%{s | serial: token, poll: token}, [{:schedule, {:poll, token}, 100}]}

      not needs_poll?(s) and not is_nil(s.poll) ->
        {%{s | poll: nil}, [{:cancel_timer, {:poll, s.poll}}]}

      true ->
        {s, []}
    end
  end

  defp needs_metrics?(s),
    do:
      s.sample_metrics? and s.connection != nil and not s.stopping? and
        match?(%Status{phase: phase} when phase in [:running, :finalizing], s.snapshot)

  defp metrics_timer(s) do
    generation = if s.connection, do: s.connection.generation

    cond do
      s.metrics_timer != nil and
          (not needs_metrics?(s) or elem(s.metrics_timer, 0) != generation) ->
        {gen, token} = s.metrics_timer

        {%{s | metrics_timer: nil, metrics_due?: false},
         [{:cancel_timer, {:sample_metrics, gen, token}}]}

      needs_metrics?(s) and is_nil(s.metrics_timer) and not s.metrics_due? and
          not match?(%{op: :metrics_sample}, s.active) ->
        token = s.serial + 1

        {%{s | serial: token, metrics_timer: {generation, token}},
         [{:schedule, {:sample_metrics, generation, token}, 1000}]}

      true ->
        {s, []}
    end
  end

  defp prepend({s, effects}, previous), do: {s, previous ++ effects}
  defp cursor?(n), do: is_integer(n) and n >= 0 and n <= @max_cursor
  defp error(code, stage, retry \\ :never), do: {:error, Error.new(code, stage, retry)}
  defp hex(b), do: Base.encode16(b, case: :lower)
end
