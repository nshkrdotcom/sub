defmodule Sub.Runtime.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias Sub.Contract.{Error, Event, ReadResult, Status, WriteReceipt, WriteStatus, Stats}
  alias Sub.Runtime.Namespace
  alias Sub.Transport
  @registry Sub.Runtime.Registry
  @limit 64
  def start_link(config), do: GenServer.start_link(__MODULE__, config)
  @impl true
  def init(config) do
    handle = config.handle
    counter = :atomics.new(1, signed: false)

    with {:ok, _} <-
           Registry.register(@registry, {handle.namespace, handle.id}, {handle, counter}),
         :ok <- reserve(config) do
      s = %{
        handle: handle,
        counter: counter,
        lifetime: config.lifetime,
        state_dir: config.state_dir,
        secret: config[:secret],
        conn: nil,
        snapshot: nil,
        # Volatile evidence of contiguous delivery to this local controller. The
        # durable ACK remains native; this is cleared on deliberate reattachment.
        delivered: %{},
        spec: config[:spec],
        owner: nil,
        owner_ref: nil,
        owner_death: config[:owner_death] || :detach,
        monitors: %{},
        native_events?: false,
        cleanup_reported?: false,
        timer: nil
      }

      {:ok, s}
    else
      {:error, %Error{} = error} -> {:stop, error}
      _ -> {:stop, Error.new(:session_exists, :spawn, :safe)}
    end
  end

  defp reserve(%{lifetime: :terminate_on_vm_exit, spec: spec}),
    do: Namespace.reserve(self(), spec.native.output_bytes)

  defp reserve(_), do: :ok
  @impl true
  def handle_call({:admitted, operation, deadline}, from, s) do
    try do
      remaining = deadline - System.monotonic_time(:millisecond)

      if remaining <= 0 do
        {:reply, {:error, Error.new(:timeout, :request, :safe)}, s}
      else
        started = System.monotonic_time()
        {result, s, stop?} = perform(operation, remaining, from, s)

        # Payload operations can be high-frequency; account for their bytes
        # via native stats rather than invoking handlers on every chunk.
        if operation_name(operation) not in [:read, :write, :ack, :op_status, :status, :stats] do
          :telemetry.execute(
            [:sub, :operation, :stop],
            %{duration: System.monotonic_time() - started},
            %{
              operation: operation_name(operation),
              status: if(match?({:error, _}, result), do: :error, else: :ok),
              lifetime: s.lifetime
            }
          )
        end

        if stop?, do: {:stop, :normal, result, s}, else: {:reply, result, s}
      end
    after
      # The actor owns the admitted slot until it has processed or rejected the
      # request. A caller timeout must not make its queued message disappear
      # from capacity accounting.
      :atomics.sub(s.counter, 1, 1)
    end
  end

  defp operation_name(t) when is_tuple(t), do: elem(t, 0)
  defp operation_name(a), do: a

  defp perform(:start, timeout, _, s) do
    case connect(s, false, timeout) do
      {:ok, s} ->
        spec = s.spec

        payload = %{
          op_id: random_hex(),
          spec: spec.native,
          spec_digest: :crypto.hash(:sha256, JSON.encode!(spec.native)) |> hex()
        }

        {result, s} = request(s, :start, payload, timeout)

        case result do
          {:ok, snapshot, _} ->
            s = s |> remember(snapshot) |> adopt(spec.owner)
            {{:ok, s.handle}, %{s | spec: nil}, false}

          {:error, error} ->
            {{:error, %{error | session_id: s.handle.id}}, %{s | spec: nil},
             s.lifetime == :terminate_on_vm_exit}
        end

      {:error, error, s} ->
        {{:error, error}, s, s.lifetime == :terminate_on_vm_exit}
    end
  end

  defp perform({:attach, opts}, timeout, {caller, _}, s) do
    takeover = Keyword.get(opts, :takeover, false)
    owner = Keyword.get(opts, :owner, caller)

    cond do
      not (is_pid(owner) or is_nil(owner)) ->
        {{:error, Error.new(:invalid_spec, :attach)}, s, false}

      s.conn != nil and not takeover ->
        status(s |> adopt(owner), timeout)

      s.lifetime == :terminate_on_vm_exit ->
        if s.conn,
          do: status(s |> adopt(owner), timeout),
          else: {{:error, Error.new(:guardian_lost, :attach)}, s, false}

      true ->
        s = %{disconnect(s) | delivered: %{}}

        case connect(s, takeover, timeout) do
          {:ok, s} -> status(adopt(s, owner), timeout)
          {:error, e, s} -> {{:error, e}, s, false}
        end
    end
  end

  defp perform(:detach, _timeout, _, s) do
    s = %{adopt(s, nil) | delivered: %{}}
    s = if s.lifetime == :recover, do: disconnect(s), else: s
    {:ok, s, false}
  end

  defp perform(:recovery_observation, timeout, _, %{lifetime: :recover, conn: conn} = s)
       when not is_nil(conn) do
    status(s, timeout)
  end

  defp perform(:recovery_observation, _, _, s),
    do: {{:error, Error.new(:not_found, :recover)}, s, false}

  # Listing is observation, not attachment. In particular a detached local
  # session must not claim a new native epoch just because it is enumerated.
  defp perform(:list_observation, timeout, _, %{conn: conn} = s) when not is_nil(conn) do
    case request(s, :snapshot, %{}, timeout) do
      {{:ok, v, _}, s} ->
        s = remember(s, v)
        {{:ok, s.snapshot}, s, false}

      {{:error, e}, s} ->
        {{:error, e}, s, false}
    end
  end

  defp perform(:list_observation, _, _, s),
    do: {{:error, Error.new(:unreachable, :recover, :safe)}, s, false}

  defp perform(:status, timeout, _, s), do: status(s, timeout)

  defp perform({:write, bytes, opts}, timeout, _, s) do
    op = Keyword.get(opts, :op_id, :crypto.strong_rand_bytes(16))

    if is_binary(bytes) and byte_size(bytes) in 1..65_536 and match?(<<_::128>>, op) do
      with {:ok, s} <- ensure(s, timeout) do
        {observed, s} = request(s, :snapshot, %{}, timeout)

        case observed do
          {:ok, snap, _} ->
            offset =
              Keyword.get(opts, :expected_offset, String.to_integer(snap["accepted_input"]))

            if is_integer(offset) and offset >= 0 and offset <= 18_446_744_073_709_551_615 do
              {result, s} = request(s, :write, <<op::binary, offset::64, bytes::binary>>, timeout)

              result =
                case result do
                  {:ok, r, _} -> {:ok, WriteReceipt.from_wire(r)}
                  {:error, e} -> {:error, %{e | operation_id: op, session_id: s.handle.id}}
                end

              {result, s, false}
            else
              {{:error, Error.new(:invalid_spec, :write)}, s, false}
            end

          {:error, e} ->
            {{:error, e}, s, false}
        end
      else
        {:error, e, s} -> {{:error, e}, s, false}
      end
    else
      {{:error, Error.new(:invalid_spec, :write)}, s, false}
    end
  end

  defp perform({:close_stdin, opts}, timeout, _, s) do
    op = Keyword.get(opts, :op_id, :crypto.strong_rand_bytes(16))

    if match?(<<_::128>>, op),
      do: action(s, :close_stdin, %{op_id: hex(op)}, timeout, & &1),
      else: {{:error, Error.new(:invalid_spec, :close_stdin)}, s, false}
  end

  defp perform({:op_status, op}, timeout, _, s) when is_binary(op) and byte_size(op) == 16 do
    action(s, :op_status, %{op_id: hex(op)}, timeout, &WriteStatus.from_wire/1)
  end

  defp perform({:read, channel, cursor, bytes}, timeout, _, s) do
    ch = Transport.channel(channel)

    if ch && is_integer(cursor) && cursor >= 0 && cursor <= 18_446_744_073_709_551_615 &&
         is_integer(bytes) && bytes in 1..131_072 do
      {res, s} = observe(s, :credit, <<ch, cursor::64, bytes::32>>, deadline(timeout))

      case res do
        {:ok, r, frames} ->
          value = parse_read(channel, cursor, r, frames)
          {value, note_delivery(s, channel, value), false}

        {:error, e} ->
          {{:error, e}, s, false}
      end
    else
      {{:error, Error.new(:invalid_spec, :read)}, s, false}
    end
  end

  defp perform({:ack, channel, cursor}, timeout, _, s) do
    ch = Transport.channel(channel)

    if ch && is_integer(cursor) && cursor >= 0 && cursor <= 18_446_744_073_709_551_615 do
      until = deadline(timeout)
      {result, s, false} = action(s, :ack, <<ch, cursor::64>>, timeout, & &1)

      case result do
        {:ok, _} ->
          {:ok, s, false}

        {:error, %Error{code: code}} when code in [:guardian_lost, :invalid_spec] ->
          if s.lifetime == :recover and Map.get(s.delivered, channel, -1) >= cursor do
            {result, s} = reconcile_final_ack(s, channel, ch, cursor, until, result)
            {result, s, false}
          else
            {result, s, false}
          end

        _ ->
          {result, s, false}
      end
    else
      {{:error, Error.new(:invalid_spec, :ack)}, s, false}
    end
  end

  defp perform({:control, kind, opts}, timeout, _, s) do
    op = Keyword.get(opts, :op_id, :crypto.strong_rand_bytes(16))

    if match?(<<_::128>>, op) and Keyword.get(opts, :scope, :containment) in [:root, :containment] do
      action(
        s,
        kind,
        %{op_id: hex(op), scope: Keyword.get(opts, :scope, :containment)},
        timeout,
        & &1
      )
    else
      {{:error, Error.new(:invalid_spec, :control)}, s, false}
    end
  end

  defp perform({:resize, rows, cols}, timeout, _, s) do
    if is_integer(rows) and rows in 1..32767 and is_integer(cols) and cols in 1..32767 do
      {result, s, false} =
        action(s, :resize, %{op_id: random_hex(), rows: rows, cols: cols}, timeout, & &1)

      {if(match?({:ok, _}, result), do: :ok, else: result), s, false}
    else
      {{:error, Error.new(:invalid_spec, :resize)}, s, false}
    end
  end

  defp perform(:stats, timeout, _, s) do
    {result, s} = observe(s, :stats, %{}, deadline(timeout))

    case result do
      {:ok, m, _} ->
        freshness = Enum.find([:sampled, :final], :stale, &(Atom.to_string(&1) == m["freshness"]))

        stats = %Stats{
          source: m["source"],
          freshness: freshness,
          fields: Map.drop(m, ["source", "freshness"])
        }

        {{:ok, stats}, s, false}

      {:error, error} ->
        {{:error, error}, s, false}
    end
  end

  defp perform(:forget, timeout, _, s) do
    case status(s, timeout) do
      {{:ok, %Status{phase: :finalized, cleanup: cleanup}}, s, false}
      when cleanup == :not_requested or
             (is_tuple(cleanup) and elem(cleanup, 0) == :confirmed) ->
        s = disconnect(s)

        if s.lifetime == :recover do
          result = Sub.Runtime.Recover.forget(s.handle, s.state_dir, timeout)
          {result, s, result == :ok}
        else
          {:ok, s, true}
        end

      {{:ok, %Status{phase: :finalized}}, s, _} ->
        {{:error, Error.new(:cleanup_unconfirmed, :forget)}, s, false}

      {{:ok, _}, s, _} ->
        {{:error, Error.new(:not_finalized, :forget)}, s, false}

      {error, s, _} ->
        {error, s, false}
    end
  end

  defp perform(:monitor, timeout, {caller, _}, s) do
    if map_size(s.monitors) >= @limit do
      {{:error, Error.new(:busy, :monitor, :safe)}, s, false}
    else
      case status(s, timeout) do
        {{:ok, snap}, s, false} ->
          ref = make_ref()
          {:ok, _} = Registry.register(@registry, {:monitor, ref}, s.handle)

          send(
            caller,
            {:sub, ref, s.handle.id, snap.event_seq, %Event{tag: :snapshot, snapshot: snap}}
          )

          m = %{
            pid: caller,
            mon: Process.monitor(caller),
            seq: snap.event_seq,
            outstanding: true,
            pending: nil
          }

          s = put_in(s.monitors[ref], m) |> schedule_monitor()
          {{:ok, ref}, s, false}

        {error, s, _} ->
          {error, s, false}
      end
    end
  end

  defp perform({:ack_monitor, ref, seq}, _, {caller, _}, s) do
    case s.monitors do
      %{^ref => %{pid: ^caller, seq: ^seq, outstanding: true} = m} ->
        m = %{m | outstanding: false}

        m =
          case m.pending do
            {pending_seq, event} -> deliver_monitor(s, ref, m, pending_seq, event)
            nil -> m
          end

        {:ok, put_in(s.monitors[ref], m), false}

      _ ->
        {{:error, Error.new(:invalid_spec, :monitor)}, s, false}
    end
  end

  defp perform({:demonitor, ref}, _, {caller, _}, s) do
    case s.monitors do
      %{^ref => %{pid: ^caller}} -> {:ok, remove_monitor(s, ref), false}
      _ -> {:ok, s, false}
    end
  end

  defp perform(_, _, _, s), do: {{:error, Error.new(:invalid_spec, :request)}, s, false}

  defp action(s, kind, payload, timeout, convert) do
    case ensure(s, timeout) do
      {:ok, s} ->
        {res, s} = request(s, kind, payload, timeout)

        case res do
          {:ok, value, _} -> {{:ok, convert.(value)}, s, false}
          {:error, error} -> {{:error, error}, s, false}
        end

      {:error, error, s} ->
        {{:error, error}, s, false}
    end
  end

  defp status(s, timeout) do
    {res, s} = observe(s, :snapshot, %{}, deadline(timeout))

    case res do
      {:ok, v, _} ->
        s = remember(s, v)

        if s.lifetime == :terminate_on_vm_exit and s.snapshot.phase == :finalized and
             (s.snapshot.cleanup == :not_requested or match?({:confirmed, _}, s.snapshot.cleanup)),
           do: Namespace.shrink(self(), s.snapshot.retained_bytes || 0)

        {{:ok, s.snapshot}, s, false}

      {:error, e} ->
        {{:error, e}, s, false}
    end
  end

  # A recoverable guardian normally exits after publishing its final result.
  # Observations may be repeated against the authenticated retained reader. No
  # START, WRITE or control operation is ever repeated by this path.
  defp observe(s, kind, payload, until) do
    remaining = until - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {{:error, Error.new(:timeout, :transport, :reconcile)}, s}
    else
      {result, s} =
        case ensure(s, remaining) do
          {:ok, s} ->
            request(s, kind, payload, max(1, until - System.monotonic_time(:millisecond)))

          {:error, e, s} ->
            {{:error, e}, s}
        end

      case result do
        {:error, %Error{code: :guardian_lost}} when s.lifetime == :recover ->
          # The old native process may still hold the final manifest lock.
          receive do
          after
            min(10, max(0, until - System.monotonic_time(:millisecond))) -> :ok
          end

          observe(s, kind, payload, until)

        _ ->
          {result, s}
      end
    end
  end

  defp deadline(timeout), do: System.monotonic_time(:millisecond) + timeout

  defp native_ack(s, channel) do
    with %Status{streams: streams} when is_map(streams) <- s.snapshot,
         %{"ack" => ack} <- Map.get(streams, Atom.to_string(channel)) do
      Sub.Contract.Cursor.parse(ack)
    else
      _ -> 0
    end
  end

  defp note_delivery(%{lifetime: :recover} = s, channel, {:ok, %ReadResult{} = r}) do
    prefix = max(Map.get(s.delivered, channel, 0), native_ack(s, channel))

    if r.cursor <= prefix do
      %{s | delivered: Map.put(s.delivered, channel, max(prefix, r.next_cursor))}
    else
      s
    end
  end

  defp note_delivery(s, _, _), do: s

  # An explicit ACK can cross the live-to-retained handoff only when this local
  # consumer previously received that contiguous prefix. Re-establish native
  # credit delivery in the new attachment before requesting the same ACK.
  defp reconcile_final_ack(s, channel, ch, cursor, until, original) do
    case observe(s, :snapshot, %{}, until) do
      {{:ok, snapshot, _}, s} ->
        s = remember(s, snapshot)
        ack = native_ack(s, channel)

        cond do
          s.snapshot.phase != :finalized or ack > cursor -> {original, s}
          ack == cursor -> {:ok, s}
          true -> redeliver_for_ack(s, channel, ch, ack, cursor, until)
        end

      {error, s} ->
        {error, s}
    end
  end

  defp redeliver_for_ack(s, channel, ch, from, cursor, until) when from < cursor do
    remaining = until - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {{:error, Error.new(:timeout, :ack, :reconcile)}, s}
    else
      bytes = min(cursor - from, 65_536)
      {result, s} = request(s, :credit, <<ch, from::64, bytes::32>>, remaining)

      case result do
        {:ok, value, frames} ->
          case parse_read(channel, from, value, frames) do
            {:ok, %ReadResult{next_cursor: next}} when next > from ->
              redeliver_for_ack(s, channel, ch, next, cursor, until)

            _ ->
              {{:error, Error.new(:invalid_spec, :ack)}, s}
          end

        error ->
          {error, s}
      end
    end
  end

  defp redeliver_for_ack(s, _channel, ch, _from, cursor, until) do
    remaining = until - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {{:error, Error.new(:timeout, :ack, :reconcile)}, s}
    else
      case request(s, :ack, <<ch, cursor::64>>, remaining) do
        {{:ok, _, _}, s} -> {:ok, s}
        {error, s} -> {error, s}
      end
    end
  end

  defp parse_read(channel, cursor, r, frames) do
    next = Sub.Contract.Cursor.parse(r["next_cursor"])
    ch = Transport.channel(channel)

    case Enum.reject(frames, &(&1.kind == :reply)) do
      [%{kind: :output, payload: <<^ch, ^cursor::64, data::binary>>}]
      when next == cursor + byte_size(data) ->
        {:ok, %ReadResult{channel: channel, cursor: cursor, next_cursor: next, data: data}}

      [%{kind: :gap, payload: g}] ->
        {:ok,
         %ReadResult{
           channel: channel,
           cursor: cursor,
           next_cursor: next,
           gap: {cursor, next, g["reason"]}
         }}

      [%{kind: :stream_end}] when next == cursor ->
        {:ok, %ReadResult{channel: channel, cursor: cursor, next_cursor: next, eof?: true}}

      _ ->
        {:error, Error.new(:protocol_mismatch, :read)}
    end
  end

  defp ensure(%{conn: conn} = s, _) when not is_nil(conn), do: {:ok, s}
  defp ensure(%{lifetime: :recover} = s, timeout), do: connect(s, false, timeout)
  defp ensure(s, _), do: {:error, Error.new(:guardian_lost, :transport, :reconcile), s}

  defp connect(s, takeover, timeout) do
    started = System.monotonic_time()
    h = s.handle

    hello = %{
      namespace_id: hex(h.namespace),
      session_id: hex(h.id),
      incarnation: hex(h.incarnation),
      vm_identity: :crypto.hash(:sha256, System.pid()) |> hex(),
      client_nonce: hex(:crypto.strong_rand_bytes(32)),
      minor_range: [0, 0],
      takeover: takeover
    }

    mode = if s.lifetime == :recover, do: "bridge", else: "direct"

    result =
      if s.lifetime == :recover do
        Transport.open(
          mode,
          [s.state_dir, hex(h.id), hex(h.incarnation)],
          hello,
          s.secret,
          timeout
        )
      else
        with {:ok, identity} <- Transport.vm_identity() do
          Transport.open(
            mode,
            [hex(h.namespace), hex(h.id), hex(h.incarnation), System.pid(), identity],
            hello,
            s.secret,
            timeout
          )
        end
      end

    :telemetry.execute(
      [:sub, :attachment, :change],
      %{duration: System.monotonic_time() - started},
      %{
        cause: if(takeover, do: :takeover, else: :connect),
        lifetime: s.lifetime,
        outcome: if(match?({:ok, _, _}, result), do: :ok, else: :error)
      }
    )

    case result do
      {:ok, v, conn} -> {:ok, remember(%{s | conn: conn, native_events?: false}, v)}
      {:error, e} -> {:error, e, s}
    end
  end

  defp request(s, kind, payload, timeout) do
    case Transport.request(s.conn, kind, payload, timeout) do
      {:ok, v, frames, conn} ->
        {{:ok, v, frames}, %{s | conn: conn}}

      {:error, %Error{code: code} = e, conn}
      when code in [:guardian_lost, :protocol_mismatch, :stale_attachment] ->
        :telemetry.execute([:sub, :native, :failure], %{count: 1}, %{
          stage: e.stage,
          outcome: code,
          transport: :port
        })

        Transport.close(conn)
        {{:error, e}, %{s | conn: nil, native_events?: false}}

      {:error, e, conn} ->
        {{:error, e}, %{s | conn: conn}}
    end
  end

  defp remember(s, v) when is_map(v) do
    snap = Status.from_wire(v)
    s = report_final(%{s | snapshot: snap}, snap)

    if snap.phase == :finalized do
      notify_monitors(s, snap.event_seq, %Event{tag: :finalized, snapshot: snap})
    else
      s
    end
  end

  defp report_final(%{cleanup_reported?: false} = s, %Status{
         phase: :finalized,
         final: %Sub.Contract.Result{} = result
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

    :telemetry.execute([:sub, :cleanup, :stop], measurements, %{
      confirmation: confirmation,
      reason: reason,
      lifetime: s.lifetime
    })

    %{s | cleanup_reported?: true}
  end

  defp report_final(s, _), do: s

  defp adopt(s, owner) do
    if s.owner_ref, do: Process.demonitor(s.owner_ref, [:flush])
    %{s | owner: owner, owner_ref: if(is_pid(owner), do: Process.monitor(owner), else: nil)}
  end

  defp disconnect(s) do
    if s.conn do
      :telemetry.execute([:sub, :attachment, :change], %{count: 1}, %{
        cause: :disconnect,
        lifetime: s.lifetime,
        outcome: :ok
      })
    end

    Transport.close(s.conn)
    %{s | conn: nil, native_events?: false}
  end

  defp remove_monitor(s, ref) do
    {m, monitors} = Map.pop(s.monitors, ref)
    if m, do: Process.demonitor(m.mon, [:flush])
    Registry.unregister(@registry, {:monitor, ref})
    %{s | monitors: monitors}
  end

  defp deliver_monitor(s, ref, m, seq, event) do
    send(m.pid, {:sub, ref, s.handle.id, seq, event})
    %{m | seq: seq, outstanding: true, pending: nil}
  end

  defp notify_monitors(s, seq, %Event{} = event) do
    monitors =
      Map.new(s.monitors, fn {ref, m} ->
        latest =
          case m.pending do
            {pending_seq, _} -> max(pending_seq, m.seq)
            nil -> m.seq
          end

        cond do
          seq <= latest ->
            {ref, m}

          not m.outstanding ->
            {ref, deliver_monitor(s, ref, m, seq, event)}

          m.pending == nil or event.tag == :finalized ->
            {ref, %{m | pending: {seq, event}}}

          match?({_, %Event{tag: :finalized}}, m.pending) ->
            {ref, m}

          true ->
            coalesced = %Event{
              tag: :monitor_overrun,
              snapshot: event.snapshot,
              detail: %{latest_tag: event.tag}
            }

            {ref, %{m | pending: {seq, coalesced}}}
        end
      end)

    %{s | monitors: monitors}
  end

  @event_tags ~w(started attachment_changed stdin_closed stream_closed root_exited cancellation_stage containment_finalized finalized recovery_required gap monitor_overrun)a
  defp native_event(s, %{"event_seq" => seq, "tag" => tag, "snapshot" => snapshot} = value)
       when is_integer(seq) and seq >= 0 and is_map(snapshot) do
    # The authenticated channel is tied to this incarnation. Validate again
    # before publishing a lifecycle event to user code.
    if snapshot["session_id"] == hex(s.handle.id) and
         snapshot["incarnation"] == hex(s.handle.incarnation) and
         snapshot["namespace_id"] == hex(s.handle.namespace) and
         snapshot["attachment_epoch"] == Integer.to_string(s.conn.epoch) and
         snapshot["event_seq"] == seq do
      snap = Status.from_wire(snapshot)

      tag =
        if snap.phase == :finalized,
          do: :finalized,
          else: Enum.find(@event_tags, :monitor_overrun, &(Atom.to_string(&1) == tag))

      s = if is_nil(s.snapshot) or s.snapshot.event_seq <= seq, do: %{s | snapshot: snap}, else: s
      s = report_final(s, snap)
      if tag == :cancellation_stage, do: report_cancel(value["data"])
      s = notify_monitors(s, seq, %Event{tag: tag, snapshot: snap, detail: value["data"]})

      if s.lifetime == :terminate_on_vm_exit and snap.phase == :finalized and
           (snap.cleanup == :not_requested or match?({:confirmed, _}, snap.cleanup)),
         do: Namespace.shrink(self(), snap.retained_bytes || 0)

      # ACK the native window independently of each local subscriber's ACK.
      # The subscriber only controls its own single outstanding notification.
      {result, s} = request(%{s | native_events?: true}, :event_ack, %{event_seq: seq}, 5000)
      if match?({:ok, _, _}, result), do: s, else: %{s | native_events?: false}
    else
      disconnect(s)
    end
  end

  defp native_event(s, _), do: disconnect(s)

  defp report_cancel(%{
         "stage" => stage,
         "scope" => scope,
         "outcome" => outcome,
         "elapsed_ms" => elapsed
       })
       when stage in ["interrupt", "terminate", "kill"] and scope in ["root", "containment"] and
              outcome in ["delivered", "unsupported", "failed", "no_process"] and
              is_integer(elapsed) and elapsed >= 0 do
    :telemetry.execute([:sub, :cancel, :stage], %{elapsed_ms: elapsed}, %{
      stage: stage,
      scope: scope,
      outcome: outcome
    })
  end

  defp report_cancel(_), do: :ok

  defp schedule_monitor(%{timer: nil, monitors: m} = s) when map_size(m) > 0,
    do: %{s | timer: Process.send_after(self(), :monitor_tick, 100)}

  defp schedule_monitor(s), do: s
  @impl true
  def handle_info({:transport, ref, {:down, _}}, %{conn: %{ref: ref}} = s),
    do: {:noreply, %{s | conn: nil, native_events?: false}}

  def handle_info({:transport, ref, {:frame, frame}}, %{conn: %{ref: ref, epoch: epoch}} = s) do
    case Transport.event(frame, epoch) do
      {:ok, value} -> {:noreply, native_event(s, value)}
      :error -> {:noreply, s}
    end
  end

  def handle_info({:sub_native_event, ref, epoch, value}, %{conn: %{ref: ref, epoch: epoch}} = s),
    do: {:noreply, native_event(s, value)}

  def handle_info({:sub_native_event, _, _, _}, s), do: {:noreply, s}
  def handle_info({:transport, _, _}, s), do: {:noreply, s}

  def handle_info({:DOWN, ref, :process, _, _}, %{owner_ref: ref} = s) do
    s = %{s | owner: nil, owner_ref: nil}

    if s.owner_death == :terminate and s.conn do
      {_res, s} =
        request(
          s,
          :cancel,
          %{op_id: random_hex(), scope: :containment, reason: :owner_down},
          5000
        )

      {:noreply, s}
    else
      {:noreply, if(s.lifetime == :recover, do: %{disconnect(s) | delivered: %{}}, else: s)}
    end
  end

  def handle_info({:DOWN, ref, :process, _, _}, s) do
    case Enum.find(s.monitors, fn {_id, m} -> m.mon == ref end) do
      {id, _} -> {:noreply, remove_monitor(s, id)}
      nil -> {:noreply, s}
    end
  end

  # A guardian may exit immediately after final publication, and older
  # compatible guardians may not push lifecycle frames. In those cases only,
  # reconcile through the authoritative snapshot/retained reader.
  def handle_info(:monitor_tick, s) do
    s = %{s | timer: nil}

    cond do
      map_size(s.monitors) == 0 ->
        {:noreply, s}

      s.conn != nil and s.native_events? ->
        {:noreply, schedule_monitor(s)}

      true ->
        {res, s, _} = status(s, 1000)

        case res do
          {:ok, snap} ->
            tag = if snap.phase == :finalized, do: :finalized, else: :monitor_overrun
            s = notify_monitors(s, snap.event_seq, %Event{tag: tag, snapshot: snap})
            {:noreply, schedule_monitor(s)}

          _ ->
            {:noreply, schedule_monitor(s)}
        end
    end
  end

  @impl true
  def format_status(status),
    do: status |> Map.put(:state, :redacted) |> Map.put(:message, :redacted)

  @impl true
  def terminate(_, s), do: Transport.close(s.conn)
  defp random_hex, do: hex(:crypto.strong_rand_bytes(16))
  defp hex(b), do: Base.encode16(b, case: :lower)
end
