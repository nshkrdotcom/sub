defmodule SubInd.Runtime.Connection do
  @moduledoc false
  use GenServer
  alias SubCore.Contract.Error
  alias SubCore.{Deadline, Wire}
  alias SubCore.Wire.{Correlation, DataBinding}
  alias SubInd.Runtime.Ledger
  alias SubInd.{Route, Transport}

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
       claim: nil,
       pending: [],
       deadlines: %{},
       data: nil,
       data_retiring: %{},
       data_watchers: %{},
       data_pending: nil,
       data_waiter: nil,
       data_retirement: nil
     }}
  end

  @impl true
  def handle_call({:activate, grant}, {owner, _}, %{owner: owner, grant: grant} = s) do
    if Process.alive?(owner) and Ledger.activated?(owner, grant, self()) == true,
      do: {:reply, :ok, %{s | active?: true}},
      else: {:reply, {:error, :invalid_activation}, s}
  end

  def handle_call(_, _, s), do: {:reply, {:error, :invalid_activation}, s}

  @impl true
  def handle_info({:owner_retire, owner}, %{owner: owner} = s),
    do: {:stop, :normal, disconnect(s, :guardian_lost)}

  def handle_info({:DOWN, ref, :process, owner, _}, %{monitor: ref, owner: owner} = s),
    do: {:stop, :normal, disconnect(s, :guardian_lost)}

  def handle_info({:EXIT, owner, _}, %{owner: owner} = s),
    do: {:stop, :normal, disconnect(s, :guardian_lost)}

  def handle_info({:run, token, {:connect, generation, claim}, at, _}, %{active?: true} = s) do
    case {Process.alive?(s.owner) and Process.alive?(claim.endpoint),
          Deadline.watchdog(at, now())} do
      {true, {:ok, progress}} ->
        s = %{disconnect(s, :guardian_lost) | claim: claim}

        connected(
          s,
          token,
          generation,
          open_control(s.config.anchor, claim, at, progress, s.owner, s.grant)
        )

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
    cond do
      not Process.alive?(s.owner) ->
        {:stop, :normal, disconnect(s, :guardian_lost)}

      at <= now() ->
        complete(s, token, {:error, local_timeout()}, :connected)
        {:noreply, s}

      data_request?(s, kind, payload) ->
        data_request(s, token, kind, payload, at, trace)

      kind == :bind_data and match?(%{ready?: true}, s.data) ->
        complete(s, token, {:ok, %{"data_ready" => true}, []}, :connected)
        {:noreply, s}

      not Correlation.available?(s.pending, kind) ->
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

  def handle_info(
        {:data_ready, grant, token, actor},
        %{data: %{grant: grant, actor: actor, binding: %{token: token}} = data} = s
      ) do
    next = %{s | data: %{data | ready?: true}}
    {:noreply, finish_data_waiter(next, {:ok, %{"data_ready" => true}, []})}
  end

  def handle_info(
        {:data_completed, grant, binding, token, result},
        %{data_pending: {grant, binding, token, kind}} = s
      ) do
    next =
      deliver(s, kind, result, fn ->
        complete(s, token, result, if(s.conn, do: :connected, else: :disconnected))
        %{s | data_pending: nil}
      end)

    {:noreply, next}
  end

  def handle_info({:data_completed, _, _, _, _}, s), do: {:noreply, s}

  def handle_info(
        {:data_lost, grant, token, actor, error},
        %{data: %{grant: grant, actor: actor, binding: %{token: token}} = data} = s
      ) do
    {:noreply, lose_data(s, data, error)}
  end

  def handle_info({:data_disposed, grant, token, actor}, s) do
    data = if s.data && s.data.grant == grant, do: s.data, else: s.data_retiring[grant]

    if data && data.actor == actor && data.binding.token == token do
      if Map.get(data, :down?, false) do
        {:noreply, forget_data(s, data)}
      else
        data = Map.put(data, :disposed?, true)

        {:noreply,
         %{
           s
           | data: if(s.data && s.data.grant == grant, do: nil, else: s.data),
             data_retiring: Map.put(s.data_retiring, grant, data),
             data_watchers: Map.put(s.data_watchers, data.monitor, data)
         }}
      end
    else
      {:noreply, s}
    end
  end

  def handle_info({:data_unresolved, _, _, _}, s), do: {:noreply, s}

  def handle_info({:timeout, timer, :data_ready_timeout}, %{data_waiter: %{timer: timer}} = s) do
    error = Error.new(:timeout, :data, :reconcile, %{effect: :possible})
    next = finish_data_waiter(s, {:error, error})
    if s.data, do: Route.close_data(s.data)
    {:noreply, next}
  end

  def handle_info(
        {:retirement_failed, token},
        %{data_retirement: %{binding: %{token: token}}} = s
      ),
      do: {:noreply, disconnect(s, :guardian_lost)}

  def handle_info({:retirement_failed, _}, s), do: {:noreply, s}

  def handle_info({:DOWN, ref, :process, _actor, _}, s) do
    case Map.pop(s.data_watchers, ref) do
      {nil, _} ->
        {:noreply, s}

      {data, watchers} ->
        next = %{s | data_watchers: watchers}
        data = Map.put(data, :down?, true)

        cond do
          Map.get(data, :disposed?, false) ->
            {:noreply, forget_data(next, data)}

          s.data && s.data.grant == data.grant ->
            error = Error.new(:outcome_unknown, :data, :reconcile, %{effect: :possible})
            {:noreply, lose_data(next, data, error)}

          true ->
            {:noreply, %{next | data_retiring: Map.put(next.data_retiring, data.grant, data)}}
        end
    end
  end

  def handle_info(message, %{conn: conn} = s) when not is_nil(conn) do
    case Transport.normalize(conn, message) do
      {:data, raw} -> packet(s, raw)
      {:closed, reason} -> {:noreply, disconnect(s, :guardian_lost, close_reason(reason))}
      :ignore -> {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp connected(s, token, generation, {:ok, snapshot, conn}) do
    send(s.owner, {:io_completed, self(), token, {:ok, snapshot, conn.epoch}, :connected})
    {initial, conn} = Map.pop(conn, :initial_event)
    if initial, do: send(s.owner, {:io_event, self(), generation, conn.epoch, initial})
    {:noreply, %{s | conn: conn, generation: generation}}
  end

  defp connected(s, token, _, {:error, error}) do
    complete(s, token, {:error, error}, :disconnected)
    {:noreply, s}
  end

  defp data_request?(_, kind, _) when kind in [:write, :close_stdin, :credit, :ack], do: true

  defp data_request?(s, :op_status, payload),
    do: payload[:op_id] != Base.encode16(s.config.anchor.operation_id, case: :lower)

  defp data_request?(_, _, _), do: false

  defp data_request(
         %{data: %{actor: _} = data, data_pending: nil} = s,
         token,
         kind,
         payload,
         at,
         trace
       ) do
    send(data.actor, {:request, data.grant, token, kind, payload, at, trace})
    send(s.owner, {:io_submitted, self(), token})
    {:noreply, %{s | data_pending: {data.grant, data.binding.token, token, kind}}}
  end

  defp data_request(s, token, _, _, _, _) do
    complete(
      s,
      token,
      {:error, Error.new(:stale_attachment, :data, :safe, %{effect: :not_applied})},
      :connected
    )

    {:noreply, s}
  end

  defp enqueue(s, token, {kind, payload}, at, trace, progress) do
    case Transport.enqueue(s.conn, kind, payload, at, trace) do
      {:ok, sent} ->
        timer = Process.send_after(self(), {:wire_expired, token}, max(0, progress - now()))

        next = %{
          s
          | conn: sent,
            pending: s.pending ++ [{token, kind, sent, timer}],
            deadlines: Map.put(s.deadlines, token, {at, trace})
        }

        send(s.owner, {:io_submitted, self(), token})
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
      {:ok, %{kind: :event} = frame} -> event(s, frame)
      {:ok, frame} -> reply(s, frame)
      _ -> {:noreply, disconnect(s, :protocol_mismatch)}
    end
  end

  defp event(s, frame) do
    case Transport.event(s.conn, frame) do
      {:ok, value, conn} ->
        send(s.owner, {:io_event, self(), s.generation, conn.epoch, value})
        rearm(%{s | conn: conn})

      _ ->
        {:noreply, disconnect(s, :protocol_mismatch)}
    end
  end

  defp reply(s, frame) do
    case Correlation.take(s.pending, frame) do
      {:ok, entry, rest} -> correlated_reply(s, frame, entry, rest)
      :error -> {:noreply, disconnect(s, :protocol_mismatch)}
    end
  end

  defp correlated_reply(s, frame, {token, kind, sent, timer}, rest) do
    case Wire.response(sent, kind, frame) do
      {:progress, offer, _} when kind == :start ->
        {at, trace} = Map.fetch!(s.deadlines, token)

        if is_nil(s.data) do
          case start_data(s, offer, at, trace) do
            {:ok, next} -> rearm(next)
            {:error, _, next} -> {:noreply, disconnect(next, :protocol_mismatch)}
          end
        else
          {:noreply, disconnect(s, :protocol_mismatch)}
        end

      {:ok, offer, _, _} when kind == :bind_data ->
        Process.cancel_timer(timer)
        {at, trace} = Map.fetch!(s.deadlines, token)
        next = %{s | pending: rest, deadlines: Map.delete(s.deadlines, token)}

        case start_data(next, offer, at, trace) do
          {:ok, next} ->
            wait = :erlang.start_timer(max(0, at - now()), self(), :data_ready_timeout)
            rearm(%{next | data_waiter: %{token: token, timer: wait}})

          {:error, error, failed} ->
            complete(failed, token, {:error, local_data_error(error)}, :connected)
            rearm(failed)
        end

      {:ok, %{"retired" => retired}, _, _} when kind == :unbind_data and is_boolean(retired) ->
        Process.cancel_timer(timer)
        rearm(retire_data_control(%{s | pending: rest}))

      {:error, %{code: code}, _}
      when code in [:protocol_mismatch, :guardian_lost, :stale_attachment] ->
        {:noreply, disconnect(s, code)}

      {:error, _, _} when kind == :unbind_data ->
        {:noreply, disconnect(s, :protocol_mismatch)}

      result ->
        value =
          case result do
            {:ok, value, frames, _} -> {:ok, value, frames}
            {:error, error, _} -> {:error, error}
          end

        next =
          deliver(s, kind, value, fn ->
            Process.cancel_timer(timer)

            next =
              retire_data_control(%{s | pending: rest, deadlines: Map.delete(s.deadlines, token)})

            complete(next, token, value, :connected)
            next
          end)

        rearm(next)
    end
  end

  defp start_data(s, offer, at, trace) do
    case DataBinding.offer(s.config.anchor.handle, s.conn.epoch, offer, now(), at) do
      {:ok, binding} when is_nil(s.data_waiter) and is_nil(s.data_pending) ->
        next = retire_current(s)
        grant = make_ref()

        bridge? =
          s.config.anchor.handle.mode == :local_independent and match?({:win32, _}, :os.type())

        case Ledger.data_reserve(self(), next.grant, grant, binding.token, bridge?) do
          :ok -> create_data_owner(next, binding, grant, trace)
          {:error, error} -> {:error, error, next}
        end

      _ ->
        {:error, Error.new(:protocol_mismatch, :data, :reconcile), s}
    end
  end

  defp create_data_owner(s, binding, grant, trace) do
    authorization = %{
      id: grant,
      client: s.claim.client,
      observer: {Ledger, s.grant},
      trace: trace
    }

    case Route.open_data(s.config.anchor, binding, self(), authorization, binding.deadline) do
      {:ok, actor} ->
        case Ledger.data_register(self(), s.grant, grant, actor) do
          :ok ->
            ref = Process.monitor(actor)

            data = %{
              actor: actor,
              monitor: ref,
              grant: grant,
              binding: binding,
              client: s.claim.client,
              ready?: false
            }

            GenServer.cast(actor, {:activate, grant})
            {:ok, %{s | data: data, data_watchers: Map.put(s.data_watchers, ref, data)}}

          {:error, error} ->
            Route.close_data(%{client: s.claim.client, actor: actor, grant: grant})
            Ledger.data_release_unopened(self(), s.grant, grant)
            {:error, error, s}
        end

      error ->
        Ledger.data_release_unopened(self(), s.grant, grant)

        {:error,
         case error do
           {:error, reason} -> reason
           _ -> :data_actor_start
         end, s}
    end
  end

  defp forget_data(s, data) do
    %{
      s
      | data: if(s.data && s.data.grant == data.grant, do: nil, else: s.data),
        data_retiring: Map.delete(s.data_retiring, data.grant),
        data_watchers: Map.delete(s.data_watchers, data.monitor)
    }
  end

  defp retire_current(%{data: nil} = s), do: s

  defp retire_current(s) do
    Route.close_data(s.data)
    %{s | data: nil, data_retiring: Map.put(s.data_retiring, s.data.grant, s.data)}
  end

  defp lose_data(s, data, error) do
    if s.conn && s.data_pending do
      {_, _, _, kind} = s.data_pending
      native_failure(s, :data, error.code, kind)
    end

    next = fail_data_request(s, error) |> finish_data_waiter({:error, error})

    retire_data_control(%{
      next
      | data: nil,
        data_retiring: Map.put(next.data_retiring, data.grant, data),
        data_retirement: retirement(data.binding)
    })
  end

  defp retirement(binding), do: %{binding: binding, deadline: now() + 5000}
  defp retire_data_control(%{data_retirement: nil} = s), do: s
  defp retire_data_control(%{conn: nil} = s), do: s

  defp retire_data_control(s) do
    if Correlation.available?(s.pending, :unbind_data) do
      %{binding: binding, deadline: at} = s.data_retirement

      case Transport.enqueue(s.conn, :unbind_data, DataBinding.unbind(binding), at, nil) do
        {:ok, sent} ->
          token = {:data_retirement, binding.token}
          timer = Process.send_after(self(), {:wire_expired, token}, max(0, at - now()))

          %{
            s
            | conn: sent,
              data_retirement: nil,
              pending: s.pending ++ [{token, :unbind_data, sent, timer}]
          }

        _ ->
          send(self(), {:retirement_failed, binding.token})
          s
      end
    else
      s
    end
  end

  defp finish_data_waiter(%{data_waiter: nil} = s, _), do: s

  defp finish_data_waiter(s, result) do
    Process.cancel_timer(s.data_waiter.timer)
    complete(s, s.data_waiter.token, result, if(s.conn, do: :connected, else: :disconnected))
    %{s | data_waiter: nil}
  end

  defp fail_data_request(%{data_pending: nil} = s, _), do: s

  defp fail_data_request(s, error) do
    {_, _, token, _} = s.data_pending
    complete(s, token, {:error, error}, if(s.conn, do: :connected, else: :disconnected))
    %{s | data_pending: nil}
  end

  defp local_data_error(%Error{} = error), do: error
  defp local_data_error(_), do: Error.new(:unreachable, :data, :reconcile, %{effect: :possible})

  defp rearm(s) do
    case Transport.rearm(s.conn) do
      :ok ->
        {:noreply, s}

      _ ->
        {:noreply, disconnect(s, :guardian_lost, :rearm_failed)}
    end
  end

  # Both lanes have already checked the native reply against the exact request.
  # In the isolated test VM, withhold one receipt before completing its flight.
  if Application.compile_env(:sub_ind_core, :transport_reply_loss_test_hook, false) do
    defp deliver(s, kind, {:ok, _, [%{kind: :reply} = frame]}, accept) do
      case :persistent_term.get({__MODULE__, self()}, nil) do
        {^kind, observer} ->
          send(observer, {:mutation_reply, self(), frame})
          s

        _ ->
          accept.()
      end
    end
  end

  defp deliver(_s, _kind, _result, accept), do: accept.()

  defp complete(s, token, result, link),
    do: send(s.owner, {:io_completed, self(), token, result, link})

  def open_control(anchor, claim, at, progress, owner, grant) do
    if anchor.handle.mode == :local_independent and match?({:win32, _}, :os.type()) do
      bridge = make_ref()

      identity =
        Map.take(anchor.handle, [:provider, :mode, :host, :namespace, :id, :incarnation])

      with :ok <- Ledger.control_reserve(self(), grant, bridge, identity) do
        ownership = %{ledger: Ledger, row: grant, grant: bridge, identity: identity}

        result =
          Route.connect(
            anchor,
            Map.put(claim, :control_bridge, ownership),
            at,
            progress,
            owner
          )

        if match?({:error, _}, result),
          do: Ledger.control_release_unopened(self(), grant, bridge)

        result
      end
    else
      Route.connect(anchor, claim, at, progress, owner)
    end
  end

  defp native_failure(s, stage, code, kind) do
    :telemetry.execute([:sub_ind, :native, :failure], %{count: 1}, %{
      stage: stage,
      outcome: code,
      transport: s.conn.adapter,
      operation: kind,
      lifetime: :independent
    })
  end

  defp close_reason(reason) when reason in [:closed, :stdout_eof, :normal, :econnreset, :timeout],
    do: reason

  defp close_reason(status) when status in 0..4_294_967_295, do: {:exit_status, status}
  defp close_reason(_), do: :closed

  defp disconnect(s, code, reason \\ nil) do
    if s.conn do
      kind =
        case {s.pending, s.data_pending} do
          {[{_, kind, _, _} | _], _} -> kind
          {[], {_, _, _, kind}} -> kind
          _ -> :idle
        end

      native_failure(s, :transport, code, kind)
    end

    Transport.close(s.conn)
    public = if code == :guardian_lost, do: :unreachable, else: code
    detail = if reason, do: %{effect: :possible, reason: reason}, else: %{effect: :possible}
    error = Error.new(public, :transport, :reconcile, detail)

    for {token, kind, _, timer} <- s.pending do
      Process.cancel_timer(timer)
      if kind != :unbind_data, do: complete(s, token, {:error, error}, :disconnected)
    end

    if s.conn && Enum.all?(s.pending, fn {_, kind, _, _} -> kind == :unbind_data end),
      do: send(s.owner, {:io_down, self(), s.generation, reason || code})

    next =
      %{s | conn: nil, generation: nil, pending: [], deadlines: %{}, data_retirement: nil}
      |> fail_data_request(error)
      |> finish_data_waiter({:error, error})
      |> retire_current()

    for {_, data} <- next.data_retiring, do: Route.close_data(data)
    next
  end

  defp local_timeout, do: Error.new(:timeout, :transport, :safe, %{effect: :not_applied})
  defp now, do: System.monotonic_time(:millisecond)
  @impl true
  def format_status(status),
    do: status |> Map.put(:state, :redacted) |> Map.put(:message, :redacted)

  @impl true
  def terminate(_, s) do
    Transport.close(s.conn)
    if s.data, do: Route.close_data(s.data)
    for {_, data} <- s.data_retiring, do: Route.close_data(data)
    :ok
  end
end
