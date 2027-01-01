defmodule Sub.Runtime.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias Sub.{Core, Transport}
  alias Sub.Runtime.{Ledger, Namespace}
  alias SubCore.Contract.Error
  alias SubCore.Wire
  alias SubCore.Effects.Slots
  alias SubCore.Wire.Correlation
  alias SubCore.Wire.DataBinding
  alias SubCore.Wire.DirectLease
  alias SubCore.Host.DataLane
  defdelegate submit(pid, table, op, timeout), to: SubCore.Effects.Slots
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
    key = Sub.Contract.Handle.key(handle)
    admission = Slots.new()
    grant = make_ref()

    identity =
      Map.take(handle, [:host, :mode, :namespace, :id, :incarnation])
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
               config[:platform] ||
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
         remote_lease: DirectLease.new(),
         lease_timer: nil,
         lease_ms:
           if(handle.mode == :remote_direct, do: config.artifact.plan.lease_ms, else: nil),
         data_module: if(handle.mode == :remote_direct, do: SubAgent.DataLane, else: DataLane),
         data: nil,
         data_pending: nil,
         data_retiring: %{},
         data_watchers: %{},
         data_retirement: nil,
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
    {s, id} = SubCore.Effects.SessionEffects.admit(s, from, slot, op, deadline)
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

  def handle_info({:ssl, socket, packet}, %{conn: %{adapter: :tls, port: socket}} = s) do
    case Transport.rearm(s.conn) do
      :ok -> receive_packet(s, packet)
      _ -> lost(s, :guardian_lost)
    end
  end

  def handle_info({:ssl_closed, socket}, %{conn: %{adapter: :tls, port: socket}} = s),
    do: lost(s, :guardian_lost)

  def handle_info({:ssl_error, socket, _}, %{conn: %{adapter: :tls, port: socket}} = s),
    do: lost(s, :guardian_lost)

  def handle_info({port, _}, %{conn: %{port: port}} = s), do: lost(s, :guardian_lost)
  def handle_info({:EXIT, port, _}, %{conn: %{port: port}} = s), do: lost(s, :guardian_lost)

  def handle_info({:wire_expired, t}, s) do
    if List.keymember?(s.pending, t, 0), do: lost(s, :timeout), else: {:noreply, s}
  end

  def handle_info({:remote_proof_expired, sequence}, s) do
    case s.remote_lease.pending do
      %{sequence: ^sequence, deadline: deadline} ->
        if deadline <= System.monotonic_time(:millisecond),
          do: lost(s, :timeout),
          else: {:noreply, s}

      _ ->
        {:noreply, s}
    end
  end

  def handle_info(:remote_proof_failed, s), do: lost(s, :guardian_lost)

  def handle_info({:remote_proof_retry, sequence}, s) do
    case s.remote_lease.pending do
      %{sequence: ^sequence, submitted?: false} -> {:noreply, protected_progress(s)}
      _ -> {:noreply, s}
    end
  end

  def handle_info({:failed, t, e, link}, s), do: transition(s, {:completed, t, {:error, e}, link})

  def handle_info(
        {:data_ready, grant, token, actor},
        %{data: %{grant: grant, binding: %{token: token}, actor: actor} = data} = s
      ),
      do: {:noreply, %{s | data: %{data | ready?: true}}}

  def handle_info({:data_completed, grant, token, call, result}, s) do
    if s.data_pending == {grant, token, call} and data_owned?(s, grant, token),
      do: transition(%{s | data_pending: nil}, {:completed, call, result, :connected}),
      else: {:noreply, s}
  end

  def handle_info(
        {:data_lost, grant, token, actor, error},
        %{data: %{grant: grant, binding: %{token: token}, actor: actor} = data} = s
      ) do
    s = fail_data_pending(s, error, :connected)

    next = %{
      s
      | data: nil,
        data_retiring: Map.put(s.data_retiring, grant, data),
        data_retirement: retirement(data.binding)
    }

    {:noreply, protected_progress(next)}
  end

  def handle_info({:data_disposed, grant, token, actor}, s) do
    data = if s.data && s.data.grant == grant, do: s.data, else: s.data_retiring[grant]

    if data && data.grant == grant && data.actor == actor && data.binding.token == token do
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

  def handle_info(
        {:retirement_failed, token},
        %{data_retirement: %{binding: %{token: token}}} = s
      ),
      do: lost(s, :guardian_lost)

  def handle_info({:retirement_failed, _}, s), do: {:noreply, s}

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
    if data = s.data_watchers[ref] do
      data = Map.put(data, :down?, true)

      cond do
        Map.get(data, :disposed?, false) ->
          {:noreply, forget_data(s, data)}

        s.data && s.data.grant == data.grant ->
          s =
            fail_data_pending(
              s,
              Error.new(:outcome_unknown, :data, :reconcile, %{effect: :possible}),
              :connected
            )

          next = %{
            s
            | data: nil,
              data_retiring: Map.put(s.data_retiring, data.grant, data),
              data_watchers: Map.delete(s.data_watchers, ref),
              data_retirement: retirement(data.binding)
          }

          {:noreply, protected_progress(next)}

        true ->
          {:noreply,
           %{
             s
             | data_watchers: Map.delete(s.data_watchers, ref),
               data_retiring: Map.put(s.data_retiring, data.grant, data)
           }}
      end
    else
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
  end

  def handle_info(_, s), do: {:noreply, s}

  defp receive_packet(%{conn: conn} = s, packet) do
    case Wire.decode(packet) do
      {:ok, %{kind: :challenge} = frame} when not is_nil(s.lease_ms) ->
        case DirectLease.challenge(
               s.remote_lease,
               conn,
               frame,
               System.monotonic_time(:millisecond),
               s.lease_ms
             ) do
          {:ok, lease} ->
            observe_lease(s, :challenge, frame, lease)
            {:noreply, protected_progress(lease_timer(%{s | remote_lease: lease}))}

          :error ->
            lost(s, :protocol_mismatch)
        end

      {:ok, %{kind: :event} = f} ->
        case Transport.event(conn, f) do
          {:ok, value, c} -> transition(%{s | conn: c}, {:event, s.generation, c.epoch, value})
          _ -> lost(s, :protocol_mismatch)
        end

      {:ok, f} ->
        case Correlation.take(s.pending, f) do
          {:ok, {token, kind, sent, timer}, rest} ->
            complete(s, f, conn, token, kind, sent, timer, rest)

          :error ->
            lost(s, :protocol_mismatch)
        end

      _ ->
        lost(s, :protocol_mismatch)
    end
  end

  defp complete(s, f, conn, token, kind, sent, timer, rest) do
    case Wire.response(sent, kind, f) do
      {:progress, offer, _} when kind == :start ->
        case start_data(s, offer, s.start_deadline) do
          {:ok, next} -> {:noreply, next}
          {:error, _} -> lost(s, :protocol_mismatch)
        end

      {:ok, value, _, _} when kind == :ping ->
        case DirectLease.pong(s.remote_lease, value, s.lease_ms) do
          {:ok, lease} ->
            Process.cancel_timer(timer)
            observe_lease(s, :pong, f, lease)
            {:noreply, protected_progress(lease_timer(%{s | pending: rest, remote_lease: lease}))}

          :error ->
            lost(s, :protocol_mismatch)
        end

      {:ok, _value, _, _} when kind == :unbind_data ->
        Process.cancel_timer(timer)
        {:noreply, protected_progress(%{s | pending: rest})}

      {:ok, value, _, _} when kind == :hello ->
        Process.cancel_timer(timer)

        transition(
          %{s | conn: %{conn | epoch: 1}, pending: rest},
          {:completed, token, {:ok, value["state_summary"]}, :connected}
        )

      {:ok, value, frames, _} ->
        Process.cancel_timer(timer)

        transition(
          protected_progress(%{s | pending: rest}),
          {:completed, token, {:ok, value, frames}, :connected}
        )

      {:error, %Error{code: code}, _}
      when code in [:protocol_mismatch, :guardian_lost, :stale_attachment] ->
        lost(s, code)

      {:error, %Error{code: :busy, retry: :safe, detail: %{"effect" => "not_applied"}}, _}
      when kind == :ping ->
        Process.cancel_timer(timer)
        # Only the explicit correlated pre-effect refusal permits another echo
        # of this same native challenge. Its original response end is retained.
        proof = s.remote_lease.pending
        Process.send_after(self(), {:remote_proof_retry, proof.sequence}, 5)
        {:noreply, %{s | pending: rest, remote_lease: DirectLease.refused(s.remote_lease)}}

      {:error, _e, _} when kind in [:unbind_data, :ping] ->
        lost(s, :protocol_mismatch)

      {:error, e, _} ->
        Process.cancel_timer(timer)

        transition(
          protected_progress(%{s | pending: rest}),
          {:completed, token, {:error, e}, :connected}
        )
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

    next = fail_pending(s, closed, Error.new(code, :transport, :reconcile))

    if Enum.all?(s.pending, fn {_, kind, _, _} -> kind in [:unbind_data, :ping] end),
      do: transition(next, {:down, s.generation}),
      else: {:noreply, next}
  end

  defp fail_pending(s, closed, error) do
    for {t, kind, _, timer} <- s.pending do
      Process.cancel_timer(timer)
      if kind not in [:unbind_data, :ping], do: send(self(), {:failed, t, error, :disconnected})
    end

    closed
  end

  defp close(s) do
    s =
      fail_data_pending(
        s,
        Error.new(:guardian_lost, :data, :reconcile, %{effect: :possible}),
        :disconnected
      )

    if s.data, do: s.data.module.retire(s.data.actor, s.data.grant)
    for {_, data} <- s.data_retiring, do: data.module.retire(data.actor, data.grant)
    Transport.close(s.conn)
    if s.lease_timer, do: Process.cancel_timer(s.lease_timer)
    %{s | conn: nil, pending: [], generation: nil, lease_timer: nil}
  end

  defp dispatch(s, token, kind, payload, deadline) do
    if data_request?(s, kind, payload) do
      case s.data do
        %{ready?: true} = data when is_nil(s.data_pending) ->
          data.module.request(
            data.actor,
            data.grant,
            token,
            kind,
            payload,
            deadline,
            call_trace(s, token)
          )

          %{
            s
            | client: SubCore.Calls.submitted(s.client, token),
              data_pending: {data.grant, data.binding.token, token}
          }

        _ ->
          send(
            self(),
            {:failed, token, Error.new(:stale_attachment, :data, :safe, %{effect: :not_applied}),
             :connected}
          )

          s
      end
    else
      dispatch_control(s, token, kind, payload, deadline)
    end
  end

  defp dispatch_control(s, token, kind, payload, deadline) do
    trace = if kind in [:hello, :start], do: s.launch_trace, else: call_trace(s, token)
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

  defp fail_data_pending(%{data_pending: nil} = s, _, _), do: s

  defp fail_data_pending(s, error, link) do
    {_, _, token} = s.data_pending
    send(self(), {:failed, token, error, link})
    %{s | data_pending: nil}
  end

  defp data_request?(_, kind, _) when kind in [:write, :close_stdin, :credit, :ack], do: true

  defp data_request?(%{client: %{start_operation: op}}, :op_status, payload) when is_binary(op),
    do: payload[:op_id] != Base.encode16(op, case: :lower)

  defp data_request?(_, :op_status, _), do: true
  defp data_request?(_, _, _), do: false

  defp data_owned?(s, grant, token) do
    data = if s.data && s.data.grant == grant, do: s.data, else: s.data_retiring[grant]
    data && data.binding.token == token
  end

  defp forget_data(s, data) do
    %{
      s
      | data: if(s.data && s.data.grant == data.grant, do: nil, else: s.data),
        data_retiring: Map.delete(s.data_retiring, data.grant),
        data_watchers: Map.delete(s.data_watchers, data.monitor)
    }
  end

  defp start_data(%{data: nil} = s, offer, deadline) do
    with {:ok, binding} <-
           DataBinding.offer(
             s.client.handle,
             s.conn.epoch,
             offer,
             System.monotonic_time(:millisecond),
             deadline
           ),
         data_grant = make_ref(),
         :ok <- Ledger.data_reserve(self(), s.grant, data_grant, binding.token) do
      options = %{
        owner: self(),
        grant: data_grant,
        binding: binding,
        observer: {Ledger, s.grant},
        trace: s.launch_trace
      }

      options =
        if s.client.handle.mode == :remote_direct,
          do: Map.put(options, :client, s.artifact.remote),
          else: Map.put(options, :artifact, s.artifact.binding)

      case s.data_module.start_link(options) do
        {:ok, actor} ->
          case Ledger.data_register(self(), s.grant, data_grant, actor) do
            :ok ->
              monitor = Process.monitor(actor)

              data = %{
                module: s.data_module,
                actor: actor,
                monitor: monitor,
                grant: data_grant,
                binding: binding,
                ready?: false
              }

              s.data_module.activate(actor, data_grant)
              {:ok, %{s | data: data, data_watchers: Map.put(s.data_watchers, monitor, data)}}

            error ->
              # Init is inert and activate has not been sent. Even if the
              # register reply was lost, the ledger proves no open was allowed.
              s.data_module.retire(actor, data_grant)
              Ledger.data_release_unopened(self(), s.grant, data_grant)
              error
          end

        _ ->
          Ledger.data_release_unopened(self(), s.grant, data_grant)
          {:error, :data_actor_start}
      end
    end
  end

  defp start_data(_, _, _), do: {:error, :existing_data_owner}

  defp retirement(binding),
    do: %{binding: binding, deadline: System.monotonic_time(:millisecond) + 5000}

  defp lease_timer(s) do
    if s.lease_timer, do: Process.cancel_timer(s.lease_timer)

    timer =
      case s.remote_lease.pending do
        %{sequence: sequence, deadline: deadline} ->
          Process.send_after(
            self(),
            {:remote_proof_expired, sequence},
            max(0, deadline - System.monotonic_time(:millisecond))
          )

        nil ->
          nil
      end

    %{s | lease_timer: timer}
  end

  defp protected_progress(%{conn: nil} = s), do: s

  defp protected_progress(s) do
    case DirectLease.due(s.remote_lease) do
      {:ok, proof} ->
        if Correlation.available?(s.pending, :ping) do
          payload = %{challenge_seq: proof.sequence, nonce: proof.nonce}

          case Transport.enqueue(s.conn, :ping, payload, proof.deadline, s.launch_trace) do
            {:ok, sent} ->
              token = {:remote_proof, proof.sequence}

              timer =
                Process.send_after(
                  self(),
                  {:wire_expired, token},
                  max(0, proof.deadline - System.monotonic_time(:millisecond))
                )

              %{
                s
                | conn: sent,
                  remote_lease: DirectLease.submitted(s.remote_lease),
                  pending: s.pending ++ [{token, :ping, sent, timer}]
              }

            {:error, _} ->
              send(self(), :remote_proof_failed)
              s
          end
        else
          s
        end

      :none ->
        retire_data_control(s)
    end
  end

  if Application.compile_env(:sub, :native_lease_observer, false) do
    # A test build can observe actual received native packets. This hook never
    # synthesizes a challenge, PONG, workload, deadline or lease decision.
    defp observe_lease(s, phase, frame, lease) do
      handle = s.client.handle

      observer =
        :persistent_term.get(
          {__MODULE__, :native_lease_observer, handle.namespace, handle.id},
          nil
        )

      if is_pid(observer) do
        identity = Map.take(handle, [:host, :mode, :namespace, :id, :incarnation])

        receipt = %{
          source: :native_control,
          attachment_epoch: frame.epoch,
          request: frame.request,
          challenge_seq: frame.payload["challenge_seq"],
          observed_at: System.monotonic_time(:millisecond),
          response_end: if(lease.pending, do: lease.pending.deadline, else: nil),
          lease_remaining_ms: frame.payload["lease_remaining_ms"]
        }

        send(observer, {:sub_native_lease, identity, phase, receipt})
      end
    end
  else
    defp observe_lease(_, _, _, _), do: :ok
  end

  defp retire_data_control(%{data_retirement: nil} = s), do: s

  defp retire_data_control(s) do
    if Correlation.available?(s.pending, :unbind_data) do
      %{binding: binding, deadline: deadline} = s.data_retirement

      case Transport.enqueue(s.conn, :unbind_data, DataBinding.unbind(binding), deadline, nil) do
        {:ok, sent} ->
          token = {:data_retirement, binding.token}

          timer =
            Process.send_after(
              self(),
              {:wire_expired, token},
              max(0, deadline - System.monotonic_time(:millisecond))
            )

          %{
            s
            | conn: sent,
              data_retirement: nil,
              pending: s.pending ++ [{token, :unbind_data, sent, timer}]
          }

        {:error, _} ->
          # A failed protected disposal path does not mint a fresh deadline.
          send(self(), {:retirement_failed, binding.token})
          s
      end
    else
      s
    end
  end

  defp call_trace(s, token) do
    case pending_call(s, token) do
      %{id: id} ->
        case s.calls[id] do
          %{from: {_, {:async, _, _, ctx}}} -> ctx
          _ -> nil
        end

      _ ->
        nil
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
      not Correlation.available?(s.pending, kind) ->
        {:error, Error.new(:busy, :transport, :safe, %{effect: :not_applied})}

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
    case {s.client.stop_flight, s.client.progress_flight} do
      {{call, %{token: ^token}}, _} -> call
      {_, {call, %{token: ^token}}} -> call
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
           {:ok, conn, hello} <- Transport.open(s.artifact, s.client.handle, deadline) do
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
    Registry.unregister(@registry, Sub.Contract.Handle.key(h))

    # The namespace monitor may not have observed this actor's exit yet.
    # Retire an already inactive direct slot before acknowledging forget.
    :ok = Ledger.release_terminal(self(), s.grant)

    %{s | stop?: true}
  end

  defp interpret(effect, s), do: SubCore.Effects.SessionEffects.interpret(effect, s)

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
  def terminate(_, s) do
    if s.data, do: s.data.module.retire(s.data.actor, s.data.grant)
    for {_, data} <- s.data_retiring, do: data.module.retire(data.actor, data.grant)
    Transport.close(s.conn)
  end
end
