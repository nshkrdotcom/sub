defmodule Sub.Runtime.Ledger do
  @moduledoc false
  use GenServer
  alias Sub.Core
  alias SubCore.Contract.{Error, Result, Status}
  @row_key {__MODULE__, :record}
  @domain_key {__MODULE__, :domain}

  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def reserve(actor, grant, identity, bytes), do: call({:reserve, actor, grant, identity, bytes})
  def engage(actor, grant, operation), do: call({:engage, actor, grant, operation})
  def release_unstarted(actor, grant), do: call({:release, actor, grant, :reserved, nil})

  def release_rejected(actor, grant, operation),
    do: call({:release, actor, grant, :engaged, operation})

  def shrink(actor, grant, proof), do: call({:shrink, actor, grant, proof})
  def release_terminal(actor, grant), do: call({:release_terminal, actor, grant})

  def data_reserve(actor, grant, data_grant, token),
    do: call({:data_reserve, actor, grant, data_grant, token})

  def data_register(actor, grant, data_grant, data_actor),
    do: call({:data_register, actor, grant, data_grant, data_actor})

  def data_release_unopened(actor, grant, data_grant),
    do: call({:data_release_unopened, actor, grant, data_grant})

  defp call(message) do
    GenServer.call(__MODULE__, message)
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :spawn, :reconcile)}
  end

  @impl true
  def init(_) do
    case Core.capacity(Application.get_env(:sub, :direct_capacity)) do
      {:ok, capacity} ->
        records =
          for {{@row_key, grant}, row} <- :persistent_term.get(), into: %{}, do: {grant, row}

        domain =
          case :persistent_term.get(@domain_key, nil) do
            nil ->
              generation = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)

              value = %{
                kind: :direct_vm_installation,
                generation: generation,
                lifetime: :original_live_beam_vm,
                coverage: :this_controller_domain
              }

              :persistent_term.put(@domain_key, value)
              value

            value ->
              value
          end

        records = Map.new(records, fn {key, row} -> {key, Map.put_new(row, :data, %{})} end)

        state = %{
          records: records,
          monitors: %{},
          data_monitors: %{},
          capacity: capacity,
          domain: domain
        }

        {:ok, Enum.reduce(records, state, &restore_monitor/2)}

      {:error, error} ->
        {:stop, %{error | detail: %{field: :direct_capacity}}}
    end
  end

  defp restore_monitor({grant, row}, s) do
    s =
      Enum.reduce(row.data, s, fn {data_grant, data}, acc ->
        cond do
          is_pid(data.actor) ->
            monitor_data(acc, grant, data_grant, data.actor)

          data.phase == :reserved ->
            data_phase(acc, grant, data_grant, :disposed)

          data.phase in [:starting, :unresolved_start] ->
            data_phase(acc, grant, data_grant, :unresolved_start)

          true ->
            data_phase(acc, grant, data_grant, :unresolved)
        end
      end)

    if Map.has_key?(s.records, grant) and Process.alive?(row.actor),
      do: monitor(s, grant, row.actor),
      else: ended(s, grant)
  end

  @impl true
  def handle_call(:admission, _, s) do
    rows = Map.values(s.records)
    unresolved = for %{unresolved_at: at} <- rows, not is_nil(at), do: at

    {:reply,
     %{
       domain: s.domain,
       cross_generation_accounting: :unavailable,
       whole_host_zero_debt: :not_claimed,
       capacity: s.capacity,
       remaining: Core.remaining(s.records, s.capacity),
       outstanding: map_size(s.records),
       phases: Enum.frequencies_by(rows, & &1.phase),
       bytes: Enum.sum_by(rows, & &1.bytes),
       control_transports: Enum.count(rows, &(&1.phase in [:engaged, :uncertain])),
       data_lanes: Enum.sum_by(rows, &map_size(&1.data)),
       data_phases:
         rows |> Enum.flat_map(&Map.values(&1.data)) |> Enum.frequencies_by(& &1.phase),
       bridge_processes: rows |> Enum.flat_map(&Map.values(&1.data)) |> Enum.count(& &1.bridge?),
       oldest_unresolved_ms: if(unresolved != [], do: max(0, now() - Enum.min(unresolved))),
       safe_action:
         if(
           unresolved != [] or
             Enum.any?(rows, fn row ->
               Enum.any?(row.data, fn {_, data} ->
                 data.phase in [:starting, :unresolved_start, :unresolved]
               end)
             end),
           do: :inspect_original_custody,
           else: :none
         ),
       fenced?: false
     }, s}
  end

  def handle_call({:reserve, actor, grant, identity, bytes}, {actor, _}, s)
      when is_pid(actor) and is_reference(grant) do
    case s.records[grant] do
      %{actor: ^actor, identity: ^identity, bytes: ^bytes, phase: :reserved} ->
        {:reply, :ok, s}

      nil ->
        if valid_identity?(identity) and Core.direct?(s.records, s.capacity, actor, bytes) do
          row = %{
            actor: actor,
            identity: identity,
            bytes: bytes,
            phase: :reserved,
            operation: nil,
            data: %{},
            unresolved_at: nil
          }

          next = put(s, grant, row) |> monitor(grant, actor)

          {:reply, :ok, next}
        else
          {:reply, {:error, Error.new(:quota_exceeded, :spawn, :safe)}, s}
        end

      _ ->
        invalid(s)
    end
  end

  def handle_call({:engage, actor, grant, <<_::128>> = operation}, {actor, _}, s) do
    case s.records[grant] do
      %{actor: ^actor, phase: :reserved} = row ->
        {:reply, :ok, put(s, grant, %{row | phase: :engaged, operation: operation})}

      %{actor: ^actor, phase: :engaged, operation: ^operation} ->
        {:reply, :ok, s}

      _ ->
        invalid(s)
    end
  end

  def handle_call({:release, actor, grant, phase, operation}, {actor, _}, s)
      when phase in [:reserved, :engaged] do
    case s.records[grant] do
      %{actor: ^actor, phase: ^phase, operation: ^operation} = row ->
        next =
          if map_size(row.data) == 0,
            do: retire(s, grant),
            else: put(s, grant, %{row | phase: :inactive, bytes: 0})

        {:reply, :ok, next}

      nil ->
        {:reply, :ok, s}

      _ ->
        invalid(s)
    end
  end

  def handle_call({:shrink, actor, grant, proof}, {actor, _}, s) do
    case s.records[grant] do
      %{actor: ^actor, phase: phase} = row when phase in [:engaged, :inactive] ->
        if terminal?(row, proof) do
          {:reply, :ok, put(s, grant, %{row | phase: :inactive, bytes: proof.retained_bytes})}
        else
          invalid(s)
        end

      _ ->
        invalid(s)
    end
  end

  def handle_call({:release_terminal, actor, grant}, {actor, _}, s) do
    case s.records[grant] do
      %{actor: ^actor, phase: :inactive, data: data} when map_size(data) == 0 ->
        {:reply, :ok, retire(s, grant)}

      %{actor: ^actor, phase: :inactive} = row ->
        # Forget ends the authority to submit terminal proofs. Persist that
        # fact before replying, keeping the charge until the lane is disposed.
        {:reply, :ok, put(s, grant, %{row | operation: nil})}

      _ ->
        {:reply, :ok, s}
    end
  end

  def handle_call({:data_reserve, actor, grant, data_grant, token}, {actor, _}, s)
      when is_reference(data_grant) do
    case s.records[grant] do
      %{actor: ^actor, data: data} = row when map_size(data) < 2 ->
        if Map.has_key?(data, data_grant),
          do: invalid(s),
          else:
            {:reply, :ok,
             put(s, grant, %{
               row
               | data:
                   Map.put(data, data_grant, %{
                     actor: nil,
                     token: token,
                     phase: :reserved,
                     down?: false,
                     bridge?:
                       row.identity.mode == :local_direct and match?({:win32, _}, :os.type())
                   })
             })}

      _ ->
        {:reply, {:error, Error.new(:quota_exceeded, :data, :safe, %{effect: :not_applied})}, s}
    end
  end

  # Persist the possibility of a spawned dormant owner before GenServer.start_link
  # is entered. A parent/ledger restart cannot release an unobserved child.
  def handle_call({:data_starting, actor, grant, data_grant, token}, {actor, _}, s) do
    with %{actor: ^actor, data: data} = row <- s.records[grant],
         %{actor: nil, token: ^token, phase: :reserved} = entry <- data[data_grant] do
      entry = entry |> Map.put(:phase, :starting) |> Map.put(:starter, actor)
      {:reply, :ok, put(s, grant, %{row | data: Map.put(data, data_grant, entry)})}
    else
      _ -> invalid(s)
    end
  end

  # The child claims the original reservation before init acknowledgement.
  # The original starter may already be dead; claiming only records this
  # dormant actor and never grants permission to create a physical endpoint.
  def handle_call(
        {:data_claim, starter, grant, data_grant, data_actor, token},
        {data_actor, _},
        s
      )
      when is_pid(data_actor) do
    with %{data: data} = row <- s.records[grant],
         %{actor: nil, token: ^token, starter: ^starter, phase: phase} = entry <- data[data_grant],
         true <- phase in [:starting, :unresolved_start] do
      entry = %{entry | actor: data_actor, phase: :reserved}
      next = put(s, grant, %{row | data: Map.put(data, data_grant, entry)})
      {:reply, :ok, monitor_data(next, grant, data_grant, data_actor)}
    else
      _ -> invalid(s)
    end
  end

  def handle_call({:data_register, actor, grant, data_grant, data_actor}, {actor, _}, s)
      when is_pid(data_actor) do
    case s.records[grant] do
      %{
        actor: ^actor,
        data: %{^data_grant => %{actor: ^data_actor, starter: ^actor, phase: :reserved}}
      } ->
        {:reply, :ok, s}

      _ ->
        invalid(s)
    end
  end

  def handle_call({:data_activate, grant, data_grant, data_actor, token}, {data_actor, _}, s) do
    with %{actor: owner, data: data} = row <- s.records[grant],
         true <- Process.alive?(owner),
         %{actor: ^data_actor, token: ^token, phase: :reserved} = entry <- data[data_grant] do
      {:reply, :ok,
       put(s, grant, %{row | data: Map.put(data, data_grant, %{entry | phase: :opening})})}
    else
      _ -> invalid(s)
    end
  end

  def handle_call({:data_release_unopened, actor, grant, data_grant}, {actor, _}, s) do
    case s.records[grant] do
      %{actor: ^actor, data: %{^data_grant => %{phase: :reserved}}} ->
        {:reply, :ok, data_phase(s, grant, data_grant, :disposed)}

      %{actor: ^actor, data: data} when not is_map_key(data, data_grant) ->
        {:reply, :ok, s}

      _ ->
        invalid(s)
    end
  end

  def handle_call({:data_observation, grant, data_grant, actor, token, phase}, {actor, _}, s)
      when phase in [:live, :retiring, :unresolved, :disposed] do
    case s.records[grant] do
      %{data: %{^data_grant => %{actor: ^actor, token: ^token}}} ->
        {:reply, :ok, data_phase(s, grant, data_grant, phase)}

      %{data: data} when phase == :disposed and not is_map_key(data, data_grant) ->
        {:reply, :ok, s}

      nil when phase == :disposed ->
        {:reply, :ok, s}

      _ ->
        invalid(s)
    end
  end

  def handle_call(_, _, s), do: invalid(s)

  @impl true
  def handle_info({:data_observation, grant, data_grant, actor, token, phase}, s)
      when phase in [:live, :retiring, :unresolved, :disposed] do
    case s.records[grant] do
      %{data: %{^data_grant => %{actor: ^actor, token: ^token}}} ->
        {:noreply, data_phase(s, grant, data_grant, phase)}

      _ ->
        {:noreply, s}
    end
  end

  def handle_info({{:DATA_DOWN, grant, data_grant}, ref, :process, actor, _}, s) do
    case s.data_monitors[{grant, data_grant}] do
      {^ref, ^actor} ->
        {:noreply,
         data_phase(
           %{s | data_monitors: Map.delete(s.data_monitors, {grant, data_grant})},
           grant,
           data_grant,
           :down
         )}

      _ ->
        {:noreply, s}
    end
  end

  def handle_info({{:DOWN, grant}, ref, :process, actor, _}, s) do
    case s.monitors do
      %{^grant => {^ref, ^actor}} ->
        {:noreply, ended(%{s | monitors: Map.delete(s.monitors, grant)}, grant)}

      _ ->
        {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp terminal?(%{identity: identity, operation: <<_::128>> = op, bytes: bytes}, %Status{
         id: id,
         incarnation: incarnation,
         phase: :finalized,
         freshness: :authoritative,
         startup_operation: operation,
         cleanup: {:confirmed, scope},
         retained_bytes: n,
         final: %Result{id: id, incarnation: incarnation, cleanup: frozen}
       }) do
    identity.id == id and identity.incarnation == incarnation and identity.scope == scope and
      final_scope?(frozen, scope) and operation == Base.encode16(op, case: :lower) and
      is_integer(n) and n >= 0 and n <= bytes
  end

  defp terminal?(_, _), do: false

  defp final_scope?({:confirmed, scope}, scope), do: true

  # The original immutable result can precede a later authoritative cleanup
  # observation. The live proof above must still confirm the original scope.
  defp final_scope?({:unconfirmed, reason, %{"scope" => observed}}, scope)
       when reason in [:observation_failed, :cleanup_timeout],
       do: observed == Atom.to_string(scope)

  defp final_scope?(_, _), do: false

  defp valid_identity?(%{
         host: host,
         mode: mode,
         namespace: <<_::128>>,
         id: <<_::128>>,
         incarnation: <<_::128>>,
         scope: scope
       }),
       do:
         is_binary(host) and byte_size(host) in 1..256 and mode in [:local_direct, :remote_direct] and
           scope in [:root, :group, :strong]

  defp valid_identity?(_), do: false

  defp invalid(s),
    do:
      {:reply,
       {:error, Error.new(:invalid_spec, :spawn, :never, %{reason: :invalid_reservation})}, s}

  # Each transition changes exactly one grant. Persist that row before replying,
  # rather than allocating a new VM-global literal for the entire ledger.
  defp put(s, grant, row) do
    if s.records[grant] == row do
      s
    else
      :persistent_term.put({@row_key, grant}, row)
      records = Map.put(s.records, grant, row)
      persisted(records)
      %{s | records: records}
    end
  end

  if Application.compile_env(:sub, :ledger_cut_test_hook, false) do
    defp persisted(records) do
      case :persistent_term.get({__MODULE__, :cut}, nil) do
        nil -> :ok
        observer -> observer.(records)
      end
    end
  else
    defp persisted(_), do: :ok
  end

  defp monitor(s, grant, actor) do
    ref = :erlang.monitor(:process, actor, [{:tag, {:DOWN, grant}}])
    %{s | monitors: Map.put(s.monitors, grant, {ref, actor})}
  end

  defp ended(s, grant) do
    unopened =
      case s.records[grant] do
        %{data: data} -> for {id, %{phase: :reserved}} <- data, do: id
        _ -> []
      end

    s = Enum.reduce(unopened, s, &data_phase(&2, grant, &1, :disposed))

    case s.records[grant] do
      %{phase: phase, data: data} when phase in [:reserved, :inactive] and map_size(data) == 0 ->
        retire(s, grant)

      %{phase: :engaged} = row ->
        put(s, grant, %{row | phase: :uncertain, unresolved_at: row.unresolved_at || now()})

      _ ->
        s
    end
  end

  defp monitor_data(s, grant, data_grant, actor) do
    ref = :erlang.monitor(:process, actor, [{:tag, {:DATA_DOWN, grant, data_grant}}])
    %{s | data_monitors: Map.put(s.data_monitors, {grant, data_grant}, {ref, actor})}
  end

  defp data_phase(s, grant, data_grant, phase) do
    case s.records[grant] do
      %{data: %{^data_grant => entry} = data} = row ->
        dispose =
          (phase == :disposed and (is_nil(entry.actor) or Map.get(entry, :down?, false))) or
            (phase == :down and entry.phase in [:reserved, :disposed])

        if dispose do
          {monitor, keep} = Map.pop(s.data_monitors, {grant, data_grant})
          if monitor, do: Process.demonitor(elem(monitor, 0), [:flush])

          next =
            put(%{s | data_monitors: keep}, grant, %{row | data: Map.delete(data, data_grant)})

          if row.phase in [:reserved, :inactive] and not Process.alive?(row.actor) and
               map_size(next.records[grant].data) == 0, do: retire(next, grant), else: next
        else
          entry =
            cond do
              phase == :down -> entry |> Map.put(:phase, :unresolved) |> Map.put(:down?, true)
              entry.phase == :disposed -> entry
              true -> %{entry | phase: phase}
            end

          put(s, grant, %{row | data: Map.put(data, data_grant, entry)})
        end

      _ ->
        s
    end
  end

  defp retire(s, grant) do
    {monitor, keep} = Map.pop(s.monitors, grant)
    if monitor, do: Process.demonitor(elem(monitor, 0), [:flush])
    true = :persistent_term.erase({@row_key, grant})
    records = Map.delete(s.records, grant)
    persisted(records)
    %{s | records: records, monitors: keep}
  end

  defp now, do: System.monotonic_time(:millisecond)
  @impl true
  def format_status(status),
    do: status |> Map.put(:state, :redacted) |> Map.put(:message, :redacted)
end
