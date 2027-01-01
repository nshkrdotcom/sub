defmodule SubInd.Runtime.Ledger do
  @moduledoc false
  use GenServer
  alias SubCore.Contract.Error
  alias SubInd.Core
  @records {__MODULE__, :records}
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def reserve(actor, grant), do: call({:reserve, actor, grant})
  def register(actor, grant, owner), do: call({:register, actor, grant, owner})
  def activate(actor, grant, owner), do: call({:activate, actor, grant, owner})
  def activated?(actor, grant, owner), do: call({:activated?, actor, grant, owner})

  def control_reserve(owner, grant, bridge, identity),
    do: call({:control_reserve, owner, grant, bridge, identity})

  def control_release_unopened(owner, grant, bridge),
    do: call({:control_release_unopened, owner, grant, bridge})

  def data_reserve(owner, grant, data_grant, token, bridge?),
    do: call({:data_reserve, owner, grant, data_grant, token, bridge?})

  def data_register(owner, grant, data_grant, data_actor),
    do: call({:data_register, owner, grant, data_grant, data_actor})

  def data_release_unopened(owner, grant, data_grant),
    do: call({:data_release_unopened, owner, grant, data_grant})

  defp call(message) do
    GenServer.call(__MODULE__, message)
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :attach, :reconcile)}
  end

  @impl true
  def init(_) do
    records =
      :persistent_term.get(@records, %{})
      |> Map.new(fn {grant, row} ->
        {grant, row |> Map.put_new(:data, %{}) |> Map.put_new(:control, %{})}
      end)

    state = %{records: records, monitors: %{}}

    state =
      Enum.reduce(records, state, fn {grant, row}, s ->
        s =
          Enum.reduce(row.control, s, fn {id, control}, acc ->
            cond do
              is_pid(control.actor) and Process.alive?(control.actor) ->
                monitor(acc, grant, {:control, id}, control.actor)

              control.phase == :reserved ->
                control_phase(acc, grant, id, :unopened)

              control.phase == :native_retired and is_pid(control.actor) ->
                monitor(acc, grant, {:control, id}, control.actor)

              true ->
                control_phase(acc, grant, id, :unresolved)
            end
          end)

        s =
          Enum.reduce(row.data, s, fn {id, data}, acc ->
            cond do
              is_pid(data.actor) ->
                monitor(acc, grant, {:data, id}, data.actor)

              data.phase == :reserved ->
                data_phase(acc, grant, id, :disposed)

              data.phase in [:starting, :unresolved_start] ->
                data_phase(acc, grant, id, :unresolved_start)

              true ->
                data_phase(acc, grant, id, :unresolved)
            end
          end)

        s =
          if row.actor && Process.alive?(row.actor),
            do: monitor(s, grant, :actor, row.actor),
            else: ended(s, grant, :actor)

        if row.owner && Process.alive?(row.owner),
          do: monitor(s, grant, :owner, row.owner),
          else: ended(s, grant, :owner)
      end)

    {:ok, persist(state)}
  end

  @impl true
  def handle_call(:admission, _, s) do
    {:reply,
     %{
       capacity: Core.capacity(),
       remaining: max(0, Core.capacity() - map_size(s.records)),
       outstanding: map_size(s.records),
       fenced?: false,
       phases: Enum.frequencies_by(Map.values(s.records), & &1.phase),
       data_lanes: Enum.sum_by(s.records, fn {_, row} -> map_size(row.data) end),
       data_phases:
         s.records
         |> Enum.flat_map(fn {_, row} -> Map.values(row.data) end)
         |> Enum.frequencies_by(& &1.phase),
       bridge_processes:
         Enum.sum_by(s.records, fn {_, row} -> map_size(row.control) end) +
           (s.records
            |> Enum.flat_map(fn {_, row} -> Map.values(row.data) end)
            |> Enum.count(& &1.bridge?)),
       control_bridge_phases:
         s.records
         |> Enum.flat_map(fn {_, row} -> Map.values(row.control) end)
         |> Enum.frequencies_by(& &1.phase),
       safe_action:
         if(
           Enum.any?(s.records, fn {_, row} ->
             Enum.any?(row.data, fn {_, data} ->
               data.phase in [:starting, :unresolved_start, :unresolved]
             end) or
               Enum.any?(row.control, fn {_, bridge} -> bridge.phase == :unresolved end)
           end),
           do: :inspect_original_transport,
           else: :none
         ),
       oldest_unresolved_ms: nil
     }, s}
  end

  def handle_call({:reserve, actor, grant}, {actor, _}, s)
      when is_pid(actor) and is_reference(grant) do
    cond do
      match?(%{actor: ^actor, phase: :reserved}, s.records[grant]) ->
        {:reply, :ok, s}

      map_size(s.records) < Core.capacity() and not Map.has_key?(s.records, grant) and
          not Enum.any?(s.records, fn {_, r} -> r.actor == actor end) ->
        row = %{actor: actor, owner: nil, phase: :reserved, data: %{}, control: %{}}
        {:reply, :ok, put(s, grant, row) |> monitor(grant, :actor, actor)}

      true ->
        {:reply, {:error, Error.new(:quota_exceeded, :attach, :safe)}, s}
    end
  end

  def handle_call({:register, actor, grant, owner}, {actor, _}, s) when is_pid(owner) do
    case s.records[grant] do
      %{actor: ^actor, owner: nil, phase: :reserved} = row ->
        if Process.alive?(actor) and Process.alive?(owner) do
          {:reply, :ok,
           put(s, grant, %{row | owner: owner, phase: :dormant})
           |> monitor(grant, :owner, owner)}
        else
          invalid(s)
        end

      %{actor: ^actor, owner: ^owner, phase: :dormant} ->
        {:reply, :ok, s}

      _ ->
        invalid(s)
    end
  end

  def handle_call({:activate, actor, grant, owner}, {actor, _}, s) do
    case s.records[grant] do
      %{actor: ^actor, owner: ^owner, phase: phase} = row when phase in [:dormant, :active] ->
        if Process.alive?(actor) and Process.alive?(owner),
          do: {:reply, :ok, put(s, grant, %{row | phase: :active})},
          else: invalid(s)

      _ ->
        invalid(s)
    end
  end

  def handle_call({:activated?, actor, grant, owner}, {owner, _}, s) do
    valid =
      match?(%{actor: ^actor, owner: ^owner, phase: :active}, s.records[grant]) and
        Process.alive?(actor)

    {:reply, valid, s}
  end

  def handle_call({:control_reserve, owner, grant, bridge, identity}, {owner, _}, s)
      when is_reference(bridge) and is_map(identity) do
    case s.records[grant] do
      %{owner: ^owner, phase: :active, control: control} = row when map_size(control) < 2 ->
        if Map.has_key?(control, bridge) do
          invalid(s)
        else
          entry = %{
            actor: nil,
            phase: :reserved,
            identity: identity,
            native: nil,
            receipt: nil,
            down?: false
          }

          {:reply, :ok, put(s, grant, %{row | control: Map.put(control, bridge, entry)})}
        end

      _ ->
        invalid(s)
    end
  end

  def handle_call({:control_release_unopened, owner, grant, bridge}, {owner, _}, s) do
    case s.records[grant] do
      %{owner: ^owner, control: %{^bridge => %{phase: :reserved, actor: nil}}} ->
        {:reply, :ok, control_phase(s, grant, bridge, :unopened)}

      _ ->
        {:reply, :ok, s}
    end
  end

  def handle_call({:control_bridge_register, grant, bridge, actor, identity}, {actor, _}, s) do
    case s.records[grant] do
      %{
        actor: original,
        owner: owner,
        phase: :active,
        control:
          %{^bridge => %{phase: :reserved, actor: nil, identity: ^identity} = entry} = control
      } = row ->
        if is_pid(original) and is_pid(owner) and Process.alive?(original) and
             Process.alive?(owner) do
          next =
            put(s, grant, %{
              row
              | control: Map.put(control, bridge, %{entry | actor: actor, phase: :opening})
            })

          {:reply, :ok, monitor(next, grant, {:control, bridge}, actor)}
        else
          invalid(s)
        end

      _ ->
        invalid(s)
    end
  end

  def handle_call({:data_reserve, owner, grant, data_grant, token, bridge?}, {owner, _}, s)
      when is_reference(data_grant) and is_boolean(bridge?) do
    case s.records[grant] do
      %{owner: ^owner, phase: :active, data: data} = row when map_size(data) < 2 ->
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
                     bridge?: bridge?,
                     down?: false
                   })
             })}

      _ ->
        {:reply, {:error, Error.new(:quota_exceeded, :data, :safe, %{effect: :not_applied})}, s}
    end
  end

  # Persist the possibility of a spawned dormant owner before GenServer.start_link
  # is entered. A parent/ledger restart cannot release an unobserved child.
  def handle_call({:data_starting, owner, grant, data_grant, token}, {owner, _}, s) do
    with %{owner: ^owner, data: data} = row <- s.records[grant],
         %{actor: nil, token: ^token, phase: :reserved} = entry <- data[data_grant] do
      entry = entry |> Map.put(:phase, :starting) |> Map.put(:starter, owner)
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
      {:reply, :ok, monitor(next, grant, {:data, data_grant}, data_actor)}
    else
      _ -> invalid(s)
    end
  end

  def handle_call({:data_register, owner, grant, data_grant, data_actor}, {owner, _}, s)
      when is_pid(data_actor) do
    case s.records[grant] do
      %{
        owner: ^owner,
        data: %{^data_grant => %{actor: ^data_actor, starter: ^owner, phase: :reserved}}
      } ->
        {:reply, :ok, s}

      _ ->
        invalid(s)
    end
  end

  def handle_call({:data_activate, grant, data_grant, data_actor, token}, {data_actor, _}, s) do
    with %{actor: actor, owner: owner, data: data} = row <- s.records[grant],
         true <-
           is_pid(actor) and is_pid(owner) and Process.alive?(actor) and Process.alive?(owner),
         %{actor: ^data_actor, token: ^token, phase: :reserved} = entry <- data[data_grant] do
      {:reply, :ok,
       put(s, grant, %{row | data: Map.put(data, data_grant, %{entry | phase: :opening})})}
    else
      _ -> invalid(s)
    end
  end

  def handle_call({:data_release_unopened, owner, grant, data_grant}, {owner, _}, s) do
    case s.records[grant] do
      %{owner: ^owner, data: %{^data_grant => %{phase: :reserved}}} ->
        {:reply, :ok, data_phase(s, grant, data_grant, :disposed)}

      %{owner: ^owner, data: data} when not is_map_key(data, data_grant) ->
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
  def handle_info(
        {:control_bridge_acquired, grant, bridge, actor, %{pid: pid, port: port} = native},
        s
      ) do
    next =
      control_update(s, grant, bridge, actor, fn entry ->
        case entry.native do
          nil ->
            phase = if entry.phase == :opening, do: :live, else: entry.phase
            %{entry | native: native, phase: phase}

          %{pid: ^pid, port: ^port} ->
            entry

          _ ->
            entry
        end
      end)

    {:noreply, next}
  end

  def handle_info({:control_bridge_identity, grant, bridge, actor, native}, s) do
    {:noreply,
     control_update(s, grant, bridge, actor, fn entry ->
       if (entry.native && entry.native.pid == native.pid) and
            Map.get(entry.native, :identity, native.identity) == native.identity,
          do: %{entry | native: Map.merge(entry.native, native)},
          else: entry
     end)}
  end

  def handle_info({:control_bridge_retiring, grant, bridge, actor}, s) do
    {:noreply,
     control_update(s, grant, bridge, actor, fn entry ->
       if entry.phase in [:native_retired, :unresolved],
         do: entry,
         else: %{entry | phase: :retiring}
     end)}
  end

  def handle_info({:control_bridge_retired, grant, bridge, actor, receipt}, s) do
    entry = get_in(s.records, [grant, :control, bridge])

    valid =
      case {entry, receipt} do
        {%{actor: ^actor, native: nil}, %{creation: :refused}} ->
          true

        {%{actor: ^actor, native: %{pid: pid, port: port} = native},
         %{pid: pid, port: port, identity: identity, eof: true, exit_status: code}}
        when is_integer(code) ->
          Map.get(native, :identity, identity) == identity

        {nil, _} ->
          true

        _ ->
          false
      end

    if valid do
      next =
        control_update(s, grant, bridge, actor, &%{&1 | phase: :native_retired, receipt: receipt})

      next =
        if entry && Map.get(entry, :down?, false),
          do: control_phase(next, grant, bridge, :down),
          else: next

      send(actor, {:control_bridge_receipt_ack, bridge})
      {:noreply, next}
    else
      {:noreply, s}
    end
  end

  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    case Map.pop(s.monitors, ref) do
      {{grant, {:control, id}, ^pid}, monitors} ->
        {:noreply, control_phase(%{s | monitors: monitors}, grant, id, :down)}

      {{grant, {:data, id}, ^pid}, monitors} ->
        {:noreply, data_phase(%{s | monitors: monitors}, grant, id, :down)}

      {{grant, kind, ^pid}, monitors} ->
        {:noreply, ended(%{s | monitors: monitors}, grant, kind)}

      _ ->
        {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp ended(s, grant, kind) do
    case s.records[grant] do
      nil ->
        s

      row ->
        unopened = for {id, %{phase: :reserved}} <- row.data, do: id

        s =
          if kind == :owner,
            do: Enum.reduce(unopened, s, &data_phase(&2, grant, &1, :disposed)),
            else: s

        unopened_control = for {id, %{phase: :reserved, actor: nil}} <- row.control, do: id

        s =
          if kind == :owner,
            do: Enum.reduce(unopened_control, s, &control_phase(&2, grant, &1, :unopened)),
            else: s

        case s.records[grant] do
          nil ->
            s

          row ->
            row = Map.put(row, kind, nil)

            if is_nil(row.actor) and is_nil(row.owner) and map_size(row.data) == 0 and
                 map_size(row.control) == 0,
               do: persist(%{s | records: Map.delete(s.records, grant)}),
               else: put(s, grant, row)
        end
    end
  end

  defp data_phase(s, grant, id, phase) do
    case s.records[grant] do
      %{data: %{^id => entry} = data} = row ->
        dispose =
          (phase == :disposed and (is_nil(entry.actor) or Map.get(entry, :down?, false))) or
            (phase == :down and entry.phase in [:reserved, :disposed])

        if dispose do
          {drop, keep} =
            Enum.split_with(s.monitors, fn {_, identity} ->
              match?({^grant, {:data, ^id}, _}, identity)
            end)

          for {ref, _} <- drop, do: Process.demonitor(ref, [:flush])
          row = %{row | data: Map.delete(data, id)}
          next = %{s | monitors: Map.new(keep)}

          if is_nil(row.actor) and is_nil(row.owner) and map_size(row.data) == 0 and
               map_size(row.control) == 0,
             do: persist(%{next | records: Map.delete(next.records, grant)}),
             else: put(next, grant, row)
        else
          entry =
            cond do
              phase == :down -> entry |> Map.put(:phase, :unresolved) |> Map.put(:down?, true)
              entry.phase == :disposed -> entry
              true -> %{entry | phase: phase}
            end

          put(s, grant, %{row | data: Map.put(data, id, entry)})
        end

      _ ->
        s
    end
  end

  defp control_update(s, grant, bridge, actor, fun) do
    case s.records[grant] do
      %{control: %{^bridge => %{actor: ^actor} = entry} = control} = row ->
        put(s, grant, %{row | control: Map.put(control, bridge, fun.(entry))})

      _ ->
        s
    end
  end

  defp control_phase(s, grant, bridge, phase) do
    case s.records[grant] do
      %{control: %{^bridge => entry} = control} = row ->
        dispose =
          (phase == :unopened and entry.actor == nil and entry.phase == :reserved) or
            (phase == :down and entry.phase == :native_retired)

        if dispose do
          next = %{row | control: Map.delete(control, bridge)}

          if is_nil(next.actor) and is_nil(next.owner) and map_size(next.data) == 0 and
               map_size(next.control) == 0,
             do: persist(%{s | records: Map.delete(s.records, grant)}),
             else: put(s, grant, next)
        else
          entry =
            entry
            |> Map.put(:phase, :unresolved)
            |> Map.put(:down?, phase == :down or Map.get(entry, :down?, false))

          put(s, grant, %{row | control: Map.put(control, bridge, entry)})
        end

      _ ->
        s
    end
  end

  defp monitor(s, grant, kind, pid),
    do: %{s | monitors: Map.put(s.monitors, Process.monitor(pid), {grant, kind, pid})}

  defp put(s, grant, row), do: persist(%{s | records: Map.put(s.records, grant, row)})

  if Application.compile_env(:sub_ind_core, :ledger_cut_test_hook, false) do
    defp persisted(records) do
      case :persistent_term.get({__MODULE__, :cut}, nil) do
        nil -> :ok
        observer -> observer.(records)
      end
    end
  else
    defp persisted(_), do: :ok
  end

  defp persist(s) do
    if :persistent_term.get(@records, %{}) != s.records do
      :persistent_term.put(@records, s.records)
      persisted(s.records)
    end

    s
  end

  defp invalid(s),
    do:
      {:reply,
       {:error, Error.new(:invalid_spec, :attach, :never, %{reason: :invalid_activation})}, s}
end
