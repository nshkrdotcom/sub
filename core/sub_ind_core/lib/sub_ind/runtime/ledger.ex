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
  def data_reserve(owner, grant, data_grant, token, bridge?), do: call({:data_reserve, owner, grant, data_grant, token, bridge?})
  def data_register(owner, grant, data_grant, data_actor), do: call({:data_register, owner, grant, data_grant, data_actor})
  def data_release_unopened(owner, grant, data_grant), do: call({:data_release_unopened, owner, grant, data_grant})

  defp call(message) do
    GenServer.call(__MODULE__, message)
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :attach, :reconcile)}
  end

  @impl true
  def init(_) do
    records = :persistent_term.get(@records, %{}) |> Map.new(fn {grant, row} -> {grant, Map.put_new(row, :data, %{})} end)
    state = %{records: records, monitors: %{}}

    state =
      Enum.reduce(records, state, fn {grant, row}, s ->
        s = Enum.reduce(row.data, s, fn {id, data}, acc ->
          cond do
            is_pid(data.actor) and Process.alive?(data.actor) -> monitor(acc, grant, {:data, id}, data.actor)
            data.phase == :reserved -> data_phase(acc, grant, id, :disposed)
            true -> data_phase(acc, grant, id, :unresolved)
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
       data_phases: s.records |> Enum.flat_map(fn {_, row} -> Map.values(row.data) end) |> Enum.frequencies_by(& &1.phase),
       bridge_processes: s.records |> Enum.flat_map(fn {_, row} -> Map.values(row.data) end) |> Enum.count(& &1.bridge?),
       safe_action: if(Enum.any?(s.records, fn {_, row} -> Enum.any?(row.data, fn {_, data} -> data.phase == :unresolved end) end),
         do: :inspect_original_transport, else: :none),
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
        row = %{actor: actor, owner: nil, phase: :reserved, data: %{}}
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

  def handle_call({:data_reserve, owner, grant, data_grant, token, bridge?}, {owner, _}, s)
      when is_reference(data_grant) and is_boolean(bridge?) do
    case s.records[grant] do
      %{owner: ^owner, phase: :active, data: data} = row when map_size(data) < 2 ->
        if Map.has_key?(data, data_grant), do: invalid(s), else:
          {:reply, :ok, put(s, grant, %{row | data: Map.put(data, data_grant,
            %{actor: nil, token: token, phase: :reserved, bridge?: bridge?})})}
      _ -> {:reply, {:error, Error.new(:quota_exceeded, :data, :safe, %{effect: :not_applied})}, s}
    end
  end

  def handle_call({:data_register, owner, grant, data_grant, data_actor}, {owner, _}, s) when is_pid(data_actor) do
    with %{owner: ^owner, data: data} = row <- s.records[grant],
         %{actor: nil, phase: :reserved} = entry <- data[data_grant] do
      next = put(s, grant, %{row | data: Map.put(data, data_grant, %{entry | actor: data_actor})})
      {:reply, :ok, monitor(next, grant, {:data, data_grant}, data_actor)}
    else
      _ -> invalid(s)
    end
  end

  def handle_call({:data_activate, grant, data_grant, data_actor, token}, {data_actor, _}, s) do
    with %{actor: actor, owner: owner, data: data} = row <- s.records[grant],
         true <- is_pid(actor) and is_pid(owner) and Process.alive?(actor) and Process.alive?(owner),
         %{actor: ^data_actor, token: ^token, phase: :reserved} = entry <- data[data_grant] do
      {:reply, :ok, put(s, grant, %{row | data: Map.put(data, data_grant, %{entry | phase: :opening})})}
    else
      _ -> invalid(s)
    end
  end

  def handle_call({:data_release_unopened, owner, grant, data_grant}, {owner, _}, s) do
    case s.records[grant] do
      %{owner: ^owner, data: %{^data_grant => %{phase: :reserved}}} ->
        {:reply, :ok, data_phase(s, grant, data_grant, :disposed)}
      %{owner: ^owner, data: data} when not is_map_key(data, data_grant) -> {:reply, :ok, s}
      _ -> invalid(s)
    end
  end

  def handle_call({:data_observation, grant, data_grant, actor, token, phase}, {actor, _}, s)
      when phase in [:live, :retiring, :unresolved, :disposed] do
    case s.records[grant] do
      %{data: %{^data_grant => %{actor: ^actor, token: ^token}}} ->
        {:reply, :ok, data_phase(s, grant, data_grant, phase)}
      %{data: data} when phase == :disposed and not is_map_key(data, data_grant) -> {:reply, :ok, s}
      nil when phase == :disposed -> {:reply, :ok, s}
      _ -> invalid(s)
    end
  end

  def handle_call(_, _, s), do: invalid(s)

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    case Map.pop(s.monitors, ref) do
      {{grant, {:data, id}, ^pid}, monitors} ->
        phase = if get_in(s.records, [grant, :data, id, :phase]) == :reserved, do: :disposed, else: :unresolved
        {:noreply, data_phase(%{s | monitors: monitors}, grant, id, phase)}
      {{grant, kind, ^pid}, monitors} -> {:noreply, ended(%{s | monitors: monitors}, grant, kind)}
      _ -> {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp ended(s, grant, kind) do
    case s.records[grant] do
      nil ->
        s

      row ->
        unopened = for {id, %{phase: :reserved}} <- row.data, do: id
        s = if kind == :owner, do: Enum.reduce(unopened, s, &data_phase(&2, grant, &1, :disposed)), else: s
        row = Map.put(s.records[grant], kind, nil)

        if is_nil(row.actor) and is_nil(row.owner) and map_size(row.data) == 0,
          do: persist(%{s | records: Map.delete(s.records, grant)}),
          else: put(s, grant, row)
    end
  end

  defp data_phase(s, grant, id, phase) do
    case s.records[grant] do
      %{data: %{^id => entry} = data} = row ->
        if phase == :disposed do
          {drop, keep} = Enum.split_with(s.monitors, fn {_, identity} -> match?({^grant, {:data, ^id}, _}, identity) end)
          for {ref, _} <- drop, do: Process.demonitor(ref, [:flush])
          row = %{row | data: Map.delete(data, id)}
          next = %{s | monitors: Map.new(keep)}
          if is_nil(row.actor) and is_nil(row.owner) and map_size(row.data) == 0,
            do: persist(%{next | records: Map.delete(next.records, grant)}), else: put(next, grant, row)
        else
          put(s, grant, %{row | data: Map.put(data, id, %{entry | phase: phase})})
        end
      _ -> s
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
