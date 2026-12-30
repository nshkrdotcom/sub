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

  defp call(message) do
    GenServer.call(__MODULE__, message)
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :attach, :reconcile)}
  end

  @impl true
  def init(_) do
    records = :persistent_term.get(@records, %{})
    state = %{records: records, monitors: %{}}

    state =
      Enum.reduce(records, state, fn {grant, row}, s ->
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
       safe_action: :none,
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
        row = %{actor: actor, owner: nil, phase: :reserved}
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

  def handle_call(_, _, s), do: invalid(s)

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    case Map.pop(s.monitors, ref) do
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
        row = Map.put(row, kind, nil)

        if is_nil(row.actor) and is_nil(row.owner),
          do: persist(%{s | records: Map.delete(s.records, grant)}),
          else: put(s, grant, row)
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
