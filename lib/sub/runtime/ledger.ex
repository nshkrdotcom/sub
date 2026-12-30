defmodule Sub.Runtime.Ledger do
  @moduledoc false
  use GenServer
  alias Sub.Core
  alias SubCore.Contract.{Error, Result, Status}
  @row_key {__MODULE__, :record}

  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def reserve(actor, grant, identity, bytes), do: call({:reserve, actor, grant, identity, bytes})
  def engage(actor, grant, operation), do: call({:engage, actor, grant, operation})
  def release_unstarted(actor, grant), do: call({:release, actor, grant, :reserved, nil})

  def release_rejected(actor, grant, operation),
    do: call({:release, actor, grant, :engaged, operation})

  def shrink(actor, grant, proof), do: call({:shrink, actor, grant, proof})
  def release_terminal(actor, grant), do: call({:release_terminal, actor, grant})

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

        state = %{records: records, monitors: %{}, capacity: capacity}
        {:ok, Enum.reduce(records, state, &restore_monitor/2)}

      {:error, error} ->
        {:stop, %{error | detail: %{field: :direct_capacity}}}
    end
  end

  defp restore_monitor({grant, row}, s) do
    if Process.alive?(row.actor), do: monitor(s, grant, row.actor), else: ended(s, grant)
  end

  @impl true
  def handle_call(:admission, _, s) do
    rows = Map.values(s.records)
    unresolved = for %{unresolved_at: at} <- rows, not is_nil(at), do: at

    {:reply,
     %{
       capacity: s.capacity,
       remaining: Core.remaining(s.records, s.capacity),
       outstanding: map_size(s.records),
       phases: Enum.frequencies_by(rows, & &1.phase),
       bytes: Enum.sum_by(rows, & &1.bytes),
       oldest_unresolved_ms: if(unresolved != [], do: max(0, now() - Enum.min(unresolved))),
       safe_action: if(unresolved == [], do: :none, else: :inspect_original_custody),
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
      %{actor: ^actor, phase: ^phase, operation: ^operation} -> {:reply, :ok, retire(s, grant)}
      nil -> {:reply, :ok, s}
      _ -> invalid(s)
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
      %{actor: ^actor, phase: :inactive} -> {:reply, :ok, retire(s, grant)}
      _ -> {:reply, :ok, s}
    end
  end

  def handle_call(_, _, s), do: invalid(s)

  @impl true
  def handle_info({{:DOWN, grant}, ref, :process, actor, _}, s) do
    case s.monitors do
      %{^grant => {^ref, ^actor}} ->
        {:noreply, ended(%{s | monitors: Map.delete(s.monitors, grant)}, grant)}

      _ ->
        {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp terminal?(%{identity: identity, operation: op, bytes: bytes}, %Status{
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
         namespace: <<_::128>>,
         id: <<_::128>>,
         incarnation: <<_::128>>,
         scope: scope
       }),
       do: scope in [:root, :group, :strong]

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
    case s.records[grant] do
      %{phase: phase} when phase in [:reserved, :inactive] ->
        retire(s, grant)

      %{phase: :engaged} = row ->
        put(s, grant, %{row | phase: :uncertain, unresolved_at: row.unresolved_at || now()})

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
end
