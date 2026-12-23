defmodule SubInd.Runtime.Ledger do
  @moduledoc false
  use GenServer
  alias SubCore.Contract.Error
  alias SubInd.Core
  alias SubInd.Runtime.Effects
  @independent_count {__MODULE__, :independent_count}
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)

  def reserve_independent(pid, config),
    do: GenServer.call(__MODULE__, {:reserve_independent, pid, config})

  @impl true
  def init(_) do
    local_count = reservation_count(@independent_count)

    {:ok,
     %{
       independent: %{},
       independent_count: local_count,
       independent_poisoned?: :atomics.get(local_count, 1) != 0
     }}
  end

  defp reservation_count(key) do
    case :persistent_term.get(key, nil) do
      nil ->
        count = :atomics.new(1, signed: false)
        :persistent_term.put(key, count)
        count

      count ->
        count
    end
  end

  @impl true
  def handle_call(:admission, _, s) do
    {:reply,
     %{
       fenced?: s.independent_poisoned?,
       capacity: Core.capacity(),
       remaining:
         if(s.independent_poisoned?, do: 0, else: Core.capacity() - map_size(s.independent)),
       safe_action: if(s.independent_poisoned?, do: :reconcile_original_domains, else: :none),
       outstanding: :atomics.get(s.independent_count, 1)
     }, s}
  end

  def handle_call({:reserve_independent, _, _}, _from, %{independent_poisoned?: true} = s) do
    {:reply,
     {:error,
      Error.new(:namespace_unverifiable, :attach, :never, %{reason: :lost_local_client_ledger})},
     s}
  end

  def handle_call({:reserve_independent, pid, config}, _from, s) do
    if Core.independent?(s.independent, pid) do
      # Charge before creating either attachment resources or a worker. The
      # worker links to the actor, not the namespace. Monitor both before the
      # actor can submit I/O. A lost local ledger fails closed in this VM;
      # it does not poison direct admission or affect native custody.
      :atomics.add(s.independent_count, 1, 1)
      actor_ref = Process.monitor(pid)
      worker = Effects.start_independent(pid, config)
      refs = %{actor: actor_ref, worker: Process.monitor(worker)}
      {:reply, {:ok, worker}, put_in(s.independent[pid], refs)}
    else
      {:reply, {:error, Error.new(:quota_exceeded, :attach, :safe)}, s}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, :process, _pid, _}, s) do
    # Local credit returns only after both actor and its port-owning worker
    # have exited. It cannot alter the separate direct or native ledgers.
    case Core.down(s.independent, ref) do
      {:release, slots} ->
        :atomics.sub(s.independent_count, 1, 1)
        {:noreply, %{s | independent: slots}}

      {:keep, slots} ->
        {:noreply, %{s | independent: slots}}

      :unrelated ->
        {:noreply, s}
    end
  end
end
