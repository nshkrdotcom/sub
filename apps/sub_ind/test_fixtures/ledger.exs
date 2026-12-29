defmodule SubInd.TestLedger do
  import ExUnit.Assertions
  alias SubCore.Contract.Error
  alias SubInd.Runtime.{Connection, Ledger}

  def dormant do
    observer = self()

    actor =
      spawn(fn ->
        grant = make_ref()
        assert :ok = Ledger.reserve(self(), grant)
        {:ok, owner} = Connection.start_link(self(), grant, %{})
        send(observer, {:before_register, self(), owner})

        receive do
          :finish -> :ok
        end
      end)

    assert_receive {:before_register, ^actor, dormant}, 5000
    refute :sys.get_state(dormant).active?
    assert :sys.get_state(dormant).conn == nil
    down = Process.monitor(actor)
    worker = Process.monitor(dormant)
    Process.exit(actor, :kill)
    assert_receive {:DOWN, ^down, :process, ^actor, _}, 5000
    assert_receive {:DOWN, ^worker, :process, ^dormant, _}, 5000
    empty!()

    :ok
  end

  def cut_history(phase) do
    observer = self()
    actor = spawn(fn -> actor(observer) end)
    assert_receive {:actor, ^actor, grant}, 5000

    :persistent_term.put({Ledger, :cut}, fn rows ->
      if match?(%{phase: ^phase}, rows[grant]) do
        send(observer, {:persisted, self()})

        receive do
          :continue -> :ok
        end
      end
    end)

    send(actor, :initialize)
    assert_receive {:persisted, ledger}, 5000
    :persistent_term.erase({Ledger, :cut})
    restart(ledger)
    assert_receive {:initialized, ^actor, {:error, %Error{code: :guardian_lost}}, owner}, 5000
    assert %{phase: ^phase} = :sys.get_state(Ledger).records[grant]

    if owner do
      assert :sys.get_state(owner).conn == nil
      refute :sys.get_state(owner).active?
      assert GenServer.call(owner, {:activate, grant}) == {:error, :invalid_activation}
    end

    down = Process.monitor(actor)
    worker = if owner, do: Process.monitor(owner)
    Process.exit(actor, :kill)
    assert_receive {:DOWN, ^down, :process, ^actor, _}, 5000
    if owner, do: assert_receive({:DOWN, ^worker, :process, ^owner, _}, 5000)
    empty!()
    :ok
  end

  def live do
    actors =
      for _ <- 1..2 do
        observer = self()
        actor = spawn(fn -> actor(observer) end)
        assert_receive {:actor, ^actor, _}, 5000
        send(actor, :initialize)
        assert_receive {:initialized, ^actor, :ok, owner}, 5000
        {actor, owner}
      end

    rows = :sys.get_state(Ledger).records
    restart(Process.whereis(Ledger))
    assert :sys.get_state(Ledger).records == rows
    assert %{remaining: 62, outstanding: 2, fenced?: false} = SubInd.reconcile()

    for {actor, owner} <- actors do
      assert Process.alive?(actor) and Process.alive?(owner)
      assert :sys.get_state(owner).active?
      Process.exit(actor, :kill)
    end

    empty!()
    :ok
  end

  def retirement_order(first) when first in [:actor, :owner] do
    observer = self()

    actor =
      spawn(fn ->
        Process.flag(:trap_exit, true)
        actor(observer)
      end)

    assert_receive {:actor, ^actor, grant}, 5000
    send(actor, :initialize)
    assert_receive {:initialized, ^actor, :ok, owner}, 5000
    actor_monitor = Process.monitor(actor)
    owner_monitor = Process.monitor(owner)
    survivor = if first == :actor, do: owner, else: actor

    :persistent_term.put({Ledger, :cut}, fn rows ->
      case rows[grant] do
        nil -> send(observer, {:released, grant})
        %{actor: nil, owner: ^owner} when first == :actor -> send(observer, {:one_owner, grant})
        %{actor: ^actor, owner: nil} when first == :owner -> send(observer, {:one_owner, grant})
        _ -> :ok
      end
    end)

    try do
      if first == :actor, do: :sys.suspend(owner)
      Process.exit(if(first == :actor, do: actor, else: owner), :kill)
      assert_receive {:one_owner, ^grant}, 5000
      assert Process.alive?(survivor)
      assert %{outstanding: 1, remaining: 63} = SubInd.reconcile()

      if first == :actor, do: :sys.resume(owner), else: Process.exit(actor, :kill)
      assert_receive {:released, ^grant}, 5000
      assert_receive {:DOWN, ^actor_monitor, :process, ^actor, _}, 5000
      assert_receive {:DOWN, ^owner_monitor, :process, ^owner, _}, 5000
      assert %{outstanding: 0, remaining: 64} = SubInd.reconcile()
      :ok
    after
      :persistent_term.erase({Ledger, :cut})
      Process.exit(actor, :kill)
      Process.exit(owner, :kill)
    end
  end

  def measure do
    observer = self()

    {activation_us, actors} =
      :timer.tc(fn ->
        for _ <- 1..64 do
          activate_actor(observer)
        end
      end)

    state = :sys.get_state(Ledger)
    assert map_size(state.records) == 64 and map_size(state.monitors) == 128
    bytes = :erts_debug.flat_size(state.records) * :erlang.system_info(:wordsize)
    assert bytes < 64 * 2048

    {retire_us, :ok} =
      :timer.tc(fn ->
        Enum.each(actors, fn {actor, _} -> Process.exit(actor, :kill) end)
        empty!()
        :ok
      end)

    report = %{
      rows: 64,
      snapshot_flat_bytes: bytes,
      activation_us: activation_us,
      retire_us: retire_us
    }

    IO.puts("SUB_IND_LEDGER_MEASURE " <> inspect(report))
    report
  end

  defp activate_actor(observer) do
    actor = spawn(fn -> actor(observer) end)
    assert_receive {:actor, ^actor, _}, 5000
    send(actor, :initialize)
    assert_receive {:initialized, ^actor, :ok, owner}, 5000
    {actor, owner}
  end

  defp actor(observer) do
    grant = make_ref()
    send(observer, {:actor, self(), grant})

    receive do
      :initialize -> :ok
    end

    result = Ledger.reserve(self(), grant)

    {result, owner} =
      if result == :ok do
        {:ok, owner} = Connection.start_link(self(), grant, %{})
        assert Connection.activate(owner, grant) == {:error, :invalid_activation}
        refute :sys.get_state(owner).active?

        result =
          with :ok <- Ledger.register(self(), grant, owner),
               :ok <- Ledger.activate(self(), grant, owner),
               do: Connection.activate(owner, grant)

        {result, owner}
      else
        {result, nil}
      end

    send(observer, {:initialized, self(), result, owner})

    receive do
      :stop -> :ok
    end
  end

  defp empty! do
    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        if SubInd.reconcile().outstanding == 0, do: {:ok, :empty}, else: false
      end,
      System.monotonic_time(:millisecond) + 5000
    )
  end

  defp restart(pid) do
    SubTest.Signals.restart_child!(SubInd.Runtime, pid)
  end
end
