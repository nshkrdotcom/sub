defmodule SubInd.TestLedger do
  import ExUnit.Assertions
  alias SubInd.Runtime.Ledger
  alias SubInd.Runtime.Connection
  alias SubCore.Contract.Error

  def cuts do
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

    for phase <- [:reserved, :dormant, :active] do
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
    end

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

  def measure do
    observer = self()

    {activation_us, actors} =
      :timer.tc(fn ->
        for _ <- 1..64 do
          actor = spawn(fn -> actor(observer) end)
          assert_receive {:actor, ^actor, _}, 5000
          send(actor, :initialize)
          assert_receive {:initialized, ^actor, :ok, owner}, 5000
          {actor, owner}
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
    SubInd.TestSignals.await(
      Process.whereis(Ledger),
      fn ->
        if SubInd.reconcile().outstanding == 0, do: {:ok, :empty}, else: false
      end,
      System.monotonic_time(:millisecond) + 5000
    )
  end

  defp restart(pid) do
    SubInd.TestSignals.restart_child!(pid)
    Process.sleep(1700)
  end
end
