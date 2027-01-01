defmodule SubInd.TestLedger do
  import ExUnit.Assertions
  alias SubCore.Contract.Error
  alias SubInd.Runtime.{Connection, Ledger}

  # Supplied-evidence ledger tests, not native platform assertions. The held
  # actor supplies the independently observed worker-liveness boundary.
  def transport_retirement(kind) when kind in [:data, :control] do
    grant = make_ref()
    transport = make_ref()
    token = :crypto.strong_rand_bytes(16)

    identity = %{
      namespace: <<1::128>>,
      id: <<2::128>>,
      incarnation: <<3::128>>,
      host: "local",
      mode: :local_independent,
      provider: :local
    }

    owner = spawn(fn -> receipt_actor() end)
    actor = spawn(fn -> receipt_actor() end)
    assert :ok = Ledger.reserve(self(), grant)
    assert :ok = Ledger.register(self(), grant, owner)
    assert :ok = Ledger.activate(self(), grant, owner)

    if kind == :data do
      assert :ok =
               receipt_call(owner, fn ->
                 Ledger.data_reserve(self(), grant, transport, token, false)
               end)

      assert :ok =
               receipt_call(owner, fn ->
                 GenServer.call(
                   Ledger,
                   {:data_starting, self(), grant, transport, token}
                 )
               end)

      assert :ok =
               receipt_call(actor, fn ->
                 GenServer.call(
                   Ledger,
                   {:data_claim, owner, grant, transport, self(), token}
                 )
               end)

      assert :ok =
               receipt_call(owner, fn -> Ledger.data_register(self(), grant, transport, actor) end)

      assert :ok =
               receipt_call(actor, fn ->
                 GenServer.call(
                   Ledger,
                   {:data_activate, grant, transport, self(), token}
                 )
               end)

      assert :ok =
               receipt_call(actor, fn ->
                 GenServer.call(
                   Ledger,
                   {:data_observation, grant, transport, self(), token, :disposed}
                 )
               end)

      assert %{actor: ^actor, phase: :disposed} =
               :sys.get_state(Ledger).records[grant].data[transport]
    else
      assert :ok =
               receipt_call(owner, fn ->
                 Ledger.control_reserve(self(), grant, transport, identity)
               end)

      assert :ok =
               receipt_call(actor, fn ->
                 GenServer.call(
                   Ledger,
                   {:control_bridge_register, grant, transport, self(), identity}
                 )
               end)

      assert :ok =
               receipt_call(actor, fn ->
                 send(
                   Ledger,
                   {:control_bridge_retired, grant, transport, self(), %{creation: :refused}}
                 )

                 receive do
                   {:control_bridge_receipt_ack, ^transport} -> :ok
                 after
                   5_000 -> flunk("original bridge receipt was not acknowledged")
                 end
               end)

      assert %{actor: ^actor, phase: :native_retired} =
               :sys.get_state(Ledger).records[grant].control[transport]
    end

    assert Process.alive?(actor)
    before = :sys.get_state(Ledger).records[grant]
    restart(Process.whereis(Ledger))
    assert :sys.get_state(Ledger).records[grant] == before
    monitor = Process.monitor(actor)
    send(actor, :finish)
    assert_receive {:DOWN, ^monitor, :process, ^actor, :normal}, 5_000

    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        row = :sys.get_state(Ledger).records[grant]
        if Map.fetch!(row, kind) == %{}, do: {:ok, :retired}, else: false
      end,
      System.monotonic_time(:millisecond) + 5_000
    )

    send(owner, :finish)
    :ok
  end

  def data_start_retirement do
    grant = make_ref()
    data = make_ref()
    token = :crypto.strong_rand_bytes(16)
    original = spawn(fn -> receipt_actor() end)
    starter = spawn(fn -> receipt_actor() end)
    actor = spawn(fn -> receipt_actor() end)
    assert :ok = receipt_call(original, fn -> Ledger.reserve(self(), grant) end)
    assert :ok = receipt_call(original, fn -> Ledger.register(self(), grant, starter) end)
    assert :ok = receipt_call(original, fn -> Ledger.activate(self(), grant, starter) end)

    assert :ok =
             receipt_call(starter, fn ->
               Ledger.data_reserve(self(), grant, data, token, false)
             end)

    assert :ok =
             receipt_call(starter, fn ->
               GenServer.call(
                 Ledger,
                 {:data_starting, self(), grant, data, token}
               )
             end)

    down = Process.monitor(starter)
    send(starter, :finish)
    assert_receive {:DOWN, ^down, :process, ^starter, :normal}, 5_000

    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        if is_nil(:sys.get_state(Ledger).records[grant].owner),
          do: {:ok, :parent_down},
          else: false
      end,
      System.monotonic_time(:millisecond) + 5_000
    )

    assert %{actor: nil, starter: ^starter, phase: :starting} =
             :sys.get_state(Ledger).records[grant].data[data]

    restart(Process.whereis(Ledger))

    assert %{actor: nil, starter: ^starter, phase: :unresolved_start} =
             :sys.get_state(Ledger).records[grant].data[data]

    assert :ok =
             receipt_call(actor, fn ->
               GenServer.call(
                 Ledger,
                 {:data_claim, starter, grant, data, self(), token}
               )
             end)

    assert {:error, %Error{}} =
             receipt_call(actor, fn ->
               GenServer.call(
                 Ledger,
                 {:data_activate, grant, data, self(), token}
               )
             end)

    assert :ok =
             receipt_call(actor, fn ->
               GenServer.call(
                 Ledger,
                 {:data_observation, grant, data, self(), token, :disposed}
               )
             end)

    assert %{actor: ^actor, phase: :disposed} = :sys.get_state(Ledger).records[grant].data[data]
    monitor = Process.monitor(actor)
    send(actor, :finish)
    assert_receive {:DOWN, ^monitor, :process, ^actor, :normal}, 5_000

    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        if :sys.get_state(Ledger).records[grant].data == %{}, do: {:ok, :retired}, else: false
      end,
      System.monotonic_time(:millisecond) + 5_000
    )

    monitor = Process.monitor(original)
    send(original, :finish)
    assert_receive {:DOWN, ^monitor, :process, ^original, :normal}, 5_000
    empty!()
    :ok
  end

  defp receipt_actor do
    receive do
      {:receipt_call, from, ref, fun} ->
        send(from, {ref, fun.()})
        receipt_actor()

      :finish ->
        :ok
    end
  end

  defp receipt_call(actor, fun) do
    ref = make_ref()
    send(actor, {:receipt_call, self(), ref, fun})

    receive do
      {^ref, result} -> result
    after
      5_000 -> flunk("receipt actor did not answer")
    end
  end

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

      Process.exit(survivor, :kill)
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
