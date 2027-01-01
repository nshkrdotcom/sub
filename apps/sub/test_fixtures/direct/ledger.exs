defmodule Sub.TestLedger do
  import ExUnit.Assertions
  alias Sub.Runtime.Ledger
  alias SubCore.Contract.{Error, Result, Status}

  # Supplied-evidence ledger test; native completion has its own platform
  # fixtures. Holding this actor makes early worker-charge release causal.
  def data_retirement do
    grant = make_ref()
    data = make_ref()
    token = :crypto.strong_rand_bytes(16)

    identity = %{
      namespace: <<1::128>>,
      id: <<2::128>>,
      incarnation: <<3::128>>,
      host: "local",
      mode: :local_direct,
      scope: :root
    }

    assert :ok = Ledger.reserve(self(), grant, identity, 2)
    assert :ok = Ledger.data_reserve(self(), grant, data, token)
    assert :ok = GenServer.call(Ledger, {:data_starting, self(), grant, data, token})
    starter = self()
    actor = spawn(fn -> receipt_actor() end)

    assert :ok =
             receipt_call(actor, fn ->
               GenServer.call(
                 Ledger,
                 {:data_claim, starter, grant, data, self(), token}
               )
             end)

    assert :ok = Ledger.data_register(self(), grant, data, actor)

    assert :ok =
             receipt_call(actor, fn ->
               GenServer.call(Ledger, {:data_activate, grant, data, self(), token})
             end)

    assert :ok =
             receipt_call(actor, fn ->
               GenServer.call(Ledger, {:data_observation, grant, data, self(), token, :disposed})
             end)

    assert Process.alive?(actor)
    assert %{actor: ^actor, phase: :disposed} = :sys.get_state(Ledger).records[grant].data[data]
    restart(Process.whereis(Ledger))
    assert %{actor: ^actor, phase: :disposed} = :sys.get_state(Ledger).records[grant].data[data]
    monitor = Process.monitor(actor)
    send(actor, :finish)
    assert_receive {:DOWN, ^monitor, :process, ^actor, :normal}, 5_000

    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        if :sys.get_state(Ledger).records[grant].data == %{}, do: {:ok, :retired}, else: false
      end,
      now() + 5_000
    )

    assert :ok = Ledger.release_unstarted(self(), grant)
    :ok
  end

  # The worker is held before its init claim, after the original caller has
  # committed possible spawn. Parent DOWN and ledger restart cannot erase it.
  def data_start_retirement do
    grant = make_ref()
    data = make_ref()
    token = :crypto.strong_rand_bytes(16)

    identity = %{
      namespace: <<11::128>>,
      id: <<12::128>>,
      incarnation: <<13::128>>,
      host: "local",
      mode: :local_direct,
      scope: :root
    }

    starter = spawn(fn -> receipt_actor() end)
    assert :ok = receipt_call(starter, fn -> Ledger.reserve(self(), grant, identity, 2) end)
    assert :ok = receipt_call(starter, fn -> Ledger.data_reserve(self(), grant, data, token) end)

    assert :ok =
             receipt_call(starter, fn ->
               GenServer.call(
                 Ledger,
                 {:data_starting, self(), grant, data, token}
               )
             end)

    actor = spawn(fn -> receipt_actor() end)
    parent_down = Process.monitor(starter)
    send(starter, :finish)
    assert_receive {:DOWN, ^parent_down, :process, ^starter, :normal}, 5_000

    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        state = :sys.get_state(Ledger)
        if not Map.has_key?(state.monitors, grant), do: {:ok, :parent_down}, else: false
      end,
      now() + 5_000
    )

    assert %{actor: nil, starter: ^starter, phase: :starting} =
             :sys.get_state(Ledger).records[grant].data[data]

    restart(Process.whereis(Ledger))

    assert %{actor: nil, starter: ^starter, phase: :unresolved_start} =
             :sys.get_state(Ledger).records[grant].data[data]

    assert Process.alive?(actor)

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
        if not Map.has_key?(:sys.get_state(Ledger).records, grant),
          do: {:ok, :retired},
          else: false
      end,
      now() + 5_000
    )

    :ok
  end

  # Unlike data_start_retirement's supplied actor, this cut runs each actual
  # production DataLane.init/1. The ledger persistence barrier holds the child
  # before its claim acknowledgement, then its original parent really dies.
  def data_actual_init_retirement do
    for transport <- [SubCore.Host.DataTransport, SubAgent.DataTransport] do
      grant = make_ref()
      data = make_ref()
      token = :crypto.strong_rand_bytes(16)
      observer = self()

      identity = %{
        namespace: <<21::128>>,
        id: <<22::128>>,
        incarnation: <<23::128>>,
        host: "local",
        mode: :local_direct,
        scope: :root
      }

      :persistent_term.put({Ledger, :cut}, fn rows ->
        case get_in(rows, [grant, :data, data]) do
          %{actor: actor, phase: :reserved} when is_pid(actor) ->
            send(observer, {:actual_data_claim_persisted, self(), actor})

            receive do
              :continue -> :ok
            after
              10_000 -> raise "data claim barrier not released"
            end

          _ ->
            :ok
        end
      end)

      parent =
        spawn(fn ->
          :ok = Ledger.reserve(self(), grant, identity, 2)
          :ok = Ledger.data_reserve(self(), grant, data, token)

          SubCore.Effects.DataLane.start(transport, %{
            owner: self(),
            grant: data,
            binding: %{token: token, deadline: now() + 10_000},
            observer: {Ledger, grant}
          })
        end)

      try do
        assert_receive {:actual_data_claim_persisted, ledger, actor}, 5_000
        true = :erlang.suspend_process(actor)
        ended = Process.monitor(actor)
        parent_down = Process.monitor(parent)
        Process.exit(parent, :kill)
        assert_receive {:DOWN, ^parent_down, :process, ^parent, :killed}, 5_000
        :persistent_term.erase({Ledger, :cut})
        restart(ledger)
        assert Process.alive?(actor)

        assert %{actor: ^actor, phase: :disposed} =
                 :sys.get_state(Ledger).records[grant].data[data]

        {:links, links} = Process.info(actor, :links)
        refute Enum.any?(links, &is_port/1)
        true = :erlang.resume_process(actor)
        assert_receive {:DOWN, ^ended, :process, ^actor, _}, 5_000

        SubTest.Signals.await(
          Process.whereis(Ledger),
          fn ->
            if not Map.has_key?(:sys.get_state(Ledger).records, grant),
              do: {:ok, :retired},
              else: false
          end,
          now() + 5_000
        )
      after
        :persistent_term.erase({Ledger, :cut})
      end
    end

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

  def live(fixture, directory) do
    id = :crypto.strong_rand_bytes(16)

    {:ok, handle} =
      Sub.spawn(fixture, ["dialogue", Path.join(directory, "ledger-live")],
        session_id: id,
        env: %{"SUB_STARTUP_TOKEN" => Base.encode16(id, case: :lower)},
        deadline_ms: 20_000,
        cancel_plan: [kill: 0],
        output: %{bytes: 65_536, overflow: :block, retention_ms: 1000}
      )

    [{actor, _}] = Registry.lookup(Sub.Runtime.Registry, Sub.Contract.Handle.key(handle))
    rows = :sys.get_state(Ledger).records
    restart(Process.whereis(Ledger))
    assert :sys.get_state(Ledger).records == rows
    [grant] = Map.keys(rows)
    send(Process.whereis(Ledger), {{:DOWN, grant}, make_ref(), :process, actor, :stale})
    assert :sys.get_state(Ledger).records == rows
    assert Process.alive?(actor)
    assert {:ok, %Status{freshness: :authoritative}} = Sub.status(handle)
    assert {:ok, _} = Sub.kill(handle)
    assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(handle, timeout: 10_000)
    assert :ok = Sub.forget(handle)

    :ok
  end

  def session_cut(fixture, directory, cut) do
    ready = Path.join(directory, Atom.to_string(cut))
    gate = ready <> ".go"

    assert {:ok, handle} =
             Sub.spawn(fixture, ["run-gate", ready, gate],
               deadline_ms: 20_000,
               cancel_plan: [kill: 0],
               output: %{bytes: 4096, overflow: :block, retention_ms: 30_000}
             )

    SubTest.Marker.expect!(fixture, ready, "ready")
    [{actor, _}] = Registry.lookup(Sub.Runtime.Registry, Sub.Contract.Handle.key(handle))
    ended = Process.monitor(actor)
    observer = self()
    result_ref = make_ref()
    ledger = Process.whereis(Ledger)
    trace = :trace.session_create(:terminal_persistence, self(), [])

    try do
      if cut == :after_forget do
        finish_fixture(gate)
        assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(handle, timeout: 10_000)
      end

      if cut == :before_final do
        1 = :trace.process(trace, actor, true, [:send])
        :ok = :sys.suspend(ledger)
      else
        :persistent_term.put({Ledger, :cut}, fn rows ->
          terminal_cut(rows, actor, cut, observer)
        end)
      end

      caller =
        spawn(fn ->
          result =
            if cut == :after_forget,
              do: Sub.forget(handle),
              else: Sub.wait(handle, timeout: 10_000)

          send(observer, {result_ref, result})
        end)

      if cut != :after_forget do
        await_waiter(actor, caller)

        finish_fixture(gate)
      end

      if cut == :before_final do
        assert_receive {:trace, ^actor, :send,
                        {:"$gen_call", _,
                         {:shrink, ^actor, _,
                          %Status{phase: :finalized, cleanup: {:confirmed, _}}}}, _},
                       5000
      else
        assert_receive {:terminal_persisted, ^ledger}, 5000
      end

      :persistent_term.erase({Ledger, :cut})
      restart(ledger)
      assert_receive {:DOWN, ^ended, :process, ^actor, {:shutdown, :guardian_lost}}, 5000
      assert_receive {^result_ref, {:error, %Error{code: :guardian_lost}}}, 5000

      SubTest.Signals.await(
        Process.whereis(Ledger),
        fn ->
          reconciled(cut)
        end,
        now() + 5000
      )

      :ok
    after
      :persistent_term.erase({Ledger, :cut})
      :trace.session_destroy(trace)
    end
  end

  defp reconciled(cut) do
    report = Sub.reconcile()

    complete? =
      if cut == :before_final,
        do: report.outstanding == 1 and report.phases == %{uncertain: 1},
        else: report.outstanding == 0

    if complete?, do: {:ok, report}, else: false
  end

  defp await_waiter(actor, caller) do
    SubTest.Signals.await(
      actor,
      fn ->
        waiting = :sys.get_state(actor).client.waiting

        if Enum.any?(waiting, &(elem(&1, 1).caller == caller)),
          do: {:ok, :waiting},
          else: false
      end,
      now() + 5000
    )
  end

  defp terminal_cut(rows, actor, cut, observer) do
    row = Enum.find_value(rows, fn {_, row} -> if row.actor == actor, do: row end)

    if (cut == :after_final and match?(%{phase: :inactive}, row)) or
         (cut == :after_forget and
            (is_nil(row) or match?(%{phase: :inactive, operation: nil}, row))) do
      send(observer, {:terminal_persisted, self()})

      receive do
        :continue -> :ok
      end
    end
  end

  defp finish_fixture(gate) do
    File.write!(gate, "1")
    File.write!(gate <> ".finish", "1")
  end

  def cut_history(action, phase) do
    first = actor()
    preceding = Enum.take_while([:reserve, :engage, :final, :forget], &(&1 != action))
    Enum.each(preceding, fn prior -> assert :ok = ask(first, prior) end)

    if action == :final do
      for invalid <- [
            :forged_final,
            :forged_scope,
            :forged_operation,
            :increasing_bytes,
            :stale_proof,
            :forged_frozen_scope
          ] do
        assert {:error, %Error{code: :invalid_spec}} = ask(first, invalid)
      end

      late = actor()
      assert :ok = ask(late, :reserve)
      assert :ok = ask(late, :engage)
      assert :ok = ask(late, :late_final)

      assert Enum.any?(:sys.get_state(Ledger).records, fn {_, row} ->
               row.actor == late and row.phase == :inactive and row.bytes == 1
             end)

      assert :ok = ask(late, :forget)
      Process.exit(late, :kill)
    end

    cut(first, action, phase)
    assert :ok = ask(first, action)
    Process.exit(first, :kill)
    :ok
  end

  def unresolved do
    actor = actor()
    assert :ok = ask(actor, :reserve)
    assert :ok = ask(actor, :engage)
    Process.exit(actor, :kill)

    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        report = Sub.reconcile()
        if report.phases[:uncertain] == 1, do: {:ok, report}, else: false
      end,
      now() + 5000
    )

    before = Sub.reconcile()
    rows = :sys.get_state(Ledger).records
    restart(Process.whereis(Ledger))
    assert :sys.get_state(Ledger).records == rows
    after_restart = Sub.reconcile()
    assert after_restart.outstanding == before.outstanding
    assert after_restart.remaining == before.remaining
    assert after_restart.remaining.active > 0
    assert after_restart.oldest_unresolved_ms >= before.oldest_unresolved_ms
    unrelated = actor()
    assert :ok = ask(unrelated, :reserve)
    assert Sub.reconcile().outstanding == 2
    Process.exit(unrelated, :kill)

    SubTest.Signals.await(
      Process.whereis(Ledger),
      fn ->
        report = Sub.reconcile()
        if report.outstanding == 1, do: {:ok, report}, else: false
      end,
      now() + 5000
    )

    Application.put_env(:sub, :direct_capacity, %{max_active: 1, max_records: 2, bytes: 2})
    assert :ok = Application.stop(:sub)
    assert {:ok, _} = Application.ensure_all_started(:sub)
    assert :sys.get_state(Ledger).records == rows
    assert Sub.reconcile().remaining.active == 0
    third = actor()
    assert {:error, %Error{code: :quota_exceeded}} = ask(third, :reserve)
    Process.exit(third, :kill)
    :ok
  end

  def measure do
    Application.put_env(:sub, :direct_capacity, %{
      max_active: 1024,
      max_records: 1024,
      bytes: 2048
    })

    restart(Process.whereis(Ledger))
    actors = for _ <- 1..1024, do: actor()

    {reserve_us, :ok} =
      :timer.tc(fn ->
        Enum.each(actors, fn actor -> assert :ok == ask(actor, :reserve) end)
      end)

    rows = :sys.get_state(Ledger).records
    assert map_size(rows) == 1024
    bytes = :erts_debug.flat_size(rows) * :erlang.system_info(:wordsize)
    assert bytes < 1024 * 4096

    {engage_us, :ok} =
      :timer.tc(fn ->
        Enum.each(actors, fn actor -> assert :ok == ask(actor, :engage) end)
      end)

    {terminal_us, :ok} =
      :timer.tc(fn ->
        Enum.each(actors, fn actor -> assert :ok == ask(actor, :final) end)
      end)

    {retire_us, :ok} =
      :timer.tc(fn ->
        Enum.each(actors, fn actor -> assert :ok == ask(actor, :forget) end)
      end)

    assert Sub.reconcile().outstanding == 0
    Enum.each(actors, &Process.exit(&1, :kill))

    report = %{
      rows: 1024,
      snapshot_flat_bytes: bytes,
      reserve_us: reserve_us,
      engage_us: engage_us,
      terminal_us: terminal_us,
      retire_us: retire_us
    }

    IO.puts("SUB_LEDGER_MEASURE " <> inspect(report))
    report
  end

  defp actor do
    spawn(fn ->
      identity = %{
        namespace: <<1::128>>,
        id: :crypto.strong_rand_bytes(16),
        incarnation: :crypto.strong_rand_bytes(16),
        host: "local",
        mode: :local_direct,
        scope: :root
      }

      loop(make_ref(), identity)
    end)
  end

  defp loop(grant, identity) do
    receive do
      {from, ref, action} ->
        proof = %Status{
          id: identity.id,
          incarnation: identity.incarnation,
          startup_operation: Base.encode16(<<7::128>>, case: :lower),
          phase: :finalized,
          freshness: :authoritative,
          retained_bytes: 1,
          cleanup: {:confirmed, :root},
          final: %Result{
            id: identity.id,
            incarnation: identity.incarnation,
            cleanup: {:confirmed, :root}
          }
        }

        result =
          ledger_action(action, grant, identity, proof)

        send(from, {ref, result})
        loop(grant, identity)
    end
  end

  defp ledger_action(:reserve, grant, identity, _), do: Ledger.reserve(self(), grant, identity, 2)
  defp ledger_action(:engage, grant, _, _), do: Ledger.engage(self(), grant, <<7::128>>)
  defp ledger_action(:forget, grant, _, _), do: Ledger.release_terminal(self(), grant)

  defp ledger_action(action, grant, _, proof) do
    case action do
      :final ->
        Ledger.shrink(self(), grant, proof)

      :forged_final ->
        Ledger.shrink(self(), grant, %{proof | incarnation: <<9::128>>})

      :forged_scope ->
        Ledger.shrink(self(), grant, %{
          proof
          | cleanup: {:confirmed, :group},
            final: %{proof.final | cleanup: {:confirmed, :group}}
        })

      :forged_operation ->
        Ledger.shrink(self(), grant, %{
          proof
          | startup_operation: Base.encode16(<<8::128>>, case: :lower)
        })

      :increasing_bytes ->
        Ledger.shrink(self(), grant, %{proof | retained_bytes: 3})

      :stale_proof ->
        Ledger.shrink(self(), grant, %{proof | freshness: :stale})

      action when action in [:late_final, :forged_frozen_scope] ->
        scope = if action == :late_final, do: "root", else: "group"

        frozen =
          {:unconfirmed, :cleanup_timeout,
           %{"scope" => scope, "reason" => "cleanup_budget_elapsed"}}

        Ledger.shrink(self(), grant, %{proof | final: %{proof.final | cleanup: frozen}})
    end
  end

  defp ask(actor, action) do
    ref = make_ref()
    send(actor, {self(), ref, action})

    receive do
      {^ref, result} -> result
    after
      5000 -> flunk("ledger call did not settle")
    end
  end

  defp cut(actor, action, phase) do
    observer = self()

    :persistent_term.put({Ledger, :cut}, fn rows ->
      present = Enum.any?(rows, fn {_, r} -> r.actor == actor end)
      matching = Enum.any?(rows, fn {_, r} -> r.actor == actor and r.phase == phase end)

      if matching or (phase == :retired and not present) do
        send(observer, {:persisted, self()})

        receive do
          :continue -> :ok
        end
      end
    end)

    ref = make_ref()
    send(actor, {self(), ref, action})
    assert_receive {:persisted, ledger}, 5000
    :persistent_term.erase({Ledger, :cut})
    restart(ledger)
    assert_receive {^ref, {:error, %Error{code: :guardian_lost}}}, 5000
    rows = :sys.get_state(Ledger).records

    if phase == :retired do
      refute Enum.any?(rows, fn {_, r} -> r.actor == actor end)
    else
      assert Enum.any?(rows, fn {_, r} -> r.actor == actor and r.phase == phase end)
    end
  end

  defp restart(pid) do
    SubTest.Signals.restart_child!(Sub.Runtime, pid)
  end

  defp now, do: System.monotonic_time(:millisecond)
end
