defmodule Sub.TestLedger do
  import ExUnit.Assertions
  alias Sub.Runtime.Ledger
  alias SubCore.Contract.{Error, Status, Result}

  def live(fixture, directory) do
    id = :crypto.strong_rand_bytes(16)

    {:ok, handle} =
      Sub.spawn(fixture, ["dialogue", Path.join(directory, "ledger-live")],
        session_id: id,
        env: %{"SUB_STARTUP_TOKEN" => Base.encode16(id, case: :lower)},
        deadline_ms: 20_000,
        cancel_plan: [kill: 0],
        output: %{bytes: 65536, overflow: :block, retention_ms: 1000}
      )

    [{actor, _}] = Registry.lookup(Sub.Runtime.Registry, {handle.namespace, handle.id})
    rows = :sys.get_state(Ledger).records
    restart(Process.whereis(Ledger))
    assert :sys.get_state(Ledger).records == rows
    send(Process.whereis(Ledger), {:DOWN, make_ref(), :process, actor, :stale})
    assert :sys.get_state(Ledger).records == rows
    assert Process.alive?(actor)
    assert {:ok, %Status{freshness: :authoritative}} = Sub.status(handle)
    assert {:ok, _} = Sub.kill(handle)
    assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(handle, timeout: 10_000)
    assert :ok = Sub.forget(handle)

    :ok
  end

  def cut_history(action, phase) do
    first = actor()
    preceding = Enum.take_while([:reserve, :engage, :final, :forget], &(&1 != action))
    Enum.each(preceding, fn prior -> assert :ok = ask(first, prior) end)

    if action == :final do
      for invalid <- [:forged_final, :forged_scope, :forged_operation, :increasing_bytes] do
        assert {:error, %Error{code: :invalid_spec}} = ask(first, invalid)
      end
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
    restart(Process.whereis(Ledger))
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
    restart(Process.whereis(Ledger))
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
          case action do
            :reserve ->
              Ledger.reserve(self(), grant, identity, 2)

            :engage ->
              Ledger.engage(self(), grant, <<7::128>>)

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

            :forget ->
              Ledger.release_terminal(self(), grant)
          end

        send(from, {ref, result})
        loop(grant, identity)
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
