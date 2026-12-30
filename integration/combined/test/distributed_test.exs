for {name, phases} <- [
      {SubInd.StartRecoveryTest, ~w(lose_start recover_start)},
      {SubInd.CloseRecoveryTest, ~w(lose_close recover_close)},
      {SubInd.CancelRecoveryTest, ~w(lose_cancel recover_cancel)},
      {SubInd.WriteRecoveryTest, ~w(stall_write)},
      {SubInd.LedgerRecoveryTest, ~w(lose_ledger recover_ledger)},
      {SubInd.CoordinatorRecoveryTest, ~w(lose_coordinator recover_ledger)},
      {SubInd.RegistryRecoveryTest, ~w(lose_registry recover_ledger)},
      {SubInd.SupervisorRecoveryTest, ~w(lose_supervisor recover_ledger)},
      {SubInd.LocalRetirementTest, ~w(local_lifecycle)}
    ] do
  defmodule name do
    use ExUnit.Case, async: true
    @moduletag :slow
    @moduletag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)
    @phases phases
    @tag timeout: 90_000
    test "preserves native ownership and reconciles #{hd(@phases)}" do
      SubInd.Local.TestFixture.require_live_placement!()
      ns = SubInd.Local.TestFixture.private_dir!()
      dir = SubInd.Local.TestFixture.private_dir!(:installation)
      for phase <- @phases, do: SubInd.Isolated.run_vm(phase, ns, dir)
    end
  end
end

defmodule SubIndMutationTest do
  use ExUnit.Case, async: true
  @moduletag :slow
  import SubInd.Isolated, only: [run_vm: 4]
  @moduletag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)

  @tag timeout: 120_000
  test "hard VM death kills the direct root but preserves independent pressure and fences stale epoch" do
    SubInd.Local.TestFixture.require_live_placement!()

    for wave <- 1..2 do
      ns = SubInd.Local.TestFixture.private_dir!()
      dir = SubInd.Local.TestFixture.private_dir!(:installation)
      task = Task.async(fn -> run_vm("lose_pressure", ns, dir, :terminated) end)
      cut = await_pressure_cut!(dir, System.monotonic_time(:millisecond) + 25_000)

      # Compare OS identity before and after pinning, rather than killing a
      # PID from a marker without checking that it is still the same process.
      assert os_identity!(cut.vm_pid) == cut.vm
      assert os_identity!(cut.direct_pid) == cut.direct_root
      assert os_identity!(cut.pid) == cut.root
      direct = open_death_witness!("watch", cut.direct_pid)

      try do
        vm = open_death_witness!("kill", cut.vm_pid)

        try do
          assert os_identity!(cut.vm_pid) == cut.vm
          assert os_identity!(cut.direct_pid) == cut.direct_root
          assert os_identity!(cut.pid) == cut.root
          assert Port.command(vm, <<1>>)
          witness_exit!(vm)
          witness_exit!(direct)
        after
          close_witness(vm)
        end
      after
        close_witness(direct)
      end

      assert :ok = Task.await(task, 10_000)
      assert os_identity!(cut.pid) == cut.root

      if SubInd.Local.TestFixture.evidence?(),
        do:
          IO.puts([
            "external VM and direct-root death witnesses: ",
            inspect(%{
              vm_pid: cut.vm_pid,
              direct_pid: cut.direct_pid,
              independent_pid: cut.pid,
              exact_vm_exited: true,
              exact_direct_root_exited: true,
              independent_root_identity_preserved: true
            })
          ])

      if wave == 2 do
        for _ <- 1..2, do: :ok = SubInd.Local.TestRecords.rotate!(ns)
        assert os_identity!(cut.pid) == cut.root
      end

      recovery = Task.async(fn -> run_vm("recover_pressure", ns, dir, :normal) end)
      await_barrier!(Path.join(dir, "cancel-ready"), System.monotonic_time(:millisecond) + 25_000)
      assert os_identity!(cut.pid) == cut.root
      independent = open_death_witness!("watch", cut.pid)

      try do
        assert os_identity!(cut.pid) == cut.root
        started = System.monotonic_time(:millisecond)
        File.write!(Path.join(dir, "cancel-go"), "go\n", [:exclusive])
        witness_line!(independent, "exited")
        elapsed = System.monotonic_time(:millisecond) - started
        finish_witness!(independent)

        if SubInd.Local.TestFixture.evidence?(),
          do:
            IO.puts([
              "external independent-root death witness: ",
              inspect(%{
                independent_pid: cut.pid,
                exact_root_exited: true,
                cancel_go_to_observed_exit_ms: elapsed
              })
            ])
      after
        close_witness(independent)
      end

      assert :ok = Task.await(recovery, 15_000)
    end
  end

  defp await_pressure_cut!(dir, deadline) do
    await_barrier!(Path.join(dir, "cut-ready"), deadline)
    dir |> Path.join("pressure-cut") |> File.read!() |> :erlang.binary_to_term()
  end

  defp await_barrier!(path, deadline) do
    SubTest.Marker.expect!(
      SubInd.Local.TestFixture.path(),
      path,
      "ready\n",
      deadline - System.monotonic_time(:millisecond)
    )
  end

  defp os_identity!(pid) do
    assert {:ok, helper} = Sub.Transport.artifact()

    assert {:ok, raw} =
             SubCore.Host.NativeCommand.run(
               helper,
               ["vm-identity", Integer.to_string(pid)],
               System.monotonic_time(:millisecond) + 5000
             )

    String.trim(raw)
  end

  defp open_death_witness!(mode, pid) do
    port =
      Port.open({:spawn_executable, String.to_charlist(SubInd.Local.TestFixture.path())}, [
        :binary,
        :hide,
        :use_stdio,
        :exit_status,
        {:line, 64},
        {:args, [String.to_charlist(mode), Integer.to_charlist(pid)]}
      ])

    try do
      witness_line!(port, "ready")
      port
    rescue
      error ->
        close_witness(port)
        reraise error, __STACKTRACE__
    end
  end

  defp witness_line!(port, expected) do
    receive do
      {^port, {:data, {:eol, ^expected}}} -> :ok
      {^port, other} -> flunk("death witness expected #{expected}, received #{inspect(other)}")
    after
      10_000 -> flunk("death witness did not report #{expected}")
    end
  end

  defp witness_exit!(port) do
    witness_line!(port, "exited")
    finish_witness!(port)
  end

  defp finish_witness!(port) do
    assert Port.command(port, <<1>>)
    assert_receive {^port, {:exit_status, 0}}, 5000
  end

  defp close_witness(port) do
    if Port.info(port), do: Port.close(port)
  rescue
    ArgumentError -> :ok
  end
end
