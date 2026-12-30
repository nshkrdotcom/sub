defmodule SubInd.LookupIdentityTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.{Error, Result, Status, WriteStatus}
  alias SubInd.Contract.Handle
  alias SubInd.Runtime
  @registry SubInd.Runtime.Registry

  setup context do
    if context[:requires_independent_placement],
      do: SubInd.Local.TestFixture.require_live_placement!()

    :ok
  end

  @tag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)
  test "independent workload survives half-close and recovery" do
    id = fresh()

    with_session(fn -> independent(id) end, fn {h, marker, anchor} ->
      assert %Status{pid: pid, phase: :running, attachment_epoch: 1, accepted_input: 0} =
               status(h)

      assert is_integer(pid) and pid > 0
      SubInd.Local.TestFixture.witness(marker, pid, id)
      assert %Status{pid: ^pid, phase: :running, accepted_input: 0} = status(h)

      # The dialogue witness needs two complete exchanges before EOF.
      for offset <- [0, 256] do
        op = fresh()
        data = :binary.copy(<<0, 255, 13, 10>>, 64)
        assert {:ok, _} = SubInd.write(h, data, op_id: op, expected_offset: offset)
        assert {:ok, %WriteStatus{state: :written}} = SubInd.await_write(h, op, 5000)
      end

      assert {:ok, %{"stdin_close_requested" => true}} = SubInd.close_stdin(h)

      assert {:ok,
              %Result{root_exit: exit, termination_reason: :natural, cleanup: {:confirmed, _}} =
                final} = SubInd.wait(h, timeout: 10_000)

      assert exit ==
               if(match?({:win32, _}, :os.type()), do: {:windows_code, 42}, else: {:code, 42})

      disconnect!(h)
      assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)

      assert %Status{
               pid: ^pid,
               final: ^final,
               attachment_epoch: 2,
               stdin_close_requested?: true,
               stdin_closed?: true,
               control_request: :none
             } = status(h)
    end)
  end

  test "private option rejection precedes reservation" do
    ns = SubInd.Local.TestFixture.private_dir!()
    dir = SubInd.Local.TestFixture.private_dir!()
    id = fresh()
    marker = Path.join(dir, "root")
    op = fresh()
    opts = options(id, dir)

    plan = fn opts ->
      SubInd.Local.TestFixture.plan(
        ns,
        SubInd.Local.TestFixture.path(),
        ["dialogue", marker],
        opts,
        op,
        15_000
      )
    end

    initial = Enum.sort(File.ls!(ns))

    assert {:error, %Error{stage: :validation}} =
             SubInd.Local.TestFixture.plan(ns, "relative", [], opts, op, 15_000)

    assert {:error, %Error{stage: :validation}} = plan.(Keyword.put(opts, :cwd, false))

    for extra <- [
          [owner: self()],
          [owner_death: :detach],
          [transport: :port],
          [timeout: 1000, deadline: 1000],
          [unknown: true],
          [session_id: fresh()]
        ] do
      assert {:error, %Error{code: :invalid_spec, stage: :validation}} = plan.(opts ++ extra)
    end

    assert Enum.sort(File.ls!(ns)) == initial
    assert {:ok, anchor, raw} = plan.(opts)
    h = anchor.handle
    key = Handle.key(h)
    reservation = Path.join(ns, Base.encode16(id, case: :lower))

    for bad <- invalid_independent_opts() do
      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, bad)

      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               SubInd.connect(SubInd.Local.TestFixture.client(), anchor, bad)

      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               SubInd.reconnect(SubInd.Local.TestFixture.client(), anchor, bad)
    end

    refute File.exists?(reservation)
    assert Registry.lookup(@registry, key) == []
  end

  @tag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)
  test "private option rejection precedes START and takeover" do
    ns = SubInd.Local.TestFixture.private_dir!()
    dir = SubInd.Local.TestFixture.private_dir!()
    id = fresh()
    marker = Path.join(dir, "root")
    op = fresh()
    scope = if match?({:win32, _}, :os.type()), do: :strong, else: :group
    opts = Keyword.put(options(id, dir), :containment, scope)

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(
               ns,
               SubInd.Local.TestFixture.path(),
               ["dialogue", marker],
               opts,
               op,
               15_000
             )

    h = anchor.handle
    key = Handle.key(h)
    reservation = Path.join(ns, Base.encode16(id, case: :lower))
    invalid = invalid_independent_opts()

    refute File.exists?(reservation)
    assert Registry.lookup(@registry, key) == []

    assert {:ok, ^anchor} =
             SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert {:ok, ^h} = SubInd.Local.TestFixture.connect(anchor)

    try do
      for bad <- invalid do
        assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
                 Runtime.start_independent(h, raw, bad)

        assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
                 Runtime.reconcile_start(h, bad)
      end

      assert %Status{phase: :prepared, pid: nil, attachment_epoch: 1} = status(h)
      refute File.exists?(marker)

      assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
               Runtime.start_independent(h, raw, timeout: 10_000)

      SubInd.Local.TestFixture.witness(marker, pid, id)
      disconnect!(h)

      for bad <- invalid do
        assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
                 SubInd.reconnect(SubInd.Local.TestFixture.client(), anchor, bad)
      end

      assert Registry.lookup(@registry, key) == []
      assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)

      assert %Status{phase: :running, pid: ^pid, attachment_epoch: 2, containment_actual: ^scope} =
               status(h)

      record = SubInd.Local.TestFixture.inspect_independent!(anchor)["record"]
      assert record["phase"] == "sealed"
      assert record["containment"] == Atom.to_string(scope)
      SubInd.Local.TestFixture.witness(marker, pid, id)
    after
      retire(h)
    end
  end

  defp fresh, do: :crypto.strong_rand_bytes(16)

  defp invalid_independent_opts do
    [
      [owner: self()],
      [unknown: true],
      [timeout: 1000, timeout: 2000],
      [timeout: 0],
      [timeout: 60_001],
      [:timeout],
      nil
    ]
  end

  defp options(id, dir) do
    [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => Base.encode16(id, case: :lower)},
      deadline_ms: 60_000,
      drain_timeout_ms: 1000,
      cancel_plan: [kill: 0],
      output: %{bytes: 65_536, overflow: :block, retention_ms: 2000}
    ]
  end

  defp independent(id) do
    ns = SubInd.Local.TestFixture.private_dir!()
    dir = SubInd.Local.TestFixture.private_dir!()
    marker = Path.join(dir, "root")

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(
               ns,
               SubInd.Local.TestFixture.path(),
               ["dialogue", marker],
               options(id, dir),
               fresh(),
               15_000
             )

    assert {:ok, ^anchor} =
             SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)
    assert {:ok, %Status{phase: :running}} = Runtime.start_independent(h, raw)
    {h, marker, anchor}
  end

  defp with_session(start, fun) do
    {h, _, _} = session = start.()

    try do
      fun.(session)
    after
      retire(h)
    end
  end

  defp retire(h) do
    case SubInd.status(h) do
      {:error, %Error{code: :not_found}} ->
        :ok

      {:ok, %Status{}} ->
        assert {:ok, _} = SubInd.kill(h)
        assert {:ok, %Result{cleanup: {:confirmed, _}}} = SubInd.wait(h, timeout: 10_000)
        assert :ok = SubInd.forget(h)
    end
  end

  defp status(h) do
    assert {:ok, %Status{} = status} = SubInd.status(h)
    status
  end

  defp disconnect!(h) do
    key = Handle.key(h)
    [{actor, _}] = Registry.lookup(@registry, key)
    ref = Process.monitor(actor)
    assert :ok = Runtime.disconnect_independent(h)
    assert_receive {:DOWN, ^ref, :process, ^actor, _}, 10_000
    assert Registry.lookup(@registry, key) == []
  end
end
