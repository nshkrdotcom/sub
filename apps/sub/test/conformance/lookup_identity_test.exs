defmodule Sub.LookupIdentityTest do
  use ExUnit.Case, async: false
  alias Sub.Contract.{Error, Handle, ReadResult, Result, Status, WriteStatus}
  alias Sub.Runtime
  alias Sub.Runtime.Namespace

  @registry Sub.Runtime.Registry

  setup context do
    if context[:requires_independent_placement], do: Sub.TestFixture.require_live_placement!()
    :ok
  end

  test "private-only registration is never publicly discoverable" do
    id = fresh()
    h = handle(fresh(), id)
    register(h, {h, make_ref(), :private_anchor})
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
  end

  test "key and full direct handle shape must agree" do
    ns = Namespace.id()
    id = fresh()
    h = handle(ns, id)
    private = handle(fresh(), id)
    register(private, {private, make_ref(), :private_anchor})

    for value <- [
          {h, make_ref(), :private_anchor},
          {private, make_ref()},
          {%{h | id: fresh()}, make_ref()},
          {%{h | incarnation: nil}, make_ref()}
        ] do
      register(h, value)
      assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
      Registry.unregister(@registry, {ns, id})
    end

    register(h, {h, make_ref()})
    assert {:ok, ^h} = Sub.lookup(id)
    wrong = %{h | incarnation: fresh()}

    assert {:error, %Error{code: :outcome_unknown, detail: %{reason: :incarnation_mismatch}}} =
             Sub.status(wrong)

    Registry.unregister(@registry, {ns, id})
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
  end

  @tag :requires_independent_placement
  test "private workload stays hidden across half-close and recovery" do
    id = fresh()

    with_session(fn -> independent(id) end, fn {h, marker, anchor} ->
      assert %Status{pid: pid, phase: :running, attachment_epoch: 1, accepted_input: 0} =
               status(h)

      assert is_integer(pid) and pid > 0
      Sub.TestFixture.witness(marker, pid, id)
      assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
      assert %Status{pid: ^pid, phase: :running, accepted_input: 0} = status(h)

      # The dialogue witness needs two complete exchanges before EOF.
      for offset <- [0, 256] do
        op = fresh()
        data = :binary.copy(<<0, 255, 13, 10>>, 64)
        assert {:ok, _} = Sub.write(h, data, op_id: op, expected_offset: offset)
        assert {:ok, %WriteStatus{state: :written}} = Sub.await_write(h, op, 5000)
      end

      assert {:ok, %{"stdin_close_requested" => true}} = Sub.close_stdin(h)

      assert {:ok,
              %Result{root_exit: exit, termination_reason: :natural, cleanup: {:confirmed, _}} =
                final} = Sub.wait(h, timeout: 10_000)

      assert exit ==
               if(match?({:win32, _}, :os.type()), do: {:windows_code, 42}, else: {:code, 42})

      assert :ok = Runtime.disconnect_independent(h)
      await(fn -> Registry.lookup(@registry, {h.namespace, id}) == [] end)
      assert {:ok, ^h} = Runtime.reconnect_independent(anchor)
      assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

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
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    id = fresh()
    marker = Path.join(dir, "root")
    op = fresh()
    opts = options(id, dir)

    plan = fn opts ->
      Runtime.plan_independent(ns, Sub.TestFixture.path(), ["dialogue", marker], opts, op, 15_000)
    end

    initial = Enum.sort(File.ls!(ns))

    assert {:error, %Error{stage: :validation}} =
             Runtime.plan_independent(ns, "relative", [], opts, op, 15_000)

    assert {:error, %Error{stage: :validation}} = plan.(Keyword.put(opts, :cwd, false))

    for extra <- [
          [owner: self()],
          [owner_death: :detach],
          [transport: :port],
          [timeout: 1000],
          [unknown: true],
          [session_id: fresh()]
        ] do
      assert {:error, %Error{code: :invalid_spec, stage: :validation}} = plan.(opts ++ extra)
    end

    assert Enum.sort(File.ls!(ns)) == initial
    assert {:ok, anchor, _raw} = plan.(opts)
    h = anchor.handle
    key = {h.namespace, id}
    reservation = Path.join(ns, Base.encode16(id, case: :lower))

    for bad <- invalid_independent_opts() do
      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               Runtime.prepare_independent(anchor, bad)

      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               Runtime.connect_independent(anchor, bad)

      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               Runtime.reconnect_independent(anchor, bad)
    end

    refute File.exists?(reservation)
    assert Registry.lookup(@registry, key) == []
  end

  @tag :requires_independent_placement
  test "private option rejection precedes START and takeover" do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    id = fresh()
    marker = Path.join(dir, "root")
    op = fresh()
    opts = options(id, dir)

    assert {:ok, anchor, raw} =
             Runtime.plan_independent(
               ns,
               Sub.TestFixture.path(),
               ["dialogue", marker],
               opts,
               op,
               15_000
             )

    h = anchor.handle
    key = {h.namespace, id}
    reservation = Path.join(ns, Base.encode16(id, case: :lower))
    invalid = invalid_independent_opts()

    refute File.exists?(reservation)
    assert Registry.lookup(@registry, key) == []
    assert {:ok, ^anchor} = Runtime.prepare_independent(anchor, timeout: 10_000)
    assert {:ok, ^h} = Runtime.connect_independent(anchor, timeout: 10_000)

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

      Sub.TestFixture.witness(marker, pid, id)
      assert :ok = Runtime.disconnect_independent(h)
      await(fn -> Registry.lookup(@registry, key) == [] end)

      for bad <- invalid do
        assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
                 Runtime.reconnect_independent(anchor, bad)
      end

      assert Registry.lookup(@registry, key) == []
      assert {:ok, ^h} = Runtime.reconnect_independent(anchor, timeout: 10_000)
      assert %Status{phase: :running, pid: ^pid, attachment_epoch: 2} = status(h)
      Sub.TestFixture.witness(marker, pid, id)
      assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
    after
      retire(h)
    end
  end

  @tag :requires_independent_placement
  test "mixed live workloads stay isolated in both creation orders" do
    for order <- [:direct_first, :private_first] do
      id = fresh()
      private = fn -> independent(id) end
      direct = fn -> direct(id) end

      {first, second} =
        if order == :direct_first, do: {direct, private}, else: {private, direct}

      with_session(first, fn a ->
        if order == :direct_first do
          assert {:ok, elem(a, 0)} == Sub.lookup(id)
        else
          assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
        end

        with_session(second, fn b ->
          {{d, dm, _}, {p, pm, _}} = if order == :direct_first, do: {a, b}, else: {b, a}

          with_session(private, fn {q, qm, _} ->
            assert d.namespace == Namespace.id()
            assert p.namespace != q.namespace
            assert p.namespace != d.namespace and q.namespace != d.namespace
            assert {:ok, ^d} = Sub.lookup(id)
            roots = Enum.map([d, p, q], &status(&1).pid)
            assert length(Enum.uniq(roots)) == 3
            assert Enum.all?(roots, &(is_integer(&1) and &1 > 0))
            [direct_pid, private_pid, other_pid] = roots

            Enum.each(Enum.zip([dm, pm, qm], roots), fn {marker, pid} ->
              Sub.TestFixture.witness(marker, pid, id)
            end)

            wrong = %{d | incarnation: fresh()}
            assert {:error, %Error{code: :outcome_unknown}} = Sub.write(wrong, "wrong")
            assert {:error, %Error{code: :outcome_unknown}} = Sub.kill(wrong)
            assert %Status{pid: ^direct_pid, phase: :running, accepted_input: 0} = status(d)

            assert {:ok, public} = Sub.lookup(id)
            data = :binary.copy(<<0, 255, 13, 10>>, 64)
            op = fresh()
            assert {:ok, _} = Sub.write(public, data, op_id: op, expected_offset: 0)

            assert {:ok, %WriteStatus{state: :written, written_bytes: 256}} =
                     Sub.await_write(public, op, 5000)

            assert read_exact(public, 0, <<>>) == data
            assert %Status{pid: ^private_pid, phase: :running, accepted_input: 0} = status(p)
            assert %Status{pid: ^other_pid, phase: :running, accepted_input: 0} = status(q)
            refute File.exists?(pm <> ".progress")
            refute File.exists?(qm <> ".progress")

            retire(public)
            assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
            assert %Status{pid: ^private_pid, phase: :running, accepted_input: 0} = status(p)
            assert %Status{pid: ^other_pid, phase: :running, accepted_input: 0} = status(q)
          end)
        end)
      end)
    end
  end

  test "namespace restart invalidates bare IDs from the old direct generation" do
    await(fn ->
      s = :sys.get_state(Namespace)

      map_size(s.slots) == 0 and map_size(s.independent) == 0 and
        :atomics.get(s.count, 1) == 0 and :atomics.get(s.independent_count, 1) == 0
    end)

    old_pid = Process.whereis(Namespace)
    old_ns = Namespace.id()
    old = handle(old_ns, fresh())
    id = old.id
    parent = self()

    registrant =
      spawn(fn ->
        register(old, {old, make_ref()})
        send(parent, :old_registered)

        receive do
          :stop -> :ok
        end
      end)

    try do
      assert_receive :old_registered, 5000
      assert {:ok, ^old} = Sub.lookup(id)
      Process.exit(old_pid, :kill)

      await(fn ->
        pid = Process.whereis(Namespace)

        is_pid(pid) and pid != old_pid and
          is_pid(Process.whereis(Sub.Runtime.SessionSupervisor))
      end)
    after
      send(registrant, :stop)
    end

    new_ns = Namespace.id()
    assert new_ns != old_ns
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
    # A deliberately injected old-generation registration is not a current direct handle.
    register(old, {old, make_ref()})
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
    h = handle(new_ns, id)
    register(h, {h, make_ref()})
    assert {:ok, ^h} = Sub.lookup(id)
  end

  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp handle(ns, id), do: %Handle{namespace: ns, id: id, incarnation: fresh()}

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

  defp register(h, value) do
    assert {:ok, _} = Registry.register(@registry, {h.namespace, h.id}, value)
  end

  defp options(id, dir) do
    [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => Base.encode16(id, case: :lower)},
      deadline_ms: 60_000,
      drain_timeout_ms: 1000,
      cancel_plan: [kill: 0],
      output: %{bytes: 65_536, overflow: :block, retention_ms: 5000}
    ]
  end

  defp direct(id) do
    dir = Sub.TestFixture.private_dir!()
    marker = Path.join(dir, "root")
    assert {:ok, h} = Sub.spawn(Sub.TestFixture.path(), ["dialogue", marker], options(id, dir))
    {h, marker, nil}
  end

  defp independent(id) do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    marker = Path.join(dir, "root")

    assert {:ok, anchor, raw} =
             Runtime.plan_independent(
               ns,
               Sub.TestFixture.path(),
               ["dialogue", marker],
               options(id, dir),
               fresh(),
               15_000
             )

    assert {:ok, ^anchor} = Runtime.prepare_independent(anchor, timeout: 10_000)
    assert {:ok, h} = Runtime.connect_independent(anchor)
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
    case Sub.status(h) do
      {:error, %Error{code: :not_found}} ->
        :ok

      {:ok, %Status{}} ->
        assert {:ok, _} = Sub.kill(h)
        assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
        assert :ok = Sub.forget(h)
    end
  end

  defp status(h) do
    assert {:ok, %Status{} = status} = Sub.status(h)
    status
  end

  defp read_exact(_, 256, acc), do: acc

  defp read_exact(h, cursor, acc) do
    assert {:ok, %ReadResult{data: data, next_cursor: next, gap: nil}} =
             Sub.read(h, :stdout, cursor, max_bytes: 256 - cursor, timeout: 5000)

    assert next > cursor and next <= 256 and byte_size(data) == next - cursor
    read_exact(h, next, acc <> data)
  end

  defp await(fun, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 10_000

    unless fun.() do
      assert System.monotonic_time(:millisecond) < deadline
      Process.sleep(10)
      await(fun, deadline)
    end
  end
end
