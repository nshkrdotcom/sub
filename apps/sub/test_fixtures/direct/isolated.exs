defmodule Sub.IsolatedAdmission do
  import ExUnit.Assertions
  alias SubCore.Contract.{Error, Result}
  @supervisor Sub.Runtime.SessionSupervisor
  @table :sub_pending_starts

  def late_input do
    # In this private VM the stream owns the only session. Do not let a
    # broken pipe trigger cancellation before the guardian observes exit.
    input =
      Stream.map(["late"], fn bytes ->
        [{_, session, :worker, _}] = DynamicSupervisor.which_children(@supervisor)
        handle = :sys.get_state(session).client.handle
        {:ok, %Result{termination_reason: :natural}} = Sub.wait(handle)
        bytes
      end)

    error =
      assert_raise Error, fn -> Sub.stream!(["git", "--version"], input: input) |> Enum.join() end

    assert {:error, %{code: :not_found}} = Sub.lookup(error.detail.result.id)
    error
  end

  def lost_forget(fixture) do
    key = {Sub.Runtime.Run, :observer}

    :persistent_term.put(key, fn
      :submit, _, :forget -> exit(:lost_before_forget)
      _, _, _ -> :ok
    end)

    try do
      error = assert_raise Error, fn -> Sub.stream!([fixture, "run-eof"]) |> Stream.run() end

      assert %Error{stage: :forget, retry: :reconcile, session_id: id, detail: %{handle: handle}} =
               error

      assert {:ok, ^handle} = Sub.lookup(id)
      assert {:ok, %Result{id: ^id, cleanup: {:confirmed, _}}} = Sub.wait(handle)
      assert :ok = Sub.forget(handle)
      assert {:error, %{code: :not_found}} = Sub.lookup(id)
      :ok
    after
      :persistent_term.erase(key)
    end
  end

  def run_repeated(fixture) do
    observer = self()
    key = {Sub.Runtime.Run, :observer}
    noise = make_ref()
    send(self(), {:unrelated, noise})

    :persistent_term.put(key, fn stage, helper, operation ->
      case stage do
        :submit ->
          :ok

        :before ->
          marker = make_ref()
          Process.put({:run_noise, helper}, marker)
          send(self(), {:unrelated, marker})
          send(self(), {:EXIT, observer, marker})
          send(self(), {:DOWN, marker, :process, observer, marker})

        :after ->
          {:messages, messages} = Process.info(self(), :messages)

          send(
            observer,
            {:bounded, helper, operation, Process.alive?(helper),
             Process.get({:run_noise, helper}), messages}
          )
      end
    end)

    try do
      for _ <- 1..8 do
        assert {:ok, _} =
                 Sub.run(fixture, ["run-eof"],
                   max_input_bytes: 0,
                   max_output_bytes: 0,
                   timeout: 5000
                 )

        for operation <- [{:wait, :final}, :forget] do
          assert_receive {:bounded, helper, ^operation, false, marker, messages}, 5000
          assert {:unrelated, marker} in messages
          assert {:EXIT, observer, marker} in messages
          assert {:DOWN, marker, :process, observer, marker} in messages

          refute Enum.any?(messages, fn
                   {^helper, _} -> true
                   {:EXIT, ^helper, _} -> true
                   {:DOWN, _, :process, ^helper, _} -> true
                   _ -> false
                 end)
        end
      end

      assert_receive {:unrelated, ^noise}
      refute_received {:bounded, _, _, _, _, _}
      :ok
    after
      :persistent_term.erase(key)
    end
  end

  def run_failures(fixture, dir) do
    observer = self()

    for fault <- [:worker, :caller, :ack, :lost] do
      run_failure(fixture, dir, fault, observer)
    end

    :ok
  end

  defp run_failure(fixture, dir, fault, observer) do
    ready = Path.join(dir, Atom.to_string(fault))
    gate = ready <> ".go"
    timeout = 15_000
    opts = [timeout: timeout, max_input_bytes: 0, max_output_bytes: 1]

    {caller, ref} =
      spawn_monitor(fn ->
        send(observer, {:outcome, fault, Sub.run(fixture, ["run-gate", ready, gate], opts)})
      end)

    SubTest.Marker.expect!(fixture, ready, "ready")
    [{_, session, :worker, _}] = DynamicSupervisor.which_children(@supervisor)
    retired = Process.monitor(session)
    deadline = System.monotonic_time(:millisecond) + 10_000

    state =
      SubTest.Signals.await(
        session,
        fn ->
          s = :sys.get_state(session)
          if map_size(s.client.waiting) == 2, do: {:ok, s}, else: false
        end,
        deadline
      )

    [reader | _] = Map.values(state.client.waiting)
    executor = session

    case fault do
      :worker ->
        Process.exit(reader.caller, :kill)
        assert_receive {:outcome, :worker, {:error, %Error{code: :worker_failed}}}, 10_000

      :caller ->
        Process.exit(caller, :kill)

      mode when mode in [:ack, :lost] ->
        key = {Sub.Transport, executor}

        closed = Process.monitor(executor)

        :persistent_term.put(key, observer)

        try do
          File.write!(gate, "1")
          assert_receive {:ack, ^executor, completion}, 5000

          ack_cut(mode, session, state, reader, deadline, key, completion)

          assert_receive {:DOWN, ^closed, :process, ^executor, _}, 10_000
          refute_received {:ack, ^executor, _}
        after
          :persistent_term.erase(key)
        end
    end

    assert_receive {:DOWN, ^ref, :process, ^caller, _}, 10_000
    assert_receive {:DOWN, ^retired, :process, ^session, _}, 10_000
  end

  defp ack_cut(mode, session, state, reader, deadline, key, completion) do
    if mode == :lost do
      Process.exit(session, :kill)
      id = state.client.handle.id

      assert_receive {:outcome, :lost,
                      {:error,
                       %Error{
                         session_id: ^id,
                         retry: :reconcile,
                         detail: %{handle: %{id: ^id}}
                       }}},
                     10_000
    else
      %{caller: sender, op: {:ack, :stdout, 1}} = :sys.get_state(session).client.active
      SubTest.Signals.expire_call!(session, sender)

      SubTest.Signals.await(
        session,
        fn ->
          ack_expired?(session, reader, state)
        end,
        deadline
      )

      :persistent_term.erase(key)
      send(session, completion)
      assert_receive {:outcome, :ack, {:error, %Error{code: :timeout}}}, 10_000
    end
  end

  defp ack_expired?(session, reader, state) do
    case :sys.get_state(session).client.active do
      %{op: {:ack, :stdout, 1}, deadline: expires, abandoned?: true} ->
        assert expires == reader.deadline and expires == state.start_deadline
        {:ok, :expired}

      _ ->
        false
    end
  end

  def saturation(fixture, dir) do
    # Saturate START admission independently of the smaller cold-probe pool.
    {:ok, _} = Sub.Transport.vm_identity(self())
    marker = Path.join(dir, "must-not-launch")
    parent = self()
    supervisor = Process.whereis(@supervisor)
    assert :ets.info(@table, :size) == 0
    trace = :trace.session_create(:starts, self(), [])
    1 = :trace.process(trace, supervisor, true, [:receive])
    :ok = :sys.suspend(supervisor)
    slice = binary_part(:binary.copy("q", 2_000_000), 0, 512)

    opts = [
      timeout: 30_000,
      env: %{"SUB_STARTUP_TOKEN" => "admission", "SUB_TEST_SLICE" => slice}
    ]

    callers =
      for _ <- 1..32 do
        spawn(fn ->
          result = Sub.spawn(fixture, ["hold", marker], opts)
          send(parent, {:unexpected_launch, result})
        end)
      end

    try do
      helpers = Enum.map(callers, fn _ -> await_ticket(supervisor) end)
      monitors = Enum.map(helpers, &Process.monitor/1)
      assert ready_starts() == 32
      assert elem(Process.info(supervisor, :message_queue_len), 1) >= 32

      # The supervisor mailbox contains identity tickets rather than configs.
      {:messages, messages} = Process.info(supervisor, :messages)
      assert Enum.all?(messages, &(:erlang.external_size(&1) < 1024))

      for {_, _, _, config} <- :ets.tab2list(@table) do
        [_, value] = Enum.find(config.spec.native.env, fn [key, _] -> key == "SUB_TEST_SLICE" end)
        assert value == slice
        assert :binary.referenced_byte_size(value) == 512
      end

      assert {:error, %Error{code: :busy, stage: :spawn, retry: :safe}} =
               Sub.spawn(fixture, ["hold", marker])

      # Every admitted caller is still blocked in start_child. Kill them and
      # keep the supervisor suspended so all obsolete tickets remain queued.
      assert Enum.sort(helpers) ==
               Enum.sort(for [pid] <- :ets.match(@table, {:_, :_, :"$1", :_}), do: pid)

      refs = Enum.map(callers, &Process.monitor/1)
      Enum.each(callers, &Process.exit(&1, :kill))

      for ref <- refs do
        assert_receive {:DOWN, ^ref, :process, _, :killed}, 10_000
      end

      assert {:error, %Error{code: :busy}} = Sub.spawn_async(fixture, ["hold", marker], opts)
      assert ready_starts() == 32
      :sys.resume(supervisor)

      for mon <- monitors do
        assert_receive {:DOWN, ^mon, :process, _, :normal}, 10_000
      end

      assert ready_starts() == 0
      assert :ok = reserve_all(Enum.count(SubCore.Tickets.start_slots()))
      refute File.exists?(marker)
    after
      Enum.each(callers, &Process.exit(&1, :kill))
      :trace.session_destroy(trace)
      :sys.resume(supervisor)
    end

    assert {:ok, h} =
             Sub.spawn(fixture, ["exit", Path.join(dir, "replacement")],
               owner: parent,
               timeout: 20_000,
               env: %{"SUB_STARTUP_TOKEN" => "replacement"}
             )

    expected_exit = if match?({:win32, _}, :os.type()), do: {:windows_code, 42}, else: {:code, 42}
    assert {:ok, %Result{root_exit: ^expected_exit}} = Sub.wait(h, timeout: 10_000)
    assert :ok = Sub.forget(h)
    assert File.regular?(Path.join(dir, "replacement"))
    refute File.exists?(marker)
    refute_received {:unexpected_launch, _}
    assert ready_starts() == 0
  end

  def expiry(fixture, dir) do
    # This history starts at supervisor admission. Complete the one-time native
    # VM identity probe before placing the short deadline on the queued START.
    {:ok, _} = Sub.Transport.vm_identity(self())
    marker = Path.join(dir, "expired")
    parent = self()
    supervisor = Process.whereis(@supervisor)
    trace = :trace.session_create(:starts, self(), [])
    1 = :trace.process(trace, supervisor, true, [:receive])
    :ok = :sys.suspend(supervisor)

    _caller =
      spawn(fn ->
        result =
          Sub.spawn(fixture, ["hold", marker],
            timeout: 350,
            env: %{"SUB_STARTUP_TOKEN" => "expired"}
          )

        send(parent, {:expired_start, result})
      end)

    try do
      helper = await_ticket(supervisor)
      mon = Process.monitor(helper)
      assert ready_starts() == 1
      [{_, _, ^helper, %{start_deadline: deadline}}] = :ets.tab2list(@table)
      ref = :erlang.start_timer(deadline, self(), :expired, abs: true)
      assert_receive {:timeout, ^ref, :expired}, 10_000
      assert System.monotonic_time(:millisecond) >= deadline
      :sys.resume(supervisor)
      assert_receive {:DOWN, ^mon, :process, ^helper, :normal}, 5000
    after
      :trace.session_destroy(trace)
      :sys.resume(supervisor)
    end

    assert_receive {:expired_start, {:error, %Error{code: :timeout, retry: retry}}}, 5000
    assert retry in [:safe, :reconcile]
    refute File.exists?(marker)
    assert ready_starts() == 0
    assert :ok = reserve_all(Enum.count(SubCore.Tickets.start_slots()))
  end

  defp reserve_all(0), do: :ok
  defp reserve_all(n), do: Sub.Runtime.Namespace.with_start(fn _ -> reserve_all(n - 1) end)

  defp ready_starts do
    :ets.select_count(@table, [{{:_, :_, :_, :"$1"}, [{:is_map, :"$1"}], [true]}])
  end

  defp await_ticket(supervisor) do
    assert_receive {:trace, ^supervisor, :receive,
                    {:"$gen_call", {caller, _}, {:start_child, _}}},
                   10_000

    caller
  end
end

defmodule Sub.IsolatedArtifacts do
  import ExUnit.Assertions
  alias Sub.Transport.Artifacts
  alias SubCore.Contract.Error

  def direct_probe(fixture) do
    caller = self()
    handler = make_ref()
    events = [[:sub, :artifact, :verify], [:sub, :vm_identity, :probe]]
    :ok = :telemetry.attach_many(handler, events, &__MODULE__.trace/4, caller)

    try do
      assert {:error, _} = Artifacts.direct(self(), System.monotonic_time(:millisecond))
      {manifest, raw, decoded} = installed()
      path = helper(decoded)
      File.write!(manifest, "{}")
      assert {:error, _} = Artifacts.vm_identity(self())
      File.write!(manifest, raw)
      assert_receive {:verify, :artifact_integrity}

      {dead, ref} = spawn_monitor(fn -> :ok end)
      assert_receive {:DOWN, ^ref, :process, ^dead, :normal}, 5000

      assert catch_exit(Artifacts.direct(dead, System.monotonic_time(:millisecond) + 5000)) ==
               :shutdown

      # Both attempts must see the cold cache before either probe can finish.
      probes =
        for _ <- 1..2,
            do:
              Task.async(fn ->
                Artifacts.direct(self(), System.monotonic_time(:millisecond) + 10_000)
              end)

      for _ <- probes do
        assert_receive {:verify, :ok}, 5000
        assert_receive {:probe, _pid}, 5000
      end

      for task <- probes, do: send(task.pid, :probe_now)

      assert [{:ok, %{path: ^path}, identity}, {:ok, %{path: ^path}, identity}] =
               Task.await_many(probes, 10_000)

      for _ <- 1..2 do
        assert {:ok, h} =
                 Sub.spawn(fixture, ["noop"], stdin: :closed, stdout: :discard, stderr: :discard)

        assert {:ok, _} = Sub.wait(h)
        assert :ok = Sub.forget(h)
        assert_receive {:verify, :ok}
        refute_received {:probe, _}
        refute_received {:verify, _}
      end

      File.write!(manifest, "{}")
      assert {:error, %Error{code: :artifact_integrity}} = Sub.spawn(fixture, ["noop"])
      # Windows can still hold the image after forget. Exercise the same
      # helper size mismatch through the isolated manifest.
      entry = SubTest.NativeInstallation.entry(priv(), decoded)

      changed =
        SubTest.NativeInstallation.replace_entry(priv(), decoded, %{"size" => entry["size"] + 1})

      File.write!(manifest, JSON.encode!(changed))

      assert {:error, %Error{code: :artifact_integrity, detail: %{reason: :helper_size}}} =
               Sub.spawn(fixture, ["noop"])

      :ok
    after
      :telemetry.detach(handler)
    end
  end

  def trace([:sub, _, :probe], _, _, caller) do
    send(caller, {:probe, self()})

    receive do
      :probe_now -> :ok
    after
      10_000 -> flunk("cold probe barrier expired")
    end
  end

  def trace([:sub, _, action], _, data, caller),
    do: send(caller, {action, Map.get(data, :outcome, :ok)})

  def manifest do
    {manifest, original, current} = installed()
    assert {:ok, %{path: path, sha256: digest}} = Artifacts.verified()
    assert path == helper(current)
    assert digest == current["sha256"]
    assert {:ok, ^path} = Artifacts.executable()

    try do
      for {key, value} <- [
            {"schema", 999},
            {"target", "other-target"},
            {"product", "subd_ind"},
            {"variant", "unknown"},
            {"family_version", "99.0.0"},
            {"provenance", "untrusted"},
            {"protocol_major", 1},
            {"size", 0},
            {"size", 64 * 1024 * 1024 + 1},
            {"sha256", String.duplicate("0", 64)}
          ] do
        File.write!(manifest, JSON.encode!(Map.put(current, key, value)))

        assert {:error, %Error{code: :artifact_integrity, stage: :artifact}} =
                 Artifacts.verified()
      end

      for raw <- ["{", :binary.copy(" ", 8193)] do
        File.write!(manifest, raw)

        assert {:error, %Error{code: :artifact_integrity, stage: :artifact}} =
                 Artifacts.verified()
      end

      File.rm!(manifest)
      assert {:error, %Error{code: :artifact_missing, stage: :artifact}} = Artifacts.verified()
      File.mkdir!(manifest)

      try do
        assert {:error, %Error{code: :artifact_integrity, detail: %{reason: {:receipt, :type}}}} =
                 Artifacts.verified()
      after
        File.rmdir!(manifest)
      end

      {alternate, fake} = inert_artifact(current)

      try do
        File.write!(manifest, JSON.encode!(fake))

        File.write!(
          alternate,
          :binary.copy(<<0>>, SubTest.NativeInstallation.entry(priv(), fake)["size"])
        )

        assert {:error, %Error{code: :artifact_integrity, detail: %{reason: :helper_digest}}} =
                 Artifacts.verified()
      after
        File.rm(alternate)
      end
    after
      File.write!(manifest, original)
    end

    assert {:ok, %{path: ^path, sha256: ^digest}} = Artifacts.verified()
  end

  defp installed do
    manifest = Path.join(priv(), "installed-subd.json")
    raw = File.read!(manifest)
    {manifest, raw, JSON.decode!(raw)}
  end

  defp priv, do: to_string(:code.priv_dir(:sub))
  defp helper(receipt), do: SubTest.NativeInstallation.helper(priv(), receipt)

  defp inert_artifact(current) do
    {path, fake} = SubTest.NativeInstallation.inert(priv(), current)
    {path, fake}
  end

  def artifact_rejection(dir) do
    # Use the installed manifest (not a replacement transport or fake module).
    priv = :code.priv_dir(:sub) |> List.to_string()
    manifest = Path.join(priv, "installed-subd.json")
    raw = File.read!(manifest)
    path = SubTest.NativeInstallation.helper(priv, JSON.decode!(raw))
    true = File.regular?(path)

    try do
      bad = Map.put(JSON.decode!(raw), "sha256", String.duplicate("0", 64))
      File.write!(manifest, JSON.encode!(bad))
      {:error, %Error{code: :artifact_integrity}} = Sub.capabilities()
    after
      File.write!(manifest, raw)
    end

    {:ok, _} = Sub.capabilities()
    true = File.dir?(dir)
  end
end

defmodule Sub.IsolatedNamespace do
  import ExUnit.Assertions
  alias Sub.Contract.Handle
  alias Sub.Runtime.Namespace
  alias SubCore.Contract.Error
  @registry Sub.Runtime.Registry
  def restart do
    s = :sys.get_state(Sub.Runtime.Ledger)
    assert map_size(s.records) == 0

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
      SubTest.Signals.restart_child!(Sub.Runtime, old_pid)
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

  defp register(h, value) do
    assert {:ok, _} = Registry.register(@registry, Sub.Contract.Handle.key(h), value)
  end
end
