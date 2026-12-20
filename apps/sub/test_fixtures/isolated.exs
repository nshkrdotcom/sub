defmodule Sub.IsolatedAdmission do
  import ExUnit.Assertions
  alias Sub.Contract.{Error, Result}
  @supervisor Sub.Runtime.SessionSupervisor
  @table :sub_pending_starts

  def saturation(fixture, dir) do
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
      Enum.each(callers, &await_ticket(supervisor, &1))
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
      assert Enum.sort(callers) ==
               Enum.sort(for [pid] <- :ets.match(@table, {:_, :_, :"$1", :_}), do: pid)

      refs = Enum.map(callers, &Process.monitor/1)
      Enum.each(callers, &Process.exit(&1, :kill))

      for ref <- refs do
        assert_receive {:DOWN, ^ref, :process, _, :killed}, 10_000
      end

      replacement =
        spawn(fn ->
          result =
            Sub.spawn(fixture, ["exit", Path.join(dir, "replacement")],
              owner: parent,
              timeout: 20_000,
              env: %{"SUB_STARTUP_TOKEN" => "replacement"}
            )

          send(parent, {:replacement, result})
        end)

      await_ticket(supervisor, replacement)

      assert :ets.select_count(@table, [
               {{:_, :_, replacement, :"$1"}, [{:is_map, :"$1"}], [true]}
             ]) == 1

      assert :ets.info(@table, :size) <= 32
      assert ready_starts() == 1
      refute File.exists?(marker)
    after
      Enum.each(callers, &Process.exit(&1, :kill))
      :trace.session_destroy(trace)
      :sys.resume(supervisor)
    end

    assert_receive {:replacement, {:ok, h}}, 20_000
    expected_exit = if match?({:win32, _}, :os.type()), do: {:windows_code, 42}, else: {:code, 42}
    assert {:ok, %Result{root_exit: ^expected_exit}} = Sub.wait(h, timeout: 10_000)
    assert :ok = Sub.forget(h)
    assert File.regular?(Path.join(dir, "replacement"))
    refute File.exists?(marker)
    refute_received {:unexpected_launch, _}
    assert :ets.info(@table, :size) == 0
  end

  def expiry(fixture, dir) do
    marker = Path.join(dir, "expired")
    parent = self()
    supervisor = Process.whereis(@supervisor)
    trace = :trace.session_create(:starts, self(), [])
    1 = :trace.process(trace, supervisor, true, [:receive])
    :ok = :sys.suspend(supervisor)

    caller =
      spawn(fn ->
        result =
          Sub.spawn(fixture, ["hold", marker],
            timeout: 2000,
            env: %{"SUB_STARTUP_TOKEN" => "expired"}
          )

        send(parent, {:expired_start, result})
      end)

    try do
      await_ticket(supervisor, caller)
      assert ready_starts() == 1
      [{_, _, ^caller, %{start_deadline: deadline}}] = :ets.tab2list(@table)
      ref = :erlang.start_timer(deadline, self(), :expired, abs: true)
      assert_receive {:timeout, ^ref, :expired}, 10_000
      assert System.monotonic_time(:millisecond) >= deadline
    after
      :trace.session_destroy(trace)
      :sys.resume(supervisor)
    end

    assert_receive {:expired_start, {:error, %Error{code: :timeout, retry: :safe}}}, 5000
    refute File.exists?(marker)
    assert :ets.info(@table, :size) == 0
  end

  defp ready_starts do
    :ets.select_count(@table, [{{:_, :_, :_, :"$1"}, [{:is_map, :"$1"}], [true]}])
  end

  defp await_ticket(supervisor, caller) do
    assert_receive {:trace, ^supervisor, :receive,
                    {:"$gen_call", {^caller, _}, {:start_child, _}}},
                   10_000
  end
end

defmodule Sub.IsolatedArtifacts do
  import ExUnit.Assertions
  alias Sub.Contract.{Error, Result, Status}
  alias Sub.Runtime
  alias Sub.Transport.Artifacts
  alias Sub.Transport.Independent

  @windows match?({:win32, _}, :os.type())
  @suffix if(@windows, do: ".exe", else: "")

  def manifest() do
    {manifest, original, current} = installed()
    assert {:ok, %{path: path, sha256: digest}} = Artifacts.verified()
    assert path == helper(current)
    assert digest == current["sha256"]
    assert {:ok, ^path} = Artifacts.executable()

    try do
      for {key, value} <- [
            {"schema", 999},
            {"target", "other-target"},
            {"name", "subd-wrong" <> @suffix},
            {"package_version", "99.0.0"},
            {"provenance", "untrusted"},
            {"protocol_major", 2},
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
        assert {:error, %Error{code: :artifact_integrity, detail: %{reason: {:manifest, :type}}}} =
                 Artifacts.verified()
      after
        File.rmdir!(manifest)
      end

      {alternate, receipt, fake} = inert_artifact(current)

      try do
        File.write!(manifest, JSON.encode!(fake))
        File.write!(alternate, :binary.copy(<<0>>, fake["size"]))

        assert {:error, %Error{code: :artifact_integrity, detail: %{reason: :helper_digest}}} =
                 Artifacts.verified()
      after
        File.rm(receipt)
        File.rm(alternate)
      end
    after
      File.write!(manifest, original)
    end

    assert {:ok, %{path: ^path, sha256: ^digest}} = Artifacts.verified()
  end

  def obsolete() do
    {manifest, original, current} = installed()
    {obsolete, receipt, fake} = inert_artifact(current)
    anchor = synthetic_anchor(fake["sha256"])

    try do
      for raw <- [nil, JSON.encode!(fake), "{", JSON.encode!(Map.put(fake, "size", 1))] do
        if raw, do: File.write!(receipt, raw), else: File.rm(receipt)
        mismatch!(Independent.prepare(anchor, 5000), anchor)
        mismatch!(Independent.connect(anchor, false, 5000, self()), anchor)
        mismatch!(Independent.connect(anchor, true, 5000, self()), anchor)
        refute File.exists?(anchor.path)
        assert {:ok, %{sha256: digest}} = Artifacts.verified()
        assert digest == current["sha256"]
      end

      File.rm!(obsolete)
      mismatch!(Independent.connect(anchor, true, 5000, self()), anchor)
      assert File.read!(manifest) == original
    after
      File.rm(receipt)
      File.rm(obsolete)
    end
  end

  def live(fixture, ns, dir) do
    {manifest, original, current} = installed()
    {alternate, receipt, fake} = inert_artifact(current)
    id = fresh()
    root = Path.join(dir, "root")

    try do
      assert {:ok, anchor, raw} =
               Runtime.plan_independent(
                 ns,
                 fixture,
                 ["dialogue", root],
                 [
                   session_id: id,
                   cwd: dir,
                   env: %{"SUB_STARTUP_TOKEN" => hex(id)},
                   deadline_ms: 60_000,
                   drain_timeout_ms: 1000,
                   cancel_plan: [kill: 0],
                   output: %{bytes: 65_536, overflow: :block, retention_ms: 5000}
                 ],
                 fresh(),
                 15_000
               )

      assert {:ok, ^anchor} = Runtime.prepare_independent(anchor, timeout: 10_000)
      assert {:ok, h} = Runtime.connect_independent(anchor)

      try do
        assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: epoch}} =
                 Runtime.start_independent(h, raw)

        assert is_integer(pid) and pid > 0
        Sub.TestFixture.witness(root, pid, id, fixture)

        # A synthetic changed installation identity, never executed. Leave the
        # original helper and owner intact. Recreate the obsolete receipt that
        # previously made this owner selectable by a different active digest.
        old_receipt = Path.join([priv(), "native", "verified-#{anchor.artifact}.json"])
        previous = File.read(old_receipt)

        try do
          File.write!(old_receipt, original)
          File.write!(manifest, JSON.encode!(fake))
          mismatch!(Independent.prepare(anchor, 5000), anchor)
          mismatch!(Independent.connect(anchor, false, 5000, self()), anchor)
          mismatch!(Independent.connect(anchor, true, 5000, self()), anchor)
        after
          File.write!(manifest, original)

          case previous do
            {:ok, bytes} -> File.write!(old_receipt, bytes)
            {:error, :enoent} -> File.rm(old_receipt)
          end
        end

        assert {:ok,
                %Status{pid: ^pid, phase: :running, attachment_epoch: ^epoch, accepted_input: 0}} =
                 Sub.status(h)

        Sub.TestFixture.witness(root, pid, id, fixture)
      after
        assert {:ok, _} = Sub.kill(h)
        assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
        assert :ok = Sub.forget(h)
      end
    after
      File.write!(manifest, original)
      File.rm(receipt)
      File.rm(alternate)
    end
  end

  defp mismatch!(result, anchor) do
    assert {:error, %Error{code: :build_mismatch, stage: :recover, retry: :never} = error} =
             result

    assert error.session_id == anchor.handle.id
    assert error.operation_id == anchor.operation_id
    assert error.detail.namespace == anchor.handle.namespace
    assert error.detail.incarnation == anchor.handle.incarnation
  end

  defp installed do
    manifest = Path.join(priv(), "installed-native.json")
    raw = File.read!(manifest)
    {manifest, raw, JSON.decode!(raw)}
  end

  defp priv, do: to_string(:code.priv_dir(:sub))
  defp helper(manifest), do: Path.join([priv(), "native", manifest["name"]])
  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)

  defp inert_artifact(current) do
    bytes = "not a helper, test only: " <> hex(fresh())
    digest = hex(:crypto.hash(:sha256, bytes))
    name = "subd-#{current["package_version"]}-#{current["target"]}-#{digest}#{@suffix}"
    fake = Map.merge(current, %{"sha256" => digest, "size" => byte_size(bytes), "name" => name})
    path = helper(fake)
    receipt = Path.join([priv(), "native", "verified-#{digest}.json"])
    File.write!(path, bytes, [:binary, :exclusive])
    unless @windows, do: File.chmod!(path, 0o700)
    {path, receipt, fake}
  end

  defp synthetic_anchor(digest) do
    ns = fresh()
    path = Path.join(System.tmp_dir!(), hex(ns))
    refute File.exists?(path)

    %Sub.Contract.RecoveryAnchor{
      path: path,
      handle: %Sub.Contract.Handle{namespace: ns, id: fresh(), incarnation: fresh()},
      operation_id: fresh(),
      digest: hex(:crypto.hash(:sha256, "not admitted")),
      artifact: digest,
      bytes: 65_536,
      claim_ms: 1000
    }
  end

  def artifact_rejection(dir) do
    # Use the installed manifest (not a replacement transport or fake module).
    priv = :code.priv_dir(:sub) |> List.to_string()
    manifest = Path.join(priv, "installed-native.json")
    raw = File.read!(manifest)
    path = Path.join([priv, "native", JSON.decode!(raw)["name"]])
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
  alias Sub.Contract.{Error, Handle}
  alias Sub.Runtime.Namespace
  @registry Sub.Runtime.Registry
  def restart() do
    s = :sys.get_state(Namespace)
    assert map_size(s.slots) == 0 and map_size(s.independent) == 0
    assert :atomics.get(s.count, 1) == 0 and :atomics.get(s.independent_count, 1) == 0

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
      Sub.TestSignals.restart_namespace!(old_pid)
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
    assert {:ok, _} = Registry.register(@registry, {h.namespace, h.id}, value)
  end
end
