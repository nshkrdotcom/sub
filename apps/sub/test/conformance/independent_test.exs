defmodule Sub.IndependentTest do
  use ExUnit.Case, async: true
  alias Sub.Contract.{Error, Handle, RecoveryAnchor}
  alias Sub.Core

  @h %Handle{namespace: <<1::128>>, id: <<2::128>>, incarnation: <<3::128>>}
  @op <<4::128>>
  @raw ~s({"test":true})
  @anchor %RecoveryAnchor{
    path: "/private/00000000000000000000000000000001",
    handle: @h,
    operation_id: @op,
    digest: Base.encode16(:crypto.hash(:sha256, @raw), case: :lower),
    artifact: String.duplicate("a", 64),
    bytes: 65536,
    claim_ms: 10000
  }

  defp new, do: Core.client(%{handle: @h, anchor: @anchor, lifetime: :independent})

  defp step(s, input, now \\ 0) do
    Core.client_step(s, input, %{
      now: now,
      op_id: @op,
      monitor_ref: nil,
      spec_digest: @anchor.digest
    })
  end

  defp cmd(s, op, id \\ :call), do: step(s, {:command, id, self(), op, 100})
  defp hex(b), do: Base.encode16(b, case: :lower)

  defp snapshot(epoch, phase \\ "prepared") do
    %{
      "namespace_id" => hex(@h.namespace),
      "session_id" => hex(@h.id),
      "incarnation" => hex(@h.incarnation),
      "attachment_epoch" => Integer.to_string(epoch),
      "freshness" => "authoritative",
      "attached" => true,
      "phase" => phase,
      "pid" => if(phase == "running", do: 42),
      "containment_actual" => if(phase == "running", do: "root"),
      "capabilities" => %{
        "platform" => "linux",
        "transport" => "local_socket",
        "containment_actual" => "root"
      },
      "final" => nil,
      "root_exit" => nil,
      "stop_reason" => nil,
      "startup_failure" => nil,
      "cleanup" => nil,
      "startup_operation" => if(phase == "prepared", do: nil, else: hex(@op)),
      "event_seq" => 0,
      "accepted_input" => "0",
      "written_input" => "0",
      "stdin_closed" => true,
      "stdin_close_requested" => false,
      "control_request" => "none",
      "streams" => %{},
      "retained_bytes" => 0
    }
  end

  defp connected(mode, epoch) do
    {s, _} = cmd(new(), {:independent_connect, mode})
    token = s.flight.token
    {s, _} = step(s, {:completed, token, {:ok, snapshot(epoch), epoch}, :connected})
    s
  end

  test "private policy requires finite explicit retention and leaves direct defaults alone" do
    ctx = %{id: @h.id, owner: self(), cwd: "/tmp", env: %{}, windows: false, transport: :port}

    assert {:ok, %{lifetime: :terminate_on_vm_exit, owner: owner}, _} =
             Core.validate("/bin/echo", [], [], ctx)

    assert owner == self()

    for {exe, opts} <- [
          {"relative", []},
          {"/bin/echo", [cwd: false]},
          {"/bin/echo", [cwd: "C:/tmp"]},
          {"/bin/echo", [cancel_plan: [terminate: 1, interrupt: 1, kill: 0]]},
          {"/bin/echo", [cancel_plan: [interrupt: 1, interrupt: 1, kill: 0]]}
        ] do
      assert {:error, %Error{stage: :validation}} = Core.validate(exe, [], opts, ctx)
    end

    win = %{ctx | cwd: "C:/tmp", windows: true}

    for path <- ["C:relative", "/tmp/x", "\\rooted", "\\\\server", "C:/run.cmd"] do
      assert {:error, _} = Core.validate(path, [], [], win)

      assert {:error, _} =
               Core.validate("script", [], [launcher: {:interpreter, path, [:executable]}], win)
    end

    assert {:ok, _, _} = Core.validate("\\\\server\\share\\run.exe", [], [], win)

    assert {:ok, %{owner: nil, owner_death: :detach}, _} =
             Core.validate("/bin/echo", [], [owner: nil, owner_death: :detach], ctx)

    assert {:error, %Error{code: :invalid_spec}} =
             Core.validate("/bin/echo", [], [deadline_ms: 1000, deadline_ms: 2000], ctx)

    assert {:error, %Error{code: :invalid_spec}} =
             Core.validate("/bin/echo", [], [lifetime: :independent], ctx)

    ctx = Map.put(ctx, :lifetime, :independent)
    assert {:error, _} = Core.validate("/bin/echo", [], [], ctx)

    opts = [
      session_id: @h.id,
      deadline_ms: 5000,
      drain_timeout_ms: 1000,
      output: %{bytes: 65536, overflow: :block, retention_ms: 4000}
    ]

    assert {:ok, %{lifetime: :independent, owner: nil, owner_death: :detach}, _} =
             Core.validate("/bin/echo", [], opts, ctx)

    for extra <- [
          [owner: self()],
          [owner: nil],
          [owner_death: :detach],
          [owner_death: :terminate],
          [transport: :port],
          [timeout: 1000],
          [unknown: true],
          [deadline_ms: 1000]
        ] do
      assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
               Core.validate("/bin/echo", [], opts ++ extra, ctx)
    end
  end

  test "private connections adopt the connection caller rather than a planning owner" do
    caller = self()

    for mode <- [:initial, :recover] do
      {s, effects} = cmd(new(), {:independent_connect, mode})
      assert %{pid: ^caller, token: token} = s.owner
      assert {:watch_owner, caller, token} in effects
    end
  end

  test "recovery never issues START, including a prepared snapshot" do
    s = connected(:recover, 4)
    assert s.connection.epoch == 4
    assert s.start_state == :disabled
    {s, effects} = cmd(s, {:independent_start, @raw})
    assert s.flight == nil

    assert [{:finish, :call, {:error, %Error{code: :outcome_unknown, operation_id: @op}}}] =
             effects

    {s, [{:io, _, {:request, _, :op_status, %{op_id: op}}, _}]} = cmd(s, :reconcile_start)
    assert op == hex(@op)

    {s, effects} =
      step(
        s,
        {:completed, s.flight.token, {:error, Error.new(:operation_expired, :op_status)},
         :connected}
      )

    assert s.start_state == :disabled
    assert [{:finish, :call, {:error, %Error{code: :outcome_unknown}}}] = effects
  end

  test "only observed explicit unaccepted busy restores START eligibility" do
    s = connected(:initial, 1)

    {s, [{:io, token, {:request, _, :start, {:encoded, payload}}, _}]} =
      cmd(s, {:independent_start, @raw})

    assert JSON.decode!(payload)["op_id"] == hex(@op)
    assert s.start_state == :uncertain
    busy = Error.new(:busy, :start, :safe, %{"reason" => "admission_busy_unaccepted"})
    {s, _} = step(s, {:completed, token, {:error, busy}, :connected})
    assert s.start_state == :ready

    {s, [{:io, token, {:request, _, :start, {:encoded, ^payload}}, _}]} =
      cmd(s, {:independent_start, @raw})

    {s, _} = step(s, {:expire, :call, :timeout}, 101)
    {s, _} = step(s, {:completed, token, {:error, busy}, :connected}, 102)
    assert s.start_state == :uncertain
    {s, effects} = cmd(s, {:independent_start, @raw}, :retry)
    assert s.flight == nil
    assert [{:finish, :retry, {:error, %Error{code: :outcome_unknown}}}] = effects
  end

  test "local reconnect conflict and expired reconnect leave live attachment unchanged" do
    s = connected(:recover, 4)
    gen = s.connection.generation
    {s, effects} = cmd(s, {:independent_connect, :recover})
    assert [{:finish, :call, {:error, %Error{code: :attachment_busy, retry: :safe}}}] = effects
    assert s.connection == %{generation: gen, epoch: 4}
    refute s.stopping?

    {s, effects} = step(s, {:command, :late, self(), {:independent_connect, :recover}, 10}, 11)
    assert [{:finish, :late, {:error, %Error{code: :timeout}}}] = effects
    assert s.connection == %{generation: gen, epoch: 4}
    refute s.stopping?

    {s, _} = cmd(s, :status, :pending)
    {s, []} = cmd(s, {:independent_connect, :recover}, :queued)
    {s, effects} = step(s, {:completed, s.flight.token, {:ok, snapshot(4), []}, :connected}, 101)

    assert [{:finish, :pending, {:error, pending}}, {:finish, :queued, {:error, queued}}] =
             effects

    session_id = @h.id

    assert %Error{code: :timeout, stage: :request, session_id: ^session_id, retry: :reconcile} =
             pending

    assert %Error{code: :timeout, stage: :request, session_id: ^session_id, retry: :safe} = queued
    assert s.connection == %{generation: gen, epoch: 4}
    refute s.stopping?
  end

  test "stale generation and epoch cannot update the replacement" do
    s = connected(:recover, 6)
    gen = s.connection.generation
    stale = %{"event_seq" => 0, "tag" => "snapshot", "snapshot" => snapshot(5, "running")}
    assert {^s, []} = step(s, {:event, gen - 1, 5, stale})
    assert {^s, []} = step(s, {:down, gen - 1})
    {s, effects} = step(s, {:event, gen, 5, stale})
    assert s.connection == nil
    assert {:close, gen} in effects
  end
end

# A separate real-process predicate, not another pure-client model test.
defmodule Sub.IndependentMutationTest do
  use ExUnit.Case, async: true
  @moduletag :requires_independent_placement

  setup do
    Sub.TestFixture.require_live_placement!()
  end

  @app Path.expand("../..", __DIR__)
  @fixture Path.join(@app, "test_fixtures/mutation_recovery.exs")

  @tag timeout: 90_000
  test "lost correlated CLOSE reply reconciles a pending write in a fresh VM" do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    run_vm("lose_close", ns, dir)
    run_vm("recover_close", ns, dir)
  end

  @tag timeout: 90_000
  test "lost correlated CANCEL reply reconciles the original root in a fresh VM" do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    run_vm("lose_cancel", ns, dir)
    run_vm("recover_cancel", ns, dir)
  end

  @tag timeout: 90_000
  test "stalled WRITE reply separates caller expiry, queued CANCEL and transport loss" do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    run_vm("stall_write", ns, dir)
  end

  for class <- ~w(ledger registry supervisor) do
    @tag timeout: 90_000
    test "#{class} loss fences local clients and a fresh VM recovers original roots" do
      ns = Sub.TestFixture.private_dir!()
      dir = Sub.TestFixture.private_dir!()
      run_vm("lose_" <> unquote(class), ns, dir)
      run_vm("recover_ledger", ns, dir)
    end
  end

  @tag timeout: 120_000
  test "long-lived VM retires independent actors after owner, subscriber and connection loss" do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    run_vm("local_lifecycle", ns, dir)
  end

  @tag timeout: 120_000
  test "hard VM death kills the direct root but preserves independent pressure and fences stale epoch" do
    for wave <- 1..2 do
      ns = Sub.TestFixture.private_dir!()
      dir = Sub.TestFixture.private_dir!()
      peer = wave == 2 and System.get_env("SUB_TEST_PEER_BUILD") == "1"
      task = Task.async(fn -> run_vm("lose_pressure", ns, dir, :terminated, peer) end)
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

      IO.inspect(
        %{
          vm_pid: cut.vm_pid,
          direct_pid: cut.direct_pid,
          independent_pid: cut.pid,
          exact_vm_exited: true,
          exact_direct_root_exited: true,
          independent_root_identity_preserved: true
        },
        label: "external VM and direct-root death witnesses"
      )

      if wave == 2 and not peer do
        for _ <- 1..2, do: :ok = Sub.TestRecords.rotate!(ns)
        assert os_identity!(cut.pid) == cut.root
      end

      recovery = Task.async(fn -> run_vm("recover_pressure", ns, dir, :normal, peer) end)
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

        IO.inspect(
          %{
            independent_pid: cut.pid,
            exact_root_exited: true,
            cancel_go_to_observed_exit_ms: elapsed
          },
          label: "external independent-root death witness"
        )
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
    Sub.TestMarker.expect!(
      Sub.TestFixture.path(),
      path,
      "ready\n",
      deadline - System.monotonic_time(:millisecond)
    )
  end

  defp os_identity!(pid) do
    assert {:ok, helper} = Sub.Transport.artifact()

    assert {:ok, raw} =
             Sub.NativeCommand.run(helper, ["vm-identity", Integer.to_string(pid)], 5000)

    String.trim(raw)
  end

  defp open_death_witness!(mode, pid) do
    port =
      Port.open({:spawn_executable, String.to_charlist(Sub.TestFixture.path())}, [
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

  defp run_vm(phase, ns, dir, outcome \\ :normal, peer \\ false) do
    erl = System.find_executable("erl") || raise "erl missing"
    # Bootstrap only the installed Elixir distribution. Let the normal Mix
    # loader select this project's already compiled, signed test application.
    lib = :code.lib_dir(:elixir) |> to_string() |> Path.dirname()
    paths = Enum.flat_map(Path.wildcard(Path.join(lib, "*/ebin")), &["-pa", &1])
    priv = Path.expand(to_string(:code.priv_dir(:sub)))
    assert {:ok, %{path: helper, sha256: digest}} = Sub.Transport.Artifacts.verified()

    script = """
    [file, phase, ns, dir, fixture, priv, helper, digest, peer] = System.argv()
    Mix.start()
    Mix.env(:test)

    Mix.Project.in_project(:sub, ".", fn _ ->
      # Programmatic Mix entry does not perform the CLI's config-loading step.
      Mix.Task.run("loadconfig")
      true = Application.get_env(:sub, :transport_reply_loss_test_hook)
      Mix.Task.run("app.start", ["--no-compile"])
      actual_priv = Path.expand(to_string(:code.priv_dir(:sub)))
      artifact = Sub.Transport.Artifacts.verified()
      IO.inspect(%{expected_priv: priv, actual_priv: actual_priv,
        app_path: Mix.Project.app_path(), artifact: artifact},
        label: "child VM application selection")
      ^priv = actual_priv
      {:ok, %{path: selected, sha256: ^digest}} = artifact
      ^helper = Path.expand(selected)
      true = Application.get_env(:sub, :transport_reply_loss_test_hook)
      if peer == "true" do
        root = Path.expand(Path.join(Mix.Project.build_path(),"sub-peer"))
        %{"sha256"=>sha}=JSON.decode!(File.read!(Path.join(root,"installed-native.json")))
        true = sha != digest
        namespace=Base.decode16!(Path.basename(ns),case: :lower)
        binding=%{priv: root, namespaces: [namespace], sha256: sha,protocol: {1,0},generation: 2,record: 3}
        Application.put_env(:sub,:independent_build,%{binding | sha256: String.duplicate("0",64)})
        {:error,%{code: :artifact_integrity}}=Sub.Transport.Artifacts.for_namespace(namespace)
        Application.put_env(:sub,:independent_build,binding)
        {:ok,%{sha256: ^sha}}=Sub.Transport.Artifacts.for_namespace(namespace)
        {:ok,%{sha256: ^digest}}=Sub.Transport.Artifacts.verified()
        IO.puts("SUB_PEER_BUILD " <> phase <> " owner=" <> sha <> " direct=" <> digest)
        if phase == "recover_pressure" do
          Code.require_file("test_fixtures/marker.exs")
          Code.require_file("test_fixtures/fixture.exs")
          Code.require_file("test_fixtures/records.exs")
          for _ <- 1..2, do: :ok = Sub.TestRecords.rotate!(ns)
        end
      end
      Code.require_file(file)
      Sub.TestMutationRecovery.run(phase, ns, dir, fixture)
    end)

    System.halt(0)
    """

    {output, status} =
      System.cmd(
        erl,
        ["-noshell", "+S", "2:2"] ++
          paths ++
          [
            "-s",
            "elixir",
            "start_cli",
            "-extra",
            "-e",
            script,
            "--",
            @fixture,
            phase,
            ns,
            dir,
            Path.expand(Sub.TestFixture.path()),
            priv,
            Path.expand(helper),
            digest,
            to_string(peer)
          ],
        cd: @app,
        stderr_to_stdout: true
      )

    IO.write(output)

    case outcome do
      :normal -> assert status == 0, "#{phase} VM failed (#{status}): #{output}"
      :terminated -> refute status == 0, "#{phase} VM exited normally instead of being killed"
    end

    IO.puts("#{phase} child VM exited with status #{status}")
    :ok
  end
end
