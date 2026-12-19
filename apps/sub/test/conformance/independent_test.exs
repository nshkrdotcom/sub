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
  use ExUnit.Case, async: false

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

  @tag timeout: 90_000
  test "lost local ledger refuses new clients but fresh VM recovers all original roots" do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    run_vm("lose_ledger", ns, dir)
    run_vm("recover_ledger", ns, dir)
  end

  @tag timeout: 120_000
  test "long-lived VM retires independent actors after owner, subscriber and connection loss" do
    ns = Sub.TestFixture.private_dir!()
    dir = Sub.TestFixture.private_dir!()
    run_vm("local_lifecycle", ns, dir)
  end

  defp run_vm(phase, ns, dir) do
    erl = System.find_executable("erl") || raise "erl missing"
    # Bootstrap only the installed Elixir distribution. Let the normal Mix
    # loader select this project's already compiled, signed test application.
    lib = :code.lib_dir(:elixir) |> to_string() |> Path.dirname()
    paths = Enum.flat_map(Path.wildcard(Path.join(lib, "*/ebin")), &["-pa", &1])
    priv = Path.expand(to_string(:code.priv_dir(:sub)))
    assert {:ok, %{path: helper, sha256: digest}} = Sub.Transport.Artifacts.verified()

    script = """
    [file, phase, ns, dir, fixture, priv, helper, digest] = System.argv()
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
            digest
          ],
        cd: @app,
        stderr_to_stdout: true
      )

    IO.write(output)
    assert status == 0, "#{phase} VM failed (#{status}): #{output}"
    IO.puts("#{phase} child VM exited with status #{status}")
  end
end
