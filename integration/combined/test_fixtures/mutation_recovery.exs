defmodule SubInd.TestMutationRecovery do
  @moduledoc false
  import ExUnit.Assertions
  alias SubCore.Contract.{Error, ReadResult, Result, Status, WriteReceipt, WriteStatus}
  alias SubCore.Wire
  alias SubInd.Contract.Handle
  alias SubInd.{Runtime, Transport}
  alias SubInd.Runtime.Ledger, as: Namespace
  alias SubInd.Local.{Artifacts, Independent}
  import SubTest.Signals, only: [await: 3]

  def main do
    {:ok, _} = Application.ensure_all_started(:elixir)
    [phase, ns, dir, fixture, priv] = Enum.map(:init.get_plain_arguments(), &List.to_string/1)
    {:ok, _} = Application.ensure_all_started(:ex_unit)
    Application.put_env(:sub_ind_core, :transport_reply_loss_test_hook, true, persistent: true)
    {:ok, _} = Application.ensure_all_started(:sub)
    :ok = Runtime.ensure_started()
    {:ok, _} = Application.ensure_all_started(:sub)
    ^priv = Path.expand(to_string(:code.priv_dir(:sub)))
    entry = SubInd.Local.TestFixture.bind!(ns)
    {:ok, selected} = Artifacts.verified()
    assert selected.sha256 == entry.sha256
    run(phase, ns, dir, fixture)
    System.halt(0)
  catch
    kind, reason ->
      IO.puts(:stderr, Exception.format(kind, reason, __STACKTRACE__))
      System.halt(1)
  end

  @chunk 65_536
  @max_chunks 4
  @registry SubInd.Runtime.Registry

  # This module runs only in child test VMs. It is not a launcher or
  # a native test mode: all mutations go through the existing SubInd interface.
  def run("lose_start", ns, dir, fixture) do
    id = fresh()
    marker = Path.join(dir, "root")

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(
               ns,
               fixture,
               ["dialogue", marker],
               ledger_options(id, dir),
               fresh(),
               15_000
             )

    save(dir, "anchor", anchor)
    assert {:ok, ^anchor} = SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw)
    assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)
    {reply, _} = lose_reply(h, anchor, :start, fn -> SubInd.start(h, raw, timeout: 10_000) end)
    %{"pid" => pid, "startup_operation" => op} = reply.payload["result"]
    assert op == hex(anchor.operation_id)
    await_marker(marker, "#{pid} #{hex(id)}\n")
    save(dir, "cut", {pid, identity(pid)})
  end

  def run("recover_start", _ns, dir, _fixture) do
    anchor = load(dir, "anchor")
    {pid, root} = load(dir, "cut")
    assert {:ok, h} = SubInd.Local.TestFixture.recover(anchor)

    assert {:ok, %Status{pid: ^pid, attachment_epoch: 2, phase: :running}} =
             SubInd.reconcile_start(h)

    assert identity(pid) == root
    assert {:ok, _} = SubInd.kill(h)
    assert {:ok, %Result{cleanup: {:confirmed, _}}} = SubInd.wait(h, timeout: 10_000)
    assert :ok = SubInd.forget(h)
  end

  def run("lose_close", ns, dir, fixture) do
    id = fresh()
    marker = Path.join(dir, "root")

    opts = [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => hex(id)},
      deadline_ms: 45_000,
      drain_timeout_ms: 1000,
      cancel_plan: [kill: 0],
      output: %{bytes: 1_048_576, overflow: :block, retention_ms: 2000}
    ]

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(
               ns,
               fixture,
               ["gated_echo", marker],
               opts,
               fresh(),
               15_000
             )

    save(dir, "anchor", anchor)

    assert {:ok, ^anchor} =
             SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)

    assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
             Runtime.start_independent(h, raw)

    assert is_integer(pid) and pid > 0
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    root = identity(pid)
    await_marker(marker, "#{pid} #{hex(id)}\n")

    assert %Status{stdin_closed?: false, stdin_close_requested?: false, accepted_input: 0} =
             status(h)

    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    # Do not assume the kernel pipe capacity. Fill only a bounded amount,
    # requiring an observed accepted-but-not-completed write before CLOSE.
    writes = fill(h, [])
    accepted = length(writes) * @chunk
    accepted_wire = Integer.to_string(accepted)
    assert %Status{accepted_input: ^accepted, written_input: written} = status(h)
    assert written < accepted, "fixture did not establish pending input"

    {frame, reply_hash} =
      lose_reply(h, anchor, :close_stdin, fn -> SubInd.close_stdin(h, timeout: 3000) end)

    request = frame.request

    assert %{
             "stdin_close_requested" => true,
             "stdin_closed" => false,
             "accepted_input" => ^accepted_wire
           } = frame.payload["result"]

    assert identity(pid) == root
    refute File.exists?(marker <> ".read-go")

    save(dir, "cut", %{vm: vm, vm_pid: System.pid(), pid: pid, root: root, writes: writes})

    IO.puts([
      "CLOSE cut: ",
      inspect(
        Map.merge(facts(anchor, writes, vm, pid, root), %{
          request: request,
          epoch: 1,
          reply_sha256: reply_hash,
          accepted_input: accepted,
          written_before_close: written,
          stdin_close_requested: true,
          stdin_closed: false,
          caller_retry: :reconcile
        })
      )
    ])

    # run_vm observes the actual child VM exit before starting recovery.
  end

  def run("recover_close", _ns, dir, _fixture) do
    anchor = load(dir, "anchor")

    %{vm: original_vm, vm_pid: original_vm_pid, pid: pid, root: root, writes: writes} =
      load(dir, "cut")

    h = anchor.handle
    id = h.id
    inc = h.incarnation
    marker = Path.join(dir, "root")
    accepted = length(writes) * @chunk
    accepted_wire = Integer.to_string(accepted)
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    refute vm == original_vm
    refute System.pid() == original_vm_pid
    assert identity(pid) == root
    assert File.read!(marker) == "#{pid} #{hex(id)}\n"
    refute File.exists?(marker <> ".read-go")
    assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    assert %Status{
             id: ^id,
             incarnation: ^inc,
             pid: ^pid,
             phase: :running,
             attachment_epoch: 2,
             freshness: :authoritative,
             accepted_input: ^accepted,
             written_input: written,
             stdin_close_requested?: true,
             stdin_closed?: false,
             control_request: :none
           } = status(h)

    assert written < accepted

    assert {:ok, %Status{pid: ^pid, incarnation: ^inc, attachment_epoch: 2}} =
             Runtime.reconcile_start(h)

    # The original pending write remains reconcilable by its own ID. Exact
    # replay is legal even though the close barrier now rejects new input.
    {op, offset} = List.last(writes)

    assert {:ok, %WriteStatus{state: :accepted, input_offset: ^offset, accepted_bytes: @chunk}} =
             SubInd.write_status(h, op)

    assert {:ok, %WriteReceipt{op_id: ^op, input_offset: ^offset, accepted_bytes: @chunk}} =
             SubInd.write(h, data(offset), op_id: op, expected_offset: offset)

    assert {:error, %Error{code: :invalid_spec}} =
             SubInd.write(h, :binary.copy(<<0>>, @chunk), op_id: op, expected_offset: offset)

    assert {:error, %Error{code: :stdin_closed}} =
             SubInd.write(h, "extra", op_id: fresh(), expected_offset: accepted)

    for _ <- 1..2 do
      assert {:ok,
              %{
                "stdin_close_requested" => true,
                "stdin_closed" => false,
                "accepted_input" => ^accepted_wire
              }} = SubInd.close_stdin(h)
    end

    assert %Status{accepted_input: ^accepted, pid: ^pid, stdin_closed?: false} = status(h)
    File.write!(marker <> ".read-go", "", [:exclusive])

    for {op, offset} <- writes do
      assert {:ok,
              %WriteStatus{
                op_id: ^op,
                input_offset: ^offset,
                state: :written,
                accepted_bytes: @chunk,
                written_bytes: @chunk
              }} =
               SubInd.await_write(h, op, 5000)
    end

    assert {:ok,
            %Result{
              id: ^id,
              incarnation: ^inc,
              root_exit: exit,
              termination_reason: :natural,
              cleanup: {:confirmed, scope},
              output_complete?: true
            } = final} = SubInd.wait(h, timeout: 10_000)

    if match?({:win32, _}, :os.type()) do
      assert exit == {:windows_code, 42} and scope == :strong
    else
      assert exit == {:code, 42} and scope == :root
    end

    expected = IO.iodata_to_binary(Enum.map(writes, fn {_, offset} -> data(offset) end))

    for channel <- [:stdout, :stderr] do
      assert read_all(h, channel, 0, [], accepted) == expected
    end

    assert {:ok,
            %{
              "stdin_close_requested" => true,
              "stdin_closed" => true,
              "accepted_input" => ^accepted_wire
            }} = SubInd.close_stdin(h)

    assert %Status{
             pid: ^pid,
             attachment_epoch: 2,
             final: ^final,
             accepted_input: ^accepted,
             written_input: ^accepted,
             stdin_closed?: true,
             stdin_close_requested?: true,
             control_request: :none
           } = status(h)

    assert File.read!(marker) == "#{pid} #{hex(id)}\n"
    assert :ok = SubInd.forget(h)

    IO.puts([
      "CLOSE recovered: ",
      inspect(
        Map.merge(facts(anchor, writes, vm, pid, root), %{
          original_vm_pid: original_vm_pid,
          epoch: 2,
          accepted_input: accepted,
          written_before_release: written,
          written_input: accepted,
          stdout_bytes: accepted,
          stderr_bytes: accepted,
          each_stream_sha256: hash(expected),
          root_exit: exit,
          cleanup: scope,
          final_elapsed_ms: final.elapsed_ms
        })
      )
    ])
  end

  @grace_ms 12_000
  @dialogue_bytes 512

  def run("lose_cancel", ns, dir, fixture) do
    id = fresh()
    marker = Path.join(dir, "root")

    # Linux has a real graceful signal stage; Windows explicitly skips it.
    # Reuse the existing exec/ignored-signal pattern from native startup tests.
    {exe, args} =
      if windows?() do
        {fixture, ["dialogue_hold_after_eof", marker]}
      else
        {"/bin/sh",
         ["-c", "trap '' INT; exec \"$1\" dialogue_hold_after_eof \"$2\"", "sh", fixture, marker]}
      end

    opts = [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => hex(id)},
      deadline_ms: 45_000,
      drain_timeout_ms: 1000,
      cancel_plan: [interrupt: @grace_ms, kill: 0],
      # Only Windows exits before the fresh recovery VM starts.
      output: %{
        bytes: 65_536,
        overflow: :block,
        retention_ms: if(windows?(), do: 5000, else: 2000)
      }
    ]

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(ns, exe, args, opts, fresh(), 15_000)

    save(dir, "anchor", anchor)

    assert {:ok, ^anchor} =
             SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)

    assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
             Runtime.start_independent(h, raw)

    running_at = System.monotonic_time(:millisecond)
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    await_marker(marker, "#{pid} #{hex(id)}\n")
    root = identity(pid)
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    writes =
      for offset <- [0, 256] do
        op = fresh()

        assert {:ok, %WriteReceipt{op_id: ^op, input_offset: ^offset, accepted_bytes: 256}} =
                 SubInd.write(h, dialogue_data(offset), op_id: op, expected_offset: offset)

        assert {:ok, %WriteStatus{state: :written, written_bytes: 256}} =
                 SubInd.await_write(h, op, 5000)

        {op, offset}
      end

    await_marker(marker <> ".progress", "1\n2\n")
    assert {:ok, %{"stdin_close_requested" => true}} = SubInd.close_stdin(h)
    await_marker(marker <> ".eof", "#{pid}\n")

    assert %Status{
             phase: :running,
             control_request: :none,
             pid: ^pid,
             accepted_input: @dialogue_bytes,
             written_input: @dialogue_bytes,
             stdin_closed?: true,
             stdin_close_requested?: true
           } = status(h)

    before_cancel_ms = System.monotonic_time(:millisecond) - running_at

    {frame, reply_hash} =
      lose_reply(h, anchor, :cancel, fn -> SubInd.cancel(h, timeout: 3000) end)

    reply = frame.payload["result"]
    assert reply["namespace_id"] == hex(h.namespace)
    assert reply["startup_operation"] == hex(anchor.operation_id)
    inc = h.incarnation

    assert %Status{
             id: ^id,
             incarnation: ^inc,
             pid: ^pid,
             attachment_epoch: 1,
             freshness: :authoritative,
             control_request: :cancel,
             accepted_input: @dialogue_bytes,
             written_input: @dialogue_bytes,
             stdin_closed?: true,
             stdin_close_requested?: true
           } = cut = Status.from_wire(reply)

    assert cut.phase in [:finalizing, :finalized]

    unless windows?() do
      assert %Status{phase: :finalizing, root_exit: nil, final: nil} = cut
      assert identity(pid) == root
    end

    save(dir, "cut", %{
      vm: vm,
      vm_pid: System.pid(),
      pid: pid,
      root: root,
      writes: writes,
      before_cancel_ms: before_cancel_ms,
      status: cut
    })

    IO.puts([
      "CANCEL cut: ",
      inspect(
        Map.merge(facts(anchor, writes, vm, pid, root), %{
          request: frame.request,
          epoch: 1,
          reply_sha256: reply_hash,
          control_request: :cancel,
          caller_retry: :reconcile,
          phase: cut.phase,
          root_exit: cut.root_exit,
          cleanup: cut.cleanup,
          event_seq: cut.event_seq,
          accepted_input: cut.accepted_input,
          written_input: cut.written_input,
          final_observed: not is_nil(cut.final)
        })
      )
    ])
  end

  def run("recover_cancel", _ns, dir, _fixture) do
    anchor = load(dir, "anchor")

    %{
      vm: old_vm,
      vm_pid: old_vm_pid,
      pid: pid,
      root: root,
      writes: writes,
      status: cut,
      before_cancel_ms: before_cancel_ms
    } =
      load(dir, "cut")

    h = anchor.handle
    id = h.id
    inc = h.incarnation
    marker = Path.join(dir, "root")
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    refute vm == old_vm
    refute System.pid() == old_vm_pid
    assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    assert {:ok, %Status{pid: ^pid, incarnation: ^inc, attachment_epoch: 2}} =
             Runtime.reconcile_start(h)

    assert %Status{
             id: ^id,
             incarnation: ^inc,
             pid: ^pid,
             attachment_epoch: 2,
             freshness: :authoritative,
             control_request: :cancel,
             accepted_input: @dialogue_bytes,
             written_input: @dialogue_bytes,
             stdin_closed?: true,
             stdin_close_requested?: true
           } = recovered = status(h)

    assert recovered.event_seq >= cut.event_seq

    # On Linux, force must act on the still-live original root before the
    # original grace budget could expire. On Windows CANCEL already forces;
    # wait for the actual final before assessing idempotent replay there.
    before_force =
      if windows?() do
        assert {:ok, %Result{} = result} = SubInd.wait(h, timeout: 10_000)
        if cut.final, do: assert(result == cut.final)
        assert %Status{final: ^result, control_request: :cancel} = current = status(h)
        current
      else
        assert %Status{phase: :finalizing, root_exit: nil, final: nil} = recovered
        assert identity(pid) == root
        recovered
      end

    seq = before_force.event_seq

    for _ <- 1..2 do
      assert {:ok, %{"control_request" => "cancel", "event_seq" => ^seq, "pid" => ^pid}} =
               SubInd.cancel(h)
    end

    # A duplicate old token must not be reinterpreted as a new control effect.
    {op, _} = List.last(writes)
    assert {:error, %Error{code: :invalid_spec}} = SubInd.kill(h, op_id: op)
    assert %Status{control_request: :cancel, event_seq: ^seq} = status(h)
    assert {:ok, %{"control_request" => "kill", "pid" => ^pid}} = SubInd.kill(h)

    assert {:ok,
            %Result{
              id: ^id,
              incarnation: ^inc,
              termination_reason: :cancelled,
              cleanup: {:confirmed, scope},
              root_exit: exit,
              output_complete?: true
            } = final} =
             SubInd.wait(h, timeout: 10_000)

    if windows?() do
      assert exit == {:windows_code, 1} and scope == :strong
      assert final == before_force.final
    else
      assert exit == {:signal, 9, nil, false} and scope == :root
      # Native elapsed includes startup and dialogue. Subtract only the
      # interval witnessed running before CANCEL in the original VM.
      assert final.elapsed_ms - before_cancel_ms < @grace_ms,
             "force did not preempt the original grace"
    end

    for {op, offset} <- writes do
      assert {:ok,
              %WriteStatus{
                op_id: ^op,
                state: :written,
                input_offset: ^offset,
                accepted_bytes: 256,
                written_bytes: 256
              }} = SubInd.write_status(h, op)
    end

    expected = IO.iodata_to_binary(Enum.map(writes, fn {_, offset} -> dialogue_data(offset) end))

    for channel <- [:stdout, :stderr] do
      assert read_all(h, channel, 0, [], @dialogue_bytes) == expected
    end

    assert %Status{
             control_request: :kill,
             final: ^final,
             event_seq: final_seq,
             accepted_input: @dialogue_bytes,
             written_input: @dialogue_bytes
           } = status(h)

    assert {:ok, %{"control_request" => "kill", "event_seq" => ^final_seq}} = SubInd.cancel(h)
    assert {:ok, %{"control_request" => "kill", "event_seq" => ^final_seq}} = SubInd.kill(h)
    assert {:ok, ^final} = SubInd.wait(h)
    assert File.read!(marker) == "#{pid} #{hex(id)}\n"
    assert File.read!(marker <> ".progress") == "1\n2\n"
    assert File.read!(marker <> ".eof") == "#{pid}\n"
    refute File.exists?(marker <> ".release")
    assert :ok = SubInd.forget(h)

    IO.puts([
      "CANCEL recovered: ",
      inspect(
        Map.merge(facts(anchor, writes, vm, pid, root), %{
          original_vm_pid: old_vm_pid,
          epoch: 2,
          cut_seq: cut.event_seq,
          retry_seq: seq,
          final_seq: final_seq,
          control_request: :kill,
          root_exit: exit,
          cleanup: scope,
          final_elapsed_ms: final.elapsed_ms,
          accepted_input: @dialogue_bytes,
          written_input: @dialogue_bytes,
          stdout_bytes: @dialogue_bytes,
          stderr_bytes: @dialogue_bytes,
          each_stream_sha256: hash(expected),
          live_force: not windows?(),
          final_preserved: true
        })
      )
    ])
  end

  def run("stall_write", ns, dir, fixture) do
    id = fresh()
    marker = Path.join(dir, "root")
    op = fresh()
    data = dialogue_data(0)

    opts = [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => hex(id)},
      deadline_ms: 45_000,
      drain_timeout_ms: 1000,
      cancel_plan: [kill: 0],
      output: %{bytes: 65_536, overflow: :block, retention_ms: 2000}
    ]

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(
               ns,
               fixture,
               ["dialogue_hold_after_eof", marker],
               opts,
               fresh(),
               15_000
             )

    assert {:ok, ^anchor} =
             SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)

    assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
             Runtime.start_independent(h, raw)

    await_marker(marker, "#{pid} #{hex(id)}\n")
    root = identity(pid)
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    assert %Status{accepted_input: 0, control_request: :none} = status(h)
    assert {:ok, subscription} = SubInd.monitor(h)
    [{actor, {^h, _, ^anchor}}] = Registry.lookup(@registry, Handle.key(h))
    worker = :sys.get_state(actor).worker
    observer = self()
    adapter = if windows?(), do: :port, else: :socket
    handler = make_ref()

    assert :ok =
             :telemetry.attach(
               handler,
               [:sub_ind, :native, :failure],
               &__MODULE__.observe_failure/4,
               {observer, worker}
             )

    try do
      {frame, reply_hash} =
        lose_reply(
          h,
          anchor,
          :write,
          fn -> SubInd.write(h, data, op_id: op, expected_offset: 0, timeout: 10_000) end,
          {:takeover, op}
        )

      request = frame.request

      assert {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: 256}} =
               WriteReceipt.decode(frame.payload["result"], op)

      assert_receive {:native_failure, %{count: 1},
                      %{
                        stage: :transport,
                        outcome: :guardian_lost,
                        transport: ^adapter,
                        operation: :write,
                        lifetime: :independent
                      } = metadata, _},
                     5000

      assert map_size(metadata) == 5

      await(
        actor,
        fn ->
          if :sys.get_state(actor).idle_timer, do: {:ok, :idle}, else: false
        end,
        System.monotonic_time(:millisecond) + 5000
      )

      assert %{
               client: %{connection: nil, flight: nil, monitors: monitors},
               idle_timer: {stale_token, _}
             } = :sys.get_state(actor)

      assert Map.has_key?(monitors, subscription)

      # Reconcile the original authority rather than re-launching. The live
      # dialogue and original receipt prove that neither caller timeout nor
      # a queued CLOSE destroyed the accepted bytes or closed input.
      :persistent_term.erase({Transport, worker})
      assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)
      inc = h.incarnation

      assert [{^actor, {^h, _, ^anchor}}] =
               Registry.lookup(@registry, Handle.key(h))

      # Deliver the real previously armed idle token after native takeover.
      # The subsequent synchronous state read is a mailbox-order barrier.
      send(actor, {:retire_independent, stale_token})

      assert %{idle_timer: nil, client: %{connection: %{epoch: 3}, monitors: monitors}} =
               :sys.get_state(actor)

      assert Map.has_key?(monitors, subscription)

      assert %Status{
               id: ^id,
               incarnation: ^inc,
               pid: ^pid,
               phase: :running,
               freshness: :authoritative,
               attachment_epoch: 3,
               control_request: :none,
               accepted_input: 256,
               stdin_closed?: false,
               stdin_close_requested?: false
             } = status(h)

      assert identity(pid) == root
      assert {:ok, %Status{pid: ^pid, attachment_epoch: 3}} = Runtime.reconcile_start(h)

      assert {:ok,
              %WriteStatus{
                op_id: ^op,
                input_offset: 0,
                state: :written,
                accepted_bytes: 256,
                written_bytes: 256
              }} = SubInd.await_write(h, op, 5000)

      await_marker(marker <> ".progress", "1\n")

      assert {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: 256}} =
               SubInd.write(h, data, op_id: op, expected_offset: 0)

      assert %Status{accepted_input: 256, written_input: 256, control_request: :none} = status(h)

      # Complete the fixture's second, distinct exchange before intentional
      # cancellation. Cancelling a dialogue blocked in read_exact can close
      # its stdin first, racing a Rust UnexpectedEof diagnostic into stderr.
      # Real EOF plus the held-root witness avoids that race without relaxing
      # the no-duplicate-output predicate.
      second = fresh()
      second_data = dialogue_data(256)

      assert {:ok, %WriteReceipt{op_id: ^second, input_offset: 256, accepted_bytes: 256}} =
               SubInd.write(h, second_data, op_id: second, expected_offset: 256)

      assert {:ok, %WriteStatus{state: :written, written_bytes: 256}} =
               SubInd.await_write(h, second, 5000)

      await_marker(marker <> ".progress", "1\n2\n")
      assert {:ok, %{"stdin_close_requested" => true}} = SubInd.close_stdin(h)
      await_marker(marker <> ".eof", "#{pid}\n")

      assert %Status{
               phase: :running,
               pid: ^pid,
               accepted_input: @dialogue_bytes,
               written_input: @dialogue_bytes,
               stdin_closed?: true,
               control_request: :none
             } = status(h)

      assert identity(pid) == root

      assert {{:ok, %{"control_request" => "cancel"}}, retry_ms} =
               timed(fn -> SubInd.cancel(h, timeout: 10_000) end)

      assert {:ok,
              %Result{
                termination_reason: :cancelled,
                cleanup: {:confirmed, scope},
                root_exit: exit,
                output_complete?: true
              } = final} = SubInd.wait(h, timeout: 10_000)

      assert scope == if(windows?(), do: :strong, else: :root)
      assert exit == if(windows?(), do: {:windows_code, 1}, else: {:signal, 9, nil, false})
      expected = data <> second_data

      for channel <- [:stdout, :stderr] do
        assert read_all(h, channel, 0, [], @dialogue_bytes) == expected
      end

      assert File.read!(marker) == "#{pid} #{hex(id)}\n"
      assert File.read!(marker <> ".progress") == "1\n2\n"
      assert File.read!(marker <> ".eof") == "#{pid}\n"
      assert %Status{accepted_input: @dialogue_bytes, written_input: @dialogue_bytes} = status(h)
      assert {:ok, ^final} = SubInd.wait(h)
      assert :ok = SubInd.forget(h)

      IO.puts([
        "stalled WRITE and fenced connection: ",
        inspect(
          Map.merge(facts(anchor, [{op, 0}, {second, 256}], vm, pid, root), %{
            request: request,
            cut_epoch: 1,
            recovered_epoch: 3,
            reply_sha256: reply_hash,
            retry_cancel_ms: retry_ms,
            write_retry: :reconcile,
            queued_close_retry: :safe,
            transport_failure: metadata,
            accepted_input: @dialogue_bytes,
            written_input: @dialogue_bytes,
            each_stream_sha256: hash(expected),
            stale_idle_token_delivered_after_takeover: true,
            subscriber_preserved_across_recovery: true,
            actual_eof_before_cancel: true,
            root_exit: exit,
            cleanup: scope
          })
        )
      ])
    after
      :persistent_term.erase({Transport, worker})
      :telemetry.detach(handler)
    end
  end

  def run("lose_" <> class, ns, dir, fixture)
      when class in ~w(ledger coordinator registry supervisor) do
    assert {:ok, vm} = Sub.Transport.vm_identity(self())

    assert %{records: clients} = :sys.get_state(Namespace)
    assert map_size(clients) == 0
    data = dialogue_data(0)
    caller = self()

    # Exercise the full credit matrix at ledger loss. Each sibling failure
    # separately proves the interrupted client is fenced and recoverable.
    modes = if class == "ledger", do: [:attached, :detached, :blocked], else: [:blocked]

    records =
      for mode <- modes do
        ledger_client(mode, ns, dir, fixture, data, caller)
      end

    assert %{records: clients} = :sys.get_state(Namespace)
    assert map_size(clients) == length(modes)

    monitors =
      for %{actor: actor, worker: worker} <- records,
          p <- [actor, worker],
          do: {p, Process.monitor(p)}

    blocked = Enum.find(records, &(&1.mode == :blocked))
    old_namespace = Process.whereis(Namespace)
    old_registry = Process.whereis(@registry)
    old_supervisor = Process.whereis(SubInd.Runtime.SessionSupervisor)
    assert is_pid(old_namespace) and is_pid(old_registry) and is_pid(old_supervisor)

    # Keep the real CLOSE reply unread until the controller exits.
    {frame, reply_hash} =
      lose_reply(
        blocked.anchor.handle,
        blocked.anchor,
        :close_stdin,
        fn -> SubInd.close_stdin(blocked.anchor.handle, timeout: 10_000) end,
        :actor_exit
      )

    assert %{"stdin_close_requested" => true, "accepted_input" => "256"} =
             frame.payload["result"]

    # The same binary ID can be live in both products. Restarting Direct
    # must leave the blocked Independent client and its worker untouched.
    if class == "coordinator" do
      restart_direct(blocked, fixture, dir)
    end

    restart_runtime(class, old_namespace, old_registry, old_supervisor)

    assert Process.whereis(Namespace) != old_namespace == (class == "ledger")
    IO.puts("SUB_FAILURE_DOMAIN " <> class)

    if class == "ledger" do
      assert_rebuilt(records, clients, old_registry, old_supervisor)
    end

    for {pid, ref} <- monitors do
      assert_receive {:DOWN, ^ref, :process, ^pid, _}, 10_000
    end

    assert_retired(class, records, old_registry, old_supervisor)

    # Reconstructing Independent local rows never consumes Direct capacity.
    # Prove real public admission and confirmed retirement in this VM.
    direct_id = fresh()
    direct_marker = Path.join(dir, "direct")

    assert {:ok, direct} =
             Sub.spawn(fixture, ["dialogue", direct_marker], ledger_options(direct_id, dir))

    assert {:ok, %SubCore.Contract.Status{phase: :running, pid: direct_pid}} = Sub.status(direct)
    await_marker(direct_marker, "#{direct_pid} #{hex(direct_id)}\n")
    assert {:ok, ^direct} = Sub.lookup(direct_id)
    assert {:ok, _} = Sub.kill(direct)
    assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(direct, timeout: 10_000)
    assert :ok = Sub.forget(direct)
    assert SubInd.reconcile().outstanding == 0

    save(dir, "ledger", %{
      vm: vm,
      records: Enum.map(records, &Map.drop(&1, [:actor, :worker]))
    })

    report_restart(records, vm, class, frame, reply_hash)
  end

  def run("recover_ledger", _ns, dir, _fixture) do
    %{vm: old_vm, records: records} = load(dir, "ledger")
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    assert vm != old_vm

    assert %{records: clients} = :sys.get_state(Namespace)
    assert map_size(clients) == 0
    data = dialogue_data(0)

    for %{mode: mode, anchor: anchor, pid: pid, root: root, write: op} <- records do
      h = anchor.handle
      id = h.id
      inc = h.incarnation
      marker = Path.join(dir, Atom.to_string(mode))
      close_requested = mode == :blocked

      assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)

      assert %Status{
               id: ^id,
               incarnation: ^inc,
               pid: ^pid,
               phase: :running,
               freshness: :authoritative,
               attachment_epoch: 2,
               accepted_input: 256,
               written_input: 256,
               stdin_close_requested?: ^close_requested,
               control_request: :none
             } = status(h)

      assert identity(pid) == root
      assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
      assert {:ok, %Status{pid: ^pid, attachment_epoch: 2}} = Runtime.reconcile_start(h)

      assert {:ok,
              %WriteStatus{
                op_id: ^op,
                state: :written,
                input_offset: 0,
                accepted_bytes: 256,
                written_bytes: 256
              }} = SubInd.await_write(h, op, 5000)

      assert {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: 256}} =
               SubInd.write(h, data, op_id: op, expected_offset: 0)

      assert {:ok, %{"stdin_close_requested" => true}} = SubInd.close_stdin(h)
      File.write!(marker <> ".read-go", "go", [:exclusive])

      assert {:ok,
              %Result{
                termination_reason: :natural,
                root_exit: exit,
                cleanup: {:confirmed, scope},
                output_complete?: true
              } = final} =
               SubInd.wait(h, timeout: 10_000)

      assert exit == if(windows?(), do: {:windows_code, 42}, else: {:code, 42})
      assert scope == if(windows?(), do: :strong, else: :root)

      for channel <- [:stdout, :stderr], do: assert(read_all(h, channel, 0, [], 256) == data)

      assert %Status{final: ^final, accepted_input: 256, written_input: 256, stdin_closed?: true} =
               status(h)

      assert File.read!(marker) == "#{pid} #{hex(id)}\n"
      assert {:ok, ^final} = SubInd.wait(h)
      assert :ok = SubInd.forget(h)

      IO.puts([
        "local ledger fresh VM recovery: ",
        inspect(
          Map.merge(facts(anchor, [{op, 0}], vm, pid, root), %{
            local_state: mode,
            original_vm_identity_sha256: hash(old_vm),
            epoch: 2,
            close_requested_before_retry: close_requested,
            accepted_input: 256,
            written_input: 256,
            each_stream_sha256: hash(data),
            root_exit: exit,
            cleanup: scope
          })
        )
      ])
    end

    await(
      Process.whereis(Namespace),
      fn ->
        s = :sys.get_state(Namespace)

        if map_size(s.records) == 0,
          do: {:ok, :retired},
          else: false
      end,
      System.monotonic_time(:millisecond) + 10_000
    )

    IO.puts("fresh VM local actor/worker credits returned to zero")
  end

  def run("local_lifecycle", ns, dir, fixture) do
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    data = dialogue_data(0)
    await_local_empty()

    # Reuse one VM and one logical namespace across the four failure modes. Each root
    # stays gated while its local client disappears; recovery must attach
    # to that exact root, not re-START it or substitute native capacity.
    for {mode, wave} <-
          Enum.with_index(
            [:owner_and_subscriber, :disconnected_monitor, :actor_loss, :worker_loss],
            1
          ) do
      id = fresh()
      marker = Path.join(dir, "#{wave}-#{mode}")
      op = fresh()

      assert {:ok, anchor, raw} =
               SubInd.Local.TestFixture.plan(
                 ns,
                 fixture,
                 ["gated_echo", marker],
                 ledger_options(id, dir),
                 fresh(),
                 15_000
               )

      assert {:ok, ^anchor} =
               SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

      h = anchor.handle

      {owner, owner_down, {:ok, ^h}} =
        held_client(fn -> SubInd.Local.TestFixture.connect(anchor) end)

      assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
               Runtime.start_independent(h, raw)

      await_marker(marker, "#{pid} #{hex(id)}\n")
      root = identity(pid)

      assert {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: 256}} =
               SubInd.write(h, data, op_id: op, expected_offset: 0)

      assert {:ok, %WriteStatus{state: :written, written_bytes: 256}} =
               SubInd.await_write(h, op, 5000)

      [{actor, {^h, table, ^anchor}}] = Registry.lookup(@registry, Handle.key(h))
      worker = :sys.get_state(actor).worker
      actor_down = Process.monitor(actor)
      worker_down = Process.monitor(worker)

      {subscriber, subscriber_down, {:ok, subscription}} =
        held_client(fn -> SubInd.monitor(h) end)

      assert %{client: %{owner: %{pid: ^owner}, monitors: monitors}} = :sys.get_state(actor)
      assert Map.has_key?(monitors, subscription)

      parent = self()

      {reader, reader_down} =
        spawn_monitor(fn ->
          send(parent, {:parked_reader, self(), SubInd.read(h, :stdout, 0, timeout: 20_000)})
        end)

      await_local(actor, fn s ->
        map_size(s.client.waiting) == 1 and map_size(s.calls) == 1 and s.idle_timer == nil
      end)

      case mode do
        failure when failure in [:actor_loss, :worker_loss] ->
          lose_client(failure, actor, worker, reader, reader_down)

        :owner_and_subscriber ->
          release_monitored(
            actor,
            {owner, owner_down},
            {subscriber, subscriber_down},
            subscription,
            {reader, reader_down}
          )

        :disconnected_monitor ->
          disconnect_monitored(
            h,
            anchor,
            actor,
            {reader, reader_down},
            owner,
            subscriber,
            subscription
          )
      end

      assert_receive {:DOWN, ^actor_down, :process, ^actor, _}, 10_000
      assert_receive {:DOWN, ^worker_down, :process, ^worker, _}, 10_000
      :persistent_term.erase({Transport, worker})
      assert :ets.info(table) == :undefined
      await_local_empty()
      assert Registry.lookup(@registry, Handle.key(h)) == []
      assert identity(pid) == root

      if mode != :owner_and_subscriber do
        assert Process.alive?(owner)
        assert Process.alive?(subscriber)
        release_client(owner, owner_down)
        release_client(subscriber, subscriber_down)
      end

      recover_wave(anchor, {id, op, pid, root}, {mode, wave}, marker, data, vm)
    end
  end

  # One actual OS-VM cut with two live roots: direct must die, while the
  # independent authority retains both full streams and its pending input.
  def run("lose_pressure", ns, dir, fixture) do
    id = fresh()
    marker = Path.join(dir, "pressure")

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(
               ns,
               fixture,
               ["both_stream_pressure", marker],
               ledger_options(id, dir),
               fresh(),
               15_000
             )

    save(dir, "anchor", anchor)

    assert {:ok, ^anchor} =
             SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)

    assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
             Runtime.start_independent(h, raw)

    root = identity(pid)
    await_marker(marker, "#{pid} #{hex(id)}\n")
    await_marker(marker <> ".seeded", "#{pid} 32768\n")

    [{actor, {^h, _, ^anchor}}] = Registry.lookup(@registry, Handle.key(h))
    await_local(actor, &match?(%Status{retained_bytes: @chunk}, &1.client.snapshot))

    seeded = status(h)
    full_pressure!(seeded)
    File.write!(marker <> ".output-go", "", [:exclusive])
    await_pressure!(marker, pid)

    writes = fill(h, [])
    accepted = length(writes) * @chunk
    {op, offset} = List.last(writes)

    assert {:ok,
            %WriteStatus{
              op_id: ^op,
              input_offset: ^offset,
              accepted_bytes: @chunk,
              state: :accepted
            } = pending} = SubInd.write_status(h, op)

    # Recheck the pending receipt after a separate direct launch and its
    # positive workload marker below, while neither stream has read credit.
    assert %Status{accepted_input: ^accepted, written_input: written, pid: ^pid} =
             pressure = status(h)

    assert written < accepted
    full_pressure!(pressure)
    assert pressure.streams == seeded.streams
    await_pressure!(marker, pid)

    direct_id = fresh()
    direct_marker = Path.join(dir, "direct")

    assert {:ok, direct} =
             Sub.spawn(fixture, ["hold", direct_marker],
               session_id: direct_id,
               cwd: dir,
               env: %{"SUB_STARTUP_TOKEN" => hex(direct_id)},
               deadline_ms: 45_000,
               cancel_plan: [kill: 0]
             )

    assert {:ok, %SubCore.Contract.Status{phase: :running, pid: direct_pid}} = Sub.status(direct)
    assert direct_pid != pid
    await_marker(direct_marker, "#{direct_pid} #{hex(direct_id)}\n")
    direct_root = identity(direct_pid)
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    assert identity(pid) == root
    assert {:ok, ^pending} = SubInd.write_status(h, op)
    assert pressure.streams == status(h).streams
    assert {:ok, ^direct} = Sub.lookup(direct_id)
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    save(dir, "pressure-cut", %{
      vm: vm,
      vm_pid: String.to_integer(System.pid()),
      pid: pid,
      root: root,
      direct_pid: direct_pid,
      direct_root: direct_root,
      writes: writes,
      pending: pending,
      written: written,
      streams: pressure.streams
    })

    IO.puts([
      "pressure VM before external termination: ",
      inspect(
        Map.merge(facts(anchor, writes, vm, pid, root), %{
          epoch: 1,
          direct_pid: direct_pid,
          direct_identity_sha256: hash(direct_root),
          retained_bytes: pressure.retained_bytes,
          streams: pressure.streams,
          pending: pending,
          accepted_input: accepted,
          written_input: written,
          both_writers_attempted: true
        })
      )
    ])

    # Publish only after the cut record is complete. The parent must pin
    # the VM and direct root before terminating the VM, not send a message
    # that lets this child exit normally.
    File.write!(Path.join(dir, "cut-ready"), "ready\n", [:exclusive])

    receive do
    after
      15_000 -> flunk("external VM death witness did not arrive")
    end
  end

  def run("recover_pressure", _ns, dir, _fixture) do
    anchor = load(dir, "anchor")
    cut = load(dir, "pressure-cut")
    h = anchor.handle
    pid = cut.pid
    marker = Path.join(dir, "pressure")
    {op, offset} = List.last(cut.writes)
    accepted = length(cut.writes) * @chunk
    assert {:ok, vm} = Sub.Transport.vm_identity(self())
    refute vm == cut.vm
    assert identity(pid) == cut.root
    await_marker(marker, "#{pid} #{hex(h.id)}\n")
    await_pressure!(marker, pid)

    # Exercise the native epoch gate, not only the pure-client reducer.
    # Authenticate at epoch two and submit a CANCEL bearing the old epoch.
    # The peer must be retired without applying it. Normal recovery then
    # binds epoch three and proves the original root is still running.
    previous_flag = Process.flag(:trap_exit, true)

    try do
      assert {:ok, snapshot, %{epoch: 2} = conn} =
               Independent.connect(
                 anchor,
                 SubInd.Local.TestFixture.claim(true),
                 System.monotonic_time(:millisecond) + 10_000,
                 System.monotonic_time(:millisecond) + 10_000,
                 self()
               )

      try do
        before = Status.from_wire(snapshot)
        full_pressure!(before)
        assert before.pid == pid and before.streams == cut.streams
        assert before.control_request == :none and before.accepted_input == accepted
        request = conn.request + 1

        assert {:ok, frame} =
                 Wire.encode(
                   :cancel,
                   request,
                   1,
                   %{scope: "containment"},
                   :binary.copy(<<1>>, 48),
                   conn.subject
                 )

        deadline = System.monotonic_time(:millisecond) + 3000
        assert :ok = Transport.send_frame(conn, frame, deadline)
        stale_peer_retired!(conn, deadline)
      after
        Transport.close(conn)
      end
    after
      Process.flag(:trap_exit, previous_flag)
    end

    assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)

    assert %Status{
             pid: ^pid,
             attachment_epoch: 3,
             phase: :running,
             freshness: :authoritative,
             accepted_input: ^accepted,
             written_input: written,
             control_request: :none
           } = recovered = status(h)

    assert written == cut.written
    full_pressure!(recovered)
    assert recovered.streams == cut.streams
    assert {:ok, %Status{pid: ^pid, attachment_epoch: 3}} = Runtime.reconcile_start(h)
    assert {:ok, pending} = SubInd.write_status(h, op)
    assert pending == cut.pending
    assert identity(pid) == cut.root
    await_pressure!(marker, pid)

    # Repeat exactly the pending write; acceptance and stream cursors may
    # not move. No read or ACK relieves pressure before explicit CANCEL.
    assert {:ok, %WriteReceipt{op_id: ^op, input_offset: ^offset, accepted_bytes: @chunk}} =
             SubInd.write(h, data(offset), op_id: op, expected_offset: offset)

    assert {:ok, ^pending} = SubInd.write_status(h, op)
    assert %Status{accepted_input: ^accepted, control_request: :none} = status(h)
    File.write!(Path.join(dir, "cancel-ready"), "ready\n", [:exclusive])
    await_marker(Path.join(dir, "cancel-go"), "go\n")
    started = System.monotonic_time(:millisecond)
    assert {:ok, _} = SubInd.cancel(h)

    assert {:ok, %Result{termination_reason: :cancelled, cleanup: {:confirmed, scope}} = final} =
             SubInd.wait(h, timeout: 10_000)

    elapsed = System.monotonic_time(:millisecond) - started
    assert scope == if(windows?(), do: :strong, else: :root)
    refute is_nil(final.root_exit)
    assert {:ok, ^final} = SubInd.wait(h)

    assert {:ok,
            %WriteStatus{op_id: ^op, input_offset: ^offset, accepted_bytes: @chunk} = terminal} =
             SubInd.write_status(h, op)

    assert terminal.state in [:partial, :unknown]
    assert terminal.written_bytes in pending.written_bytes..@chunk
    assert %Status{accepted_input: ^accepted, final: ^final} = status(h)
    assert File.read!(marker) == "#{pid} #{hex(h.id)}\n"
    await_pressure!(marker, pid)
    assert :ok = SubInd.forget(h)
    await_local_empty()

    IO.puts([
      "pressure recovery after external VM death: ",
      inspect(
        Map.merge(facts(anchor, cut.writes, vm, pid, cut.root), %{
          original_vm_identity_sha256: hash(cut.vm),
          stale_request_epoch: 1,
          rejected_peer_epoch: 2,
          recovered_epoch: 3,
          retained_bytes_before_cancel: recovered.retained_bytes,
          accepted_input: accepted,
          written_before_cancel: written,
          pending: pending,
          terminal: terminal,
          cancel_to_confirmed_final_ms: elapsed,
          cleanup: scope,
          root_exit: final.root_exit
        })
      )
    ])
  end

  defp ledger_client(mode, ns, dir, fixture, data, caller) do
    id = fresh()
    marker = Path.join(dir, Atom.to_string(mode))
    op = fresh()

    assert {:ok, anchor, raw} =
             SubInd.Local.TestFixture.plan(
               ns,
               fixture,
               ["gated_echo", marker],
               ledger_options(id, dir),
               fresh(),
               15_000
             )

    assert {:ok, ^anchor} =
             SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

    {owner, owner_ref, {:ok, h}} =
      if mode == :detached do
        held_client(fn -> SubInd.Local.TestFixture.connect(anchor) end)
      else
        {self(), nil, SubInd.Local.TestFixture.connect(anchor)}
      end

    assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
             Runtime.start_independent(h, raw)

    await_marker(marker, "#{pid} #{hex(id)}\n")
    root = identity(pid)

    assert {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: 256}} =
             SubInd.write(h, data, op_id: op, expected_offset: 0)

    assert {:ok, %WriteStatus{state: :written, written_bytes: 256}} =
             SubInd.await_write(h, op, 5000)

    [{actor, {^h, _, ^anchor}}] = Registry.lookup(@registry, Handle.key(h))
    worker = :sys.get_state(actor).worker

    if mode == :detached do
      # Detach the local owner but keep a real subscriber, so this is
      # a detached live client, not an already retired record.
      assert {:ok, ref} = SubInd.monitor(h)
      release_client(owner, owner_ref)
      await_local(actor, &is_nil(&1.client.owner))

      assert %{client: %{owner: nil, connection: %{epoch: 1}, monitors: monitors}} =
               :sys.get_state(actor)

      assert Map.has_key?(monitors, ref)
    else
      assert %{client: %{owner: %{pid: ^caller}, connection: %{epoch: 1}}} =
               :sys.get_state(actor)
    end

    %{
      mode: mode,
      anchor: anchor,
      pid: pid,
      root: root,
      write: op,
      actor: actor,
      worker: worker
    }
  end

  defp restart_direct(blocked, fixture, dir) do
    id = blocked.anchor.handle.id

    assert {:ok, d} =
             Sub.spawn(
               fixture,
               ["dialogue", Path.join(dir, "same-id")],
               ledger_options(id, dir)
             )

    assert {:ok, ^d} = Sub.lookup(id)
    assert {:ok, _} = Sub.kill(d)
    assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(d, timeout: 10_000)
    assert :ok = Sub.forget(d)
    SubTest.Signals.restart_child!(Sub.Runtime, Process.whereis(Sub.Runtime.Namespace))
    assert Process.alive?(blocked.actor) and Process.alive?(blocked.worker)
    assert identity(blocked.pid) == blocked.root
  end

  defp restart_runtime(class, old_namespace, old_registry, old_supervisor) do
    failed =
      case class do
        "ledger" -> old_namespace
        "coordinator" -> Process.whereis(SubInd.Runtime.Namespace)
        "registry" -> old_registry
        "supervisor" -> old_supervisor
      end

    # This crash is the stimulus. Limit capture to the isolated VM.
    if class == "registry" do
      {_, log} =
        ExUnit.CaptureLog.with_log(fn ->
          SubTest.Signals.restart_child!(SubInd.Runtime, failed)
        end)

      if SubInd.Local.TestFixture.evidence?(), do: IO.write(log)
    else
      SubTest.Signals.restart_child!(SubInd.Runtime, failed)
    end
  end

  defp assert_rebuilt(records, clients, old_registry, old_supervisor) do
    assert Process.whereis(@registry) == old_registry
    assert Process.whereis(SubInd.Runtime.SessionSupervisor) == old_supervisor
    assert %{records: ^clients} = :sys.get_state(Namespace)
    assert %{outstanding: 3, remaining: 61, fenced?: false} = SubInd.reconcile()

    for record <- records do
      assert Process.alive?(record.actor) and Process.alive?(record.worker)
      assert identity(record.pid) == record.root

      unless record.mode == :blocked do
        assert {:ok, %Status{attachment_epoch: 1, freshness: :authoritative}} =
                 SubInd.status(record.anchor.handle)
      end
    end

    # The restart itself preserves both local owners and real progress.
    # End those owners explicitly for the subsequent fresh-VM takeover cut.
    for record <- records, do: Process.exit(record.actor, :kill)
  end

  defp assert_retired(class, records, old_registry, old_supervisor) do
    registry = Process.whereis(@registry)
    supervisor = Process.whereis(SubInd.Runtime.SessionSupervisor)
    assert is_pid(registry) and is_pid(supervisor)
    assert registry != old_registry == (class != "ledger")
    assert supervisor != old_supervisor == (class != "ledger")
    await_local_empty()
    assert %{records: remaining} = :sys.get_state(Namespace)
    assert remaining == %{}
    assert %{outstanding: 0, remaining: 64, fenced?: false} = SubInd.reconcile()

    for record <- records do
      h = record.anchor.handle
      assert Registry.lookup(@registry, Handle.key(h)) == []
      assert {:error, %Error{code: :not_found}} = SubInd.status(h)

      assert Registry.lookup(@registry, Handle.key(h)) == []
      assert identity(record.pid) == record.root
    end
  end

  defp disconnect_monitored(
         h,
         anchor,
         actor,
         {reader, reader_down},
         owner,
         subscriber,
         subscription
       ) do
    # Use a real accepted CLOSE and its unread reply to lose only the
    # connection. A live owner and subscriber cannot retain a stale
    # disconnected local actor forever.
    {frame, _} =
      lose_reply(
        h,
        anchor,
        :close_stdin,
        fn -> SubInd.close_stdin(h, timeout: 10_000) end,
        :takeover
      )

    assert %{"stdin_close_requested" => true, "accepted_input" => "256"} =
             frame.payload["result"]

    assert_receive {:parked_reader, ^reader,
                    {:error, %Error{code: :unreachable, stage: :transport, retry: :reconcile}}},
                   10_000

    assert_receive {:DOWN, ^reader_down, :process, ^reader, :normal}, 5000

    await_local(actor, fn s ->
      s.client.connection == nil and match?(%{pid: ^owner}, s.client.owner) and
        Map.has_key?(s.client.monitors, subscription) and
        map_size(s.client.waiting) == 0 and map_size(s.calls) == 0 and
        match?({_, _}, s.idle_timer)
    end)

    assert Process.alive?(owner) and Process.alive?(subscriber)
  end

  defp release_monitored(
         actor,
         {owner, owner_down},
         {subscriber, subscriber_down},
         subscription,
         {reader, reader_down}
       ) do
    release_client(owner, owner_down)

    await_local(actor, fn s ->
      s.client.owner == nil and Map.has_key?(s.client.monitors, subscription) and
        map_size(s.client.waiting) == 1 and s.idle_timer == nil
    end)

    release_client(subscriber, subscriber_down)

    await_local(actor, fn s ->
      s.client.owner == nil and map_size(s.client.monitors) == 0 and
        map_size(s.client.waiting) == 1 and s.idle_timer == nil
    end)

    Process.exit(reader, :kill)
    assert_receive {:DOWN, ^reader_down, :process, ^reader, :killed}, 5000
    refute_receive {:parked_reader, ^reader, _}, 0
  end

  defp recover_wave(anchor, {id, op, pid, root}, {mode, wave}, marker, data, vm) do
    h = anchor.handle
    assert {:ok, ^h} = SubInd.Local.TestFixture.recover(anchor)
    close_requested = mode == :disconnected_monitor
    epoch = if close_requested, do: 3, else: 2

    assert %Status{
             phase: :running,
             pid: ^pid,
             attachment_epoch: ^epoch,
             accepted_input: 256,
             written_input: 256,
             stdin_close_requested?: ^close_requested,
             control_request: :none
           } = status(h)

    assert identity(pid) == root
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    assert {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: 256}} =
             SubInd.write(h, data, op_id: op, expected_offset: 0)

    assert {:ok, %{"stdin_close_requested" => true}} = SubInd.close_stdin(h)
    File.write!(marker <> ".read-go", "go", [:exclusive])

    assert {:ok,
            %Result{
              termination_reason: :natural,
              cleanup: {:confirmed, scope},
              root_exit: exit,
              output_complete?: true
            } = final} = SubInd.wait(h, timeout: 10_000)

    assert scope == if(windows?(), do: :strong, else: :root)
    assert exit == if(windows?(), do: {:windows_code, 42}, else: {:code, 42})

    for channel <- [:stdout, :stderr], do: assert(read_all(h, channel, 0, [], 256) == data)
    assert {:ok, ^final} = SubInd.wait(h)
    assert :ok = SubInd.forget(h)
    await_local_empty()

    IO.puts([
      "local lifecycle wave: ",
      inspect(
        Map.merge(facts(anchor, [{op, 0}], vm, pid, root), %{
          wave: wave,
          mode: mode,
          actor_worker_and_table_retired: true,
          parked_reader_outcome: mode,
          credits_after_retirement: 0,
          recovered_epoch: epoch,
          close_requested_before_retry: close_requested,
          each_stream_sha256: hash(data),
          cleanup: scope,
          root_exit: exit,
          credits_after_forget: 0
        })
      )
    ])
  end

  defp report_restart(records, vm, class, frame, reply_hash) do
    for record <- records do
      IO.puts([
        "local ledger restart and owner retirement: ",
        inspect(
          Map.merge(facts(record.anchor, [{record.write, 0}], vm, record.pid, record.root), %{
            local_state: record.mode,
            epoch: 1,
            actor_and_worker_down: true,
            local_outstanding: 0,
            ledger_reconstructed?: class == "ledger",
            direct_admission: :ok,
            blocked_request: if(record.mode == :blocked, do: frame.request),
            blocked_reply_sha256: if(record.mode == :blocked, do: reply_hash)
          })
        )
      ])
    end
  end

  defp lose_client(failure, actor, worker, reader, reader_down) do
    assert Process.exit(if(failure == :actor_loss, do: actor, else: worker), :kill)
    assert_receive {:parked_reader, ^reader, {:error, %Error{}}}, 5000
    assert_receive {:DOWN, ^reader_down, :process, ^reader, :normal}, 5000
  end

  defp full_pressure!(%Status{phase: :running, retained_bytes: @chunk, streams: streams}) do
    for channel <- ["stdout", "stderr"] do
      assert %{
               "earliest" => "0",
               "next" => "32768",
               "retained_end" => "32768",
               "ack" => "0",
               "closed" => false
             } = streams[channel]
    end
  end

  defp await_pressure!(marker, pid) do
    for channel <- ["stdout", "stderr"] do
      await_marker(marker <> ".#{channel}-attempt", "#{pid} 2097152\n")
      refute File.exists?(marker <> ".#{channel}-complete")
    end
  end

  defp stale_peer_retired!(conn, deadline) do
    case Transport.receive_frame(conn, deadline) do
      {:ok, bytes} ->
        assert {:ok, %{kind: :event, request: 0, epoch: 2}} = Wire.decode(bytes)
        assert :ok = Transport.rearm(conn)
        stale_peer_retired!(conn, deadline)

      {:error, reason} when reason in [:closed, :stdout_eof] or is_integer(reason) ->
        :ok

      other ->
        flunk("stale native epoch did not retire the peer: #{inspect(other)}")
    end
  end

  defp held_client(fun) do
    parent = self()

    {pid, ref} =
      spawn_monitor(fn ->
        send(parent, {self(), fun.()})

        receive do
          :release -> :ok
        after
          30_000 -> exit(:hold_timeout)
        end
      end)

    assert_receive {^pid, result}, 10_000
    {pid, ref, result}
  end

  defp release_client(pid, ref) do
    send(pid, :release)
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 5000
  end

  defp await_local(actor, predicate) do
    await(
      actor,
      fn ->
        state = :sys.get_state(actor)
        if predicate.(state), do: {:ok, :observed}, else: false
      end,
      System.monotonic_time(:millisecond) + 5000
    )
  end

  defp await_local_empty do
    await(
      Process.whereis(Namespace),
      fn ->
        state = :sys.get_state(Namespace)

        if map_size(state.records) == 0,
          do: {:ok, :retired},
          else: false
      end,
      System.monotonic_time(:millisecond) + 10_000
    )
  end

  def observe_failure(_event, measurements, metadata, {observer, worker}) do
    if self() == worker do
      send(
        observer,
        {:native_failure, measurements, metadata, System.monotonic_time(:millisecond)}
      )
    end
  end

  defp timed(fun) do
    started = System.monotonic_time(:millisecond)
    result = fun.()
    {result, System.monotonic_time(:millisecond) - started}
  end

  defp ledger_options(id, dir) do
    [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => hex(id)},
      deadline_ms: 45_000,
      drain_timeout_ms: 1000,
      cancel_plan: [kill: 0],
      output: %{bytes: 65_536, overflow: :block, retention_ms: 2000}
    ]
  end

  defp windows?, do: match?({:win32, _}, :os.type())
  defp dialogue_data(offset), do: :binary.copy(<<div(offset, 256) + 1, 255, 13, 10>>, 64)

  # Shared receiver-side cut: only an actual correlated native success reply
  # is parked; the normal transport still consumes any preceding event.
  defp lose_reply(h, anchor, kind, command, hold \\ :vm_exit) do
    id = h.id
    [{actor, {^h, _, ^anchor}}] = Registry.lookup(@registry, Handle.key(h))
    worker = :sys.get_state(actor).worker
    observer = self()

    :persistent_term.put({Transport, worker}, fn conn, request_kind, deadline ->
      if request_kind == kind do
        park_reply(conn, observer, actor, deadline)
      end
    end)

    caller = Task.async(command)

    assert_receive {:mutation_reply, ^worker, port,
                    %{kind: :reply, request: request, epoch: 1, payload: %{"status" => "ok"}} =
                      frame, reply_hash},
                   3000

    assert request > 0

    operation =
      case hold do
        {:takeover, op} -> op
        _ -> nil
      end

    SubTest.Signals.expire_call!(actor, caller.pid)

    {code, expected_op} =
      if kind == :start, do: {:outcome_unknown, anchor.operation_id}, else: {:timeout, operation}

    assert {:error,
            %Error{code: ^code, retry: :reconcile, operation_id: ^expected_op, session_id: ^id}} =
             Task.await(caller, 5000)

    assert Process.alive?(actor)
    assert Process.alive?(worker)
    assert {^frame, bytes} = matching_reply(worker, request, 1, port)
    assert hash(bytes) == reply_hash

    if operation do
      queued = Task.async(fn -> SubInd.close_stdin(h, timeout: 10_000) end)
      await_local(actor, fn s -> Enum.any?(s.client.queue, &(&1.caller == queued.pid)) end)
      SubTest.Signals.expire_call!(actor, queued.pid)
      assert {:error, %Error{code: :timeout, retry: :safe}} = Task.await(queued, 5000)
    end

    if hold == :takeover or operation != nil do
      :persistent_term.erase({Transport, worker})
      send(worker, :discard_reply)
      previous = Process.flag(:trap_exit, true)

      try do
        assert {:ok, _, %{epoch: 2} = replacement} =
                 Independent.connect(
                   anchor,
                   SubInd.Local.TestFixture.claim(true),
                   System.monotonic_time(:millisecond) + 10_000,
                   System.monotonic_time(:millisecond) + 10_000,
                   self()
                 )

        Transport.close(replacement)
      after
        Process.flag(:trap_exit, previous)
      end
    end

    {frame, reply_hash}
  end

  defp park_reply(conn, observer, actor, deadline) do
    case queued_reply(conn) do
      :event ->
        :ok

      {frame, bytes} ->
        send(observer, {:mutation_reply, self(), conn.port, frame, hash(bytes)})

        receive do
          {:EXIT, ^actor, _} ->
            exit(:shutdown)

          :discard_reply ->
            # Consume the exact accepted frame, leaving normal transport
            # code to observe loss of the socket or relay on takeover.
            assert {:ok, ^bytes} = Transport.receive_frame(conn, deadline)
            assert :ok = Transport.rearm(conn)
        after
          15_000 -> flunk("reply-loss barrier expired")
        end
    end
  end

  defp fill(h, writes) do
    offset = length(writes) * @chunk
    assert length(writes) < @max_chunks, "fixture could not fill the stdin pipe within bound"
    op = fresh()

    assert {:ok, %WriteReceipt{op_id: ^op, input_offset: ^offset, accepted_bytes: @chunk}} =
             SubInd.write(h, data(offset), op_id: op, expected_offset: offset)

    writes = writes ++ [{op, offset}]

    case SubInd.await_write(h, op, 300) do
      {:ok, %WriteStatus{state: :written}} ->
        fill(h, writes)

      {:error, %Error{code: :timeout}} ->
        assert {:ok, %WriteStatus{state: :accepted}} = SubInd.write_status(h, op)
        writes

      other ->
        flunk("unexpected write result: #{inspect(other)}")
    end
  end

  defp queued_reply(conn) do
    deadline = System.monotonic_time(:millisecond) + 2500

    worker = self()
    # Trace from a separate process so the data stays in the worker mailbox.
    Task.async(fn ->
      await(
        worker,
        fn ->
          queued_frame(worker, conn)
        end,
        deadline
      )
    end)
    |> Task.await()
  end

  defp queued_frame(worker, conn) do
    case matching_reply(worker, conn.request, conn.epoch, conn.port) do
      nil -> false
      reply -> {:ok, reply}
    end
  end

  defp matching_reply(worker, request, epoch, port) do
    {:messages, messages} = Process.info(worker, :messages)

    # Inspect the first queued data frame, without consuming or rearming it.
    # In particular, do not wait for a reply behind an unsolicited event on
    # an active-once socket, or skip a preceding frame on a relay port.
    bytes =
      Enum.find_value(messages, fn
        {^port, {:data, bytes}} when is_port(port) -> bytes
        {:tcp, ^port, bytes} -> bytes
        {:ssl, ^port, bytes} -> bytes
        _ -> nil
      end)

    if is_binary(bytes) do
      case Wire.decode(bytes) do
        {:ok, %{kind: :reply, request: ^request, epoch: ^epoch} = frame} -> {frame, bytes}
        {:ok, %{kind: :event, request: 0, epoch: ^epoch}} -> :event
        {:ok, %{kind: :data_offer, request: ^request, epoch: ^epoch}} -> :event
        other -> flunk("unexpected frame before mutation reply: #{inspect(other)}")
      end
    end
  end

  defp await_marker(path, expected) do
    fixture =
      Path.join([
        to_string(:code.priv_dir(:sub)),
        "test-fixtures",
        if(windows?(), do: "startup_fixture.exe", else: "startup_fixture")
      ])

    SubTest.Marker.expect!(fixture, path, expected)
  end

  defp read_all(h, channel, cursor, acc, limit) when is_integer(cursor) and is_integer(limit) do
    assert {:ok, %ReadResult{gap: nil, data: data, next_cursor: next, eof?: eof}} =
             SubInd.read(h, channel, cursor, max_bytes: @chunk, timeout: 5000)

    detail =
      "channel=#{channel} cursor=#{cursor} next=#{next} bytes=#{byte_size(data)} limit=#{limit} eof=#{eof}"

    assert is_integer(next) and next == cursor + byte_size(data), detail
    tail_size = min(64, byte_size(data))
    tail = binary_part(data, byte_size(data) - tail_size, tail_size)
    assert is_integer(next) and next <= limit, detail <> " tail=#{inspect(tail)}"

    if eof do
      assert next == limit, detail
      IO.iodata_to_binary(Enum.reverse([data | acc]))
    else
      assert next > cursor
      read_all(h, channel, next, [data | acc], limit)
    end
  end

  defp identity(pid) do
    assert {:ok, helper} = Sub.Transport.artifact()

    assert {:ok, raw} =
             SubCore.Host.NativeCommand.run(
               helper,
               ["vm-identity", Integer.to_string(pid)],
               System.monotonic_time(:millisecond) + 5000
             )

    String.trim(raw)
  end

  defp facts(anchor, writes, vm, pid, root) do
    %{
      vm_pid: System.pid(),
      vm_identity_sha256: hash(vm),
      root_pid: pid,
      root_identity_sha256: hash(root),
      namespace: hex(anchor.handle.namespace),
      session: hex(anchor.handle.id),
      incarnation: hex(anchor.handle.incarnation),
      start_operation: hex(anchor.operation_id),
      artifact: anchor.artifact,
      writes: Enum.map(writes, fn {op, offset} -> {hex(op), offset} end)
    }
  end

  defp hash(bytes), do: hex(:crypto.hash(:sha256, bytes))

  defp status(h) do
    assert {:ok, %Status{} = value} = SubInd.status(h)
    value
  end

  # Test-owned private files only. No credentials or raw START spec saved.
  defp save(dir, name, term),
    do: File.write!(Path.join(dir, name), :erlang.term_to_binary(term), [:exclusive])

  defp load(dir, name), do: :erlang.binary_to_term(File.read!(Path.join(dir, name)))
  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
  defp data(offset), do: :binary.copy(<<div(offset, @chunk) + 1, 255, 13, 10>>, div(@chunk, 4))
end
