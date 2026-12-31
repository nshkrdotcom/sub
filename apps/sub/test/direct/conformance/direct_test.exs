defmodule Sub.DirectTest do
  use ExUnit.Case, async: true
  @moduletag :conformance
  alias SubCore.Contract.{Error, Event, ReadResult, Result, Status, WriteReceipt, WriteStatus}
  @windows match?({:win32, _}, :os.type())
  @exit if(@windows, do: {:windows_code, 42}, else: {:code, 42})

  setup %{tmp_dir: dir} do
    fixture = Sub.TestFixture.path()

    {:ok, fixture: fixture, dir: dir}
  end

  @tag :tmp_dir
  test "a pipe-only guardian refuses a terminal before launching the target", %{
    fixture: fixture,
    dir: dir
  } do
    marker = Path.join(dir, "terminal")

    assert {:error, %Error{code: :unsupported_capability}} =
             Sub.spawn(fixture, ["exit", marker], terminal: %{rows: 24, cols: 80})

    refute File.exists?(marker)
  end

  @tag :tmp_dir
  test "direct duplex, write receipts, output acknowledgements and final monitor", %{
    fixture: fixture,
    dir: dir
  } do
    {:ok, %{supported: true, vm_death_watch: true, pipe_binary: true}} = Sub.capabilities()
    duplex(fixture, dir)
  end

  @tag :tmp_dir
  test "saturated output cancellation and passive wait deadline", %{fixture: fixture, dir: dir} do
    saturated_cancel(fixture, dir)
    deadline(fixture, dir)
  end

  @tag :tmp_dir
  test "root exit while descendants own inherited output", %{fixture: fixture, dir: dir} do
    descendant(fixture, dir)
  end

  @tag :tmp_dir
  @tag :slow
  test "artifact integrity", %{dir: dir} do
    SubTest.Peer.run(Sub.IsolatedArtifacts, :artifact_rejection, [dir], :private)
  end

  @tag :tmp_dir
  test "concurrent direct sessions route only configured pipes and retire", %{
    fixture: fixture,
    dir: dir
  } do
    data = <<0, 255, 42>>
    err = <<0, 255, 13, 10, "err">>

    layouts = [
      {:capture, :capture, %{stdout: data, stderr: err}},
      {:capture, :merge, %{stdout: data <> err}},
      {:capture, :discard, %{stdout: data}},
      {:discard, :capture, %{stderr: err}},
      {:discard, :discard, %{}}
    ]

    for wave <- 1..2 do
      sessions =
        for {out, error, expected} <- layouts, i <- 1..2 do
          h =
            spawn!(fixture, dir, "echo", "#{wave}-#{out}-#{error}-#{i}",
              stdout: out,
              stderr: error
            )

          {h, expected}
        end

      # All roots are waiting for EOF until the last live status is witnessed.
      pids =
        for {h, _} <- sessions do
          assert {:ok, %Status{phase: :running, pid: pid, stdin_closed?: false}} = Sub.status(h)
          pid
        end

      assert length(Enum.uniq(pids)) == length(sessions)

      for {h, expected} <- sessions do
        assert {:ok, _} = Sub.write(h, data)
        assert {:ok, _} = Sub.close_stdin(h)

        assert {:ok, %Result{root_exit: @exit, output_complete?: true} = final} =
                 Sub.wait(h, timeout: 10_000)

        assert {:ok, %Status{streams: streams}} = Sub.status(h)

        assert Enum.sort(Map.keys(streams)) ==
                 Enum.sort(Enum.map(Map.keys(expected), &Atom.to_string/1))

        for {channel, bytes} <- expected do
          assert read_all(h, channel, 0, []) == bytes
          assert :ok = Sub.ack(h, channel, byte_size(bytes))
        end

        assert {:ok, %Status{retained_bytes: 0, final: ^final}} = Sub.status(h)
        forget(h)
      end
    end
  end

  @tag :tmp_dir
  test "closed input selects custody-only or captured diagnostics without a close request", %{
    fixture: fixture,
    dir: dir
  } do
    for {error, expected} <- [{:discard, %{}}, {:capture, %{"stderr" => 7}}] do
      h =
        spawn!(fixture, dir, "echo", "closed-#{error}",
          stdin: :closed,
          stdout: :discard,
          stderr: error
        )

      assert {:ok, %Result{root_exit: @exit, output_complete?: true} = final} =
               Sub.wait(h, timeout: 10_000)

      check_cleanup(final.cleanup)

      assert {:ok,
              %Status{
                stdin_closed?: true,
                stdin_close_requested?: false,
                streams: streams,
                final: ^final
              }} = Sub.status(h)

      assert Enum.sort(Map.keys(streams)) == Enum.sort(Map.keys(expected))

      if error == :capture do
        assert read_all(h, :stderr, 0, []) == <<0, 255, 13, 10, "err">>
        assert :ok = Sub.ack(h, :stderr, 7)
      end

      assert {:ok, %Status{retained_bytes: 0}} = Sub.status(h)
      forget(h)
    end

    h =
      spawn!(fixture, dir, "hold", "custody-only-stop",
        stdin: :closed,
        stdout: :discard,
        stderr: :discard
      )

    assert {:ok, %Status{phase: :running, streams: streams, stdin_closed?: true}} = Sub.status(h)
    assert streams == %{}
    assert {:ok, _} = Sub.cancel(h)

    assert {:ok, %Result{termination_reason: :cancelled, output_complete?: true} = final} =
             Sub.wait(h, timeout: 10_000)

    assert final.stream_summaries == %{}
    check_cleanup(final.cleanup)
    forget(h)
  end

  @tag :tmp_dir
  test "unsupported modes are rejected before launch", %{fixture: fixture, dir: dir} do
    marker = Path.join(dir, "not-created")

    for opts <- [[unknown: 1], [transport: :port, transport: :port], [:bad], nil] do
      assert {:error, %Error{code: :invalid_spec}} = Sub.capabilities(opts)
    end

    for opts <- [
          [io: :terminal],
          [lifetime: :recover],
          [containment: :unknown],
          [stdout: :discard, stderr: :merge]
        ] do
      {:error, %Error{code: :invalid_spec}} = Sub.spawn(fixture, ["hold", marker], opts)
      refute File.exists?(marker)
    end
  end

  @tag :tmp_dir
  test "launch failure identifies the failed step without exposing paths", %{
    fixture: fixture,
    dir: dir
  } do
    missing = Path.join(dir, "missing.exe")
    bad = Path.join(dir, "file")
    File.write!(bad, "not an executable")

    cases = [
      {missing, dir, "launch", "not_found"},
      {fixture, missing, "cwd", "not_found"},
      {fixture, bad, "cwd", "not_directory"}
    ]

    cases =
      if @windows do
        cases
      else
        # A directory always denies exec, even on Windows-mounted WSL paths.
        File.chmod!(bad, 0o755)

        [
          {dir, dir, "launch", "permission_denied"},
          {bad, dir, "launch", "invalid_executable"} | cases
        ]
      end

    for {program, cwd, phase, cause} <- cases do
      assert {:error,
              %Error{
                code: :spawn_failed,
                stage: :start,
                detail:
                  %{
                    "reason" => "no_root_acquired",
                    "launch" => %{"phase" => ^phase, "cause" => ^cause}
                  } = detail
              }} = Sub.spawn(program, [], cwd: cwd)

      assert detail["outcome"] == if(phase == "cwd", do: "refused", else: "no_execution")
      refute inspect(detail) =~ dir
    end
  end

  @tag :tmp_dir
  test "owned group interrupt, forced cleanup and leader-first exit", %{
    fixture: fixture,
    dir: dir
  } do
    assert {:ok, caps} = Sub.capabilities()

    if :group in caps.containment_available do
      h =
        spawn!(fixture, dir, "group-leader", "pair",
          containment: :group,
          cancel_plan: [terminate: 600, kill: 0]
        )

      try do
        pair = [Path.join(dir, "pair"), Path.join(dir, "pair.child")]
        await_markers(pair, "ready", now() + 5000)
        assert :ok = Sub.interrupt(h)
        await_markers(pair, "int", now() + 5000)

        assert {:ok, %Status{phase: :running, control_request: :none, containment_actual: :group}} =
                 Sub.status(h)

        assert {:ok, _} = Sub.cancel(h)

        assert {:ok,
                %Result{
                  cleanup: {:confirmed, :group},
                  termination_reason: :cancelled,
                  containment_requested: :group,
                  containment_actual: :group
                }} = Sub.wait(h)

        for marker <- pair do
          assert File.exists?(marker <> ".term")
          refute_live(marker)
        end
      after
        Sub.kill(h)
      end

      forget(h)

      h = spawn!(fixture, dir, "descendant", "first", containment: :group)

      assert {:ok,
              %Result{
                root_exit: @exit,
                termination_reason: :natural,
                cleanup: {:confirmed, :group},
                output_complete?: true
              }} = Sub.wait(h)

      refute_live(Path.join(dir, "first.descendant"))
      forget(h)

      # Owner loss must stop the group without touching a sibling session.
      survivor = spawn!(fixture, dir, "group-child", "sibling")

      owner =
        spawn_link(fn ->
          receive do
            :done -> :ok
          end
        end)

      try do
        owned = spawn!(fixture, dir, "group-leader", "owned", containment: :group, owner: owner)
        paths = [Path.join(dir, "owned"), Path.join(dir, "owned.child")]
        sibling = Path.join(dir, "sibling")
        await_markers([sibling | paths], "ready", now() + 5000)
        send(owner, :done)

        assert {:ok, %Result{cleanup: {:confirmed, :group}, termination_reason: :owner_down}} =
                 Sub.wait(owned)

        Enum.each(paths, &refute_live/1)
        forget(owned)
        assert :ok = Sub.interrupt(survivor)
        await_markers([sibling], "int", now() + 5000)
      after
        send(owner, :done)
        Sub.kill(survivor)
        assert {:ok, %Result{cleanup: {:confirmed, :root}}} = Sub.wait(survivor)
        forget(survivor)
      end
    else
      assert {:error, %Error{code: code}} =
               Sub.spawn(fixture, ["exit", Path.join(dir, "unsupported")], containment: :group)

      assert code == if(@windows, do: :invalid_spec, else: :unsupported_capability)
      refute File.exists?(Path.join(dir, "unsupported"))
    end
  end

  defp refute_live(marker) do
    [pid, _] = File.read!(marker) |> String.split()
    refute File.exists?("/proc/#{pid}")
  end

  defp await_markers(paths, suffix, deadline) do
    for path <- paths do
      SubTest.Marker.wait!(Sub.TestFixture.path(), path <> "." <> suffix, 0, deadline - now())
    end
  end

  @tag :tmp_dir
  test "oversized input is rejected before launch or session admission", %{
    fixture: fixture,
    dir: dir
  } do
    marker = Path.join(dir, "oversized-start")

    {:error, %Error{code: :invalid_spec, stage: :validation, detail: %{field: :start_size}}} =
      Sub.spawn(fixture, ["hold", marker, :binary.copy("x", 246_000)])

    refute File.exists?(marker)
    h = spawn!(fixture, dir, "hold", "oversized-write")

    {:error, %Error{code: :invalid_spec, stage: :write}} =
      Sub.write(h, :binary.copy(<<0>>, 65_537))

    {:ok, _} = Sub.kill(h)
    {:ok, %Result{}} = Sub.wait(h, timeout: 10_000)
    forget(h)
  end

  @tag :tmp_dir
  test "unclaimed caller death cannot strand admission slots or transfer a stale token", %{
    fixture: fixture,
    dir: dir
  } do
    h = spawn!(fixture, dir, "hold", "lost-credit")
    {pid, table} = admission(h)
    parent = self()

    {caller, ref} =
      spawn_monitor(fn ->
        for slot <- 1..60 do
          {wake, nil} = :ets.lookup_element(table, slot, 2)
          :ets.insert(table, {slot, {wake, self()}, nil})
        end

        send(parent, :posted)
      end)

    assert_receive :posted, 5000
    assert_receive {:DOWN, ^ref, :process, ^caller, :normal}, 5000
    assert {:ok, %Status{}} = Sub.status(h)

    # A sender can also die *after* notification. A suspended owner must
    # not accumulate an unbounded history of cancelled notifications.
    {:ok, bound} = Sub.bind(h)

    assert {:error, %Error{code: :invalid_spec}} =
             Task.async(fn -> Sub.submit(bound, :status, []) end) |> Task.await()

    :ok = :sys.suspend(pid)

    live =
      try do
        for _ <- 1..120 do
          {child, mon} =
            spawn_monitor(fn ->
              {:ok, own} = Sub.bind(h)
              {:ok, _} = Sub.submit(own, :status, timeout: 5000)
            end)

          assert_receive {:DOWN, ^mon, :process, ^child, :normal}, 5000
        end

        {:ok, live} = Sub.submit(bound, :status, timeout: 5000)
        assert {:message_queue_len, count} = Process.info(pid, :message_queue_len)
        assert count in 1..60
        live
      after
        :sys.resume(pid)
      end

    assert_receive {:sub_reply, ^live, {:ok, %Status{}}}, 5000
    Sub.unbind(bound)

    assert {:ok, _} = Sub.kill(h)
    assert {:ok, %Result{}} = Sub.wait(h, timeout: 10_000)
    forget(h)
  end

  @tag :tmp_dir
  test "full ordinary admission cannot starve cancellation and dead parked callers release", %{
    fixture: fixture,
    dir: dir
  } do
    h = spawn!(fixture, dir, "hold", "full-admission")
    {pid, table} = admission(h)
    tasks = for _ <- 1..60, do: Task.async(fn -> Sub.wait(h, timeout: 15_000) end)
    parked(pid, 60, now() + 5000)
    assert :ets.info(table, :size) == 4
    assert {:error, %Error{code: :busy, retry: :safe}} = Sub.status(h)

    # Kill a caller after actor admission, not just before the notification.
    [dead | live] = tasks
    Process.unlink(dead.pid)
    Process.exit(dead.pid, :kill)
    dead_ref = dead.ref
    assert_receive {:DOWN, ^dead_ref, :process, _, :killed}, 5000
    parked(pid, 59, now() + 5000)
    replacement = Task.async(fn -> Sub.wait(h, timeout: 15_000) end)
    parked(pid, 60, now() + 5000)
    assert :ets.info(table, :size) == 4

    # Fill the three progress slots without delivering notifications. Even
    # under that pressure the stop-only slot remains available.
    parent = self()

    {blocked, ref} =
      spawn_monitor(fn ->
        owner = Process.monitor(parent)

        for slot <- 61..63 do
          {wake, nil} = :ets.lookup_element(table, slot, 2)
          true = :ets.insert(table, {slot, {wake, self()}, nil})
        end

        send(parent, :progress_slots_full)

        receive do
          {:DOWN, ^owner, :process, ^parent, _} -> :ok
        end
      end)

    try do
      assert_receive :progress_slots_full, 5000
      assert :ets.info(table, :size) == 4
      assert {:error, %Error{code: :busy}} = Sub.forget(h)
      assert {:ok, _} = Sub.cancel(h, timeout: 5000)

      for result <- Task.await_many([replacement | live], 15_000) do
        assert {:ok, %Result{termination_reason: :cancelled}} = result
      end
    after
      Process.exit(blocked, :kill)
      assert_receive {:DOWN, ^ref, :process, ^blocked, :killed}, 5000
    end

    assert {:ok, %Status{final: %Result{}}} = Sub.status(h)
    :sys.get_state(pid)
    assert :ets.info(table, :size) == 64
    forget(h)
  end

  defp now, do: System.monotonic_time(:millisecond)

  defp admission(h) do
    [{pid, {^h, table}}] = Registry.lookup(Sub.Runtime.Registry, Sub.Contract.Handle.key(h))

    # START replies before the actor finishes releasing its admission row.
    # Cross that actor boundary before injecting a full-capacity fixture.
    :sys.get_state(pid)
    assert :ets.info(table, :size) == 64
    {pid, table}
  end

  defp parked(pid, count, deadline) do
    SubTest.Signals.await(
      pid,
      fn ->
        if map_size(:sys.get_state(pid).client.waiting) == count, do: {:ok, :parked}, else: false
      end,
      deadline
    )
  end

  defp spawn!(fixture, dir, mode, marker, opts \\ []) do
    env = %{"SUB_STARTUP_TOKEN" => "public-session"}

    env =
      case System.get_env("SystemRoot") do
        nil -> env
        value -> Map.put(env, "SystemRoot", value)
      end

    defaults = [
      cwd: dir,
      cancel_plan: [kill: 0],
      env_mode: :replace,
      env: env,
      containment: if(@windows, do: :strong, else: :root),
      output: %{bytes: 65_536, overflow: :block, retention_ms: 60_000},
      drain_timeout_ms: 2000,
      timeout: 10_000
    ]

    opts = Keyword.merge(defaults, opts)
    args = [mode, Path.join(dir, marker)]

    {:ok, h} =
      if mode == "echo" do
        {:ok, ticket} = Sub.spawn_async(fixture, args, opts)
        Sub.await(ticket, opts[:timeout])
      else
        Sub.spawn(fixture, args, opts)
      end

    h
  end

  defp duplex(fixture, dir) do
    h =
      spawn!(fixture, dir, "echo", "duplex $&; space", launcher: {:interpreter, fixture, [:args]})

    data = :binary.copy(<<0, 255, 13, 10, 128, 65>>, 4096)
    op = :crypto.strong_rand_bytes(16)

    if @windows do
      assert {:error, %Error{code: :unsupported_capability, stage: :interrupt}} = Sub.interrupt(h)
    end

    {:ok, ref} = Sub.bind(h)
    {:ok, ticket} = Sub.submit(ref, :monitor, timeout: 5000)
    assert_receive {:sub_reply, ^ticket, {:ok, monitor}}, 5000

    receive do
      {:sub, ^monitor, id, seq, %Event{tag: :snapshot}} when id == h.id ->
        :ok = Sub.ack_monitor(monitor, seq)
    after
      5000 -> raise "public monitor initial snapshot missing"
    end

    stdout = Task.async(fn -> read_all(h, :stdout, 0, []) end)
    stderr = Task.async(fn -> read_all(h, :stderr, 0, []) end)
    n = byte_size(data)

    {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: ^n}} =
      Sub.write(h, data, op_id: op, expected_offset: 0)

    {:ok, %WriteStatus{op_id: ^op, state: :written, written_bytes: ^n} = written} =
      Sub.await_write(h, op, 10_000)

    # The old contract accepted this exact WRITE ID as a second effect (EOF).
    assert {:error, %Error{code: :invalid_spec}} = Sub.close_stdin(h, op_id: op)
    assert {:error, %Error{code: :invalid_spec}} = Sub.cancel(h, op_id: op)
    assert {:error, %Error{code: :invalid_spec}} = Sub.kill(h, op_id: op)

    assert {:ok,
            %Status{
              phase: :running,
              stdin_closed?: false,
              stdin_close_requested?: false,
              control_request: :none
            }} = Sub.status(h)

    assert {:ok, ^written} = Sub.write_status(h, op)

    assert {:ok, %{"stdin_close_requested" => true}} = Sub.close_stdin(h)
    assert {:ok, %{"stdin_close_requested" => true}} = Sub.close_stdin(h)
    ^data = Task.await(stdout, 15_000)
    <<0, 255, 13, 10, "err">> = Task.await(stderr, 15_000)

    {:ok,
     %Result{root_exit: @exit, termination_reason: :natural, output_complete?: true} = result} =
      Sub.wait(h, timeout: 10_000)

    check_cleanup(result.cleanup)
    true = result.id == h.id and result.incarnation == h.incarnation
    true = is_integer(result.elapsed_ms) and result.elapsed_ms >= 0
    true = is_integer(result.started_at_wall_ms) and is_integer(result.finished_at_wall_ms)

    {:ok,
     %Status{
       phase: :finalized,
       final: ^result,
       retained_bytes: retained,
       stdin_closed?: true,
       stdin_close_requested?: true,
       control_request: :none
     }} = Sub.status(h)

    assert File.exists?(Path.join(dir, "duplex $&; space"))
    true = retained == n + 7
    assert {:ok, ^written} = Sub.write_status(h, op)

    for opts <- [[typo: 1], [timeout: 1, timeout: 2], [:bad], nil] do
      assert {:error, %Error{code: :invalid_spec}} = Sub.read(h, :stdout, 0, opts)
      assert {:error, %Error{code: :invalid_spec}} = Sub.wait(h, opts)
    end

    for opts <- [[ack: :on_nex], [cursor: -1], [max_bytes: 0], [ack: :manual, ack: :on_next], nil] do
      assert [{:error, %Error{code: :invalid_spec}}] = Enum.to_list(Sub.stream(h, :stdout, opts))
    end

    # Default manual reads leave both channels untouched. Advance the confirmed
    # cursor concurrently to force a stale ACK on the suspended enumeration.
    assert [%ReadResult{next_cursor: 17}, %ReadResult{next_cursor: 34}] =
             Enum.take(Sub.stream(h, :stdout, max_bytes: 17), 2)

    assert {:ok, %Status{retained_bytes: ^retained}} = Sub.status(h)
    auto = Sub.stream(h, :stdout, ack: :on_next, max_bytes: 17)

    assert [%ReadResult{next_cursor: 17}, {:error, %Error{code: :invalid_spec}}] =
             Enum.map(auto, fn
               %ReadResult{next_cursor: 17} = item ->
                 :ok = Sub.ack(h, :stdout, 34)
                 item

               other ->
                 other
             end)

    assert [
             %ReadResult{gap: {0, 34, "acknowledged"}},
             %ReadResult{cursor: 34},
             %ReadResult{cursor: 51}
           ] =
             Enum.take(auto, 3)

    assert {:ok, %Status{final: ^result, retained_bytes: after_ack}} = Sub.status(h)
    assert after_ack == retained - 51

    items = Enum.to_list(Sub.stream(h, :stdout, cursor: 51, ack: :on_next))
    assert %ReadResult{eof?: true, cursor: ^n} = List.last(items)
    assert Enum.map_join(items, & &1.data) == binary_part(data, 51, n - 51)
    assert {:ok, %Status{retained_bytes: 7}} = Sub.status(h)
    :ok = Sub.ack(h, :stderr, 7)
    assert {:ok, %Status{event_seq: seq}} = Sub.status(h)
    assert :ok = Sub.ack(h, :stderr, 7)
    assert {:error, %Error{code: :invalid_spec}} = Sub.ack(h, :stderr, 6)
    assert {:ok, %Status{event_seq: ^seq}} = Sub.status(h)
    {:ok, ^result} = Sub.wait(h)
    assert {:ok, %{"control_request" => "cancel"}} = Sub.cancel(h)
    {:ok, ^result} = Sub.wait(h)
    receive_final(monitor, h.id, result, System.monotonic_time(:millisecond) + 5000)
    :ok = Sub.demonitor(monitor)
    forget(h)
  end

  defp saturated_cancel(fixture, dir) do
    h =
      spawn!(fixture, dir, "flood", "cancel",
        output: %{bytes: 1024, overflow: :block},
        cancel_plan: [interrupt: 200, terminate: 400, kill: 0],
        drain_timeout_ms: 500
      )

    {pid, _table} = admission(h)

    SubTest.Signals.await(
      pid,
      fn ->
        case :sys.get_state(pid).client.snapshot do
          %Status{retained_bytes: 1024} -> {:ok, :full}
          _ -> false
        end
      end,
      now() + 10_000
    )

    # Backpressure keeps the root live until we explicitly cancel it.
    {:error, %Error{code: :timeout}} = Sub.wait(h, timeout: 10)
    {:ok, %Status{retained_bytes: 1024}} = Sub.status(h)

    {:ok, _} = Sub.cancel(h, timeout: 10_000)

    {:ok, %Result{termination_reason: :cancelled, root_exit: exit} = final} =
      Sub.wait(h, timeout: 10_000)

    true = not is_nil(exit)
    check_cleanup(final.cleanup)
    {:ok, ^final} = Sub.wait(h)
    forget(h)
  end

  defp descendant(fixture, dir) do
    h =
      spawn!(fixture, dir, "descendant", "descendant",
        stdin: :closed,
        stderr: :discard,
        drain_timeout_ms: 1800
      )

    {:ok, @exit} = Sub.wait(h, scope: :root, timeout: 10_000)

    {:ok, %Result{root_exit: @exit, termination_reason: :natural} = final} =
      Sub.wait(h, timeout: 10_000)

    check_cleanup(final.cleanup)
    true = File.regular?(Path.join(dir, "descendant.descendant"))
    File.write!(Path.join(dir, "descendant.descendant.release"), "")

    if match?({:unix, :linux}, :os.type()) do
      false = final.output_complete?
      %{"stdout" => %{"end" => "truncated", "reason" => "drain_timeout"}} = final.stream_summaries
      cursor = String.to_integer(final.stream_summaries["stdout"]["next"])

      assert {:ok, %ReadResult{eof?: true, truncation: :drain_timeout, next_cursor: ^cursor}} =
               Sub.read(h, :stdout, cursor)
    end

    {:ok, _} = Sub.cancel(h)
    {:ok, ^final} = Sub.wait(h)
    forget(h)
  end

  defp deadline(fixture, dir) do
    h = spawn!(fixture, dir, "hold", "deadline", deadline_ms: 500, stdin: :closed)

    {:ok, %Result{termination_reason: :deadline} = result} = Sub.wait(h, timeout: 10_000)
    check_cleanup(result.cleanup)
    {:ok, _} = Sub.cancel(h)
    {:ok, ^result} = Sub.wait(h)
    forget(h)
  end

  defp read_all(h, ch, at, acc) do
    {:ok, %ReadResult{gap: nil, next_cursor: next, data: data, eof?: eof}} =
      Sub.read(h, ch, at, timeout: 10_000, max_bytes: 4096)

    if eof, do: IO.iodata_to_binary(Enum.reverse(acc)), else: read_all(h, ch, next, [data | acc])
  end

  defp receive_final(ref, id, result, deadline) do
    receive do
      {:sub, ^ref, ^id, seq, %Event{tag: :finalized, snapshot: %Status{final: ^result}}} ->
        :ok = Sub.ack_monitor(ref, seq)

      {:sub, ^ref, ^id, seq, %Event{}} ->
        :ok = Sub.ack_monitor(ref, seq)
        receive_final(ref, id, result, deadline)
    after
      max(0, deadline - System.monotonic_time(:millisecond)) ->
        raise "public final monitor missing"
    end
  end

  defp check_cleanup(value) do
    if @windows do
      {:confirmed, :strong} = value
    else
      {:confirmed, :root} = value
    end
  end

  defp forget(h) do
    :ok = Sub.forget(h)
    {:error, %Error{code: :not_found}} = Sub.status(h)
  end
end
