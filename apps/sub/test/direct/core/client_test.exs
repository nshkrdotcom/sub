defmodule Sub.ClientTest do
  use ExUnit.Case, async: true
  use ExUnitProperties
  alias Sub.Contract.Handle
  alias Sub.Core
  alias SubCore.Contract.{Error, Status}

  @handle %Handle{namespace: <<1::128>>, id: <<2::128>>, incarnation: <<3::128>>}
  @op_id <<4::128>>

  test "run and request options reject duplicate, malformed and unknown keys" do
    opts = [max_input_bytes: 1, max_output_bytes: 1, timeout: 10]
    assert {:ok, _, _, _, _} = Core.run_options(opts)

    for extra <- [[timeout: 11], [:bad], [other: true]] do
      assert {:error, %Error{stage: :validation}} = Core.run_options(opts ++ extra)

      assert {:error, %Error{stage: :wait}} =
               SubCore.Parameters.options(:wait, [timeout: 10] ++ extra)
    end
  end

  test "absolute collector end is preserved and cannot be combined with a new relative budget" do
    original = -123_456
    opts = [deadline: original, max_input_bytes: 0, max_output_bytes: 8]
    assert {:ok, _, _, _, {:deadline, ^original}} = Core.run_options(opts)
    assert {:ok, _, _, _, {:deadline, ^original}} = Core.reduce_options(deadline: original)
    assert {:error, %Error{stage: :validation}} = Core.run_options(opts ++ [timeout: 10])

    assert {:error, %Error{stage: :validation}} =
             Core.reduce_options(deadline: original, timeout: 10)
  end

  defp facts(now),
    do: %{
      now: now,
      op_id: @op_id,
      monitor_ref: :subscriber,
      spec_digest: String.duplicate("0", 64)
    }

  defp step(s, input, now \\ 0), do: Core.client_step(s, input, facts(now))
  defp new, do: Core.client(%{handle: @handle, lifetime: :terminate_on_vm_exit})
  defp hex(b), do: Base.encode16(b, case: :lower)

  defp snapshot(seq, epoch, opts \\ %{}) do
    Map.merge(
      %{
        "namespace_id" => hex(@handle.namespace),
        "session_id" => hex(@handle.id),
        "incarnation" => hex(@handle.incarnation),
        "attachment_epoch" => Integer.to_string(epoch),
        "attached" => true,
        "freshness" => "authoritative",
        "phase" => "running",
        "pid" => 42,
        "startup_operation" => hex(@op_id),
        "containment_actual" => "root",
        "capabilities" => %{
          "platform" => "linux",
          "transport" => "port",
          "containment_actual" => "root"
        },
        "final" => nil,
        "root_exit" => nil,
        "stop_reason" => nil,
        "startup_failure" => nil,
        "cleanup" => nil,
        "event_seq" => seq,
        "accepted_input" => "0",
        "written_input" => "0",
        "stdin_closed" => false,
        "stdin_close_requested" => false,
        "control_request" => "none",
        "streams" => %{
          "stdout" => %{
            "ack" => "0",
            "earliest" => "0",
            "next" => "0",
            "closed" => false,
            "complete" => false,
            "retained_end" => "0",
            "dropped_oldest" => false,
            "discarded" => false,
            "end" => nil,
            "reason" => nil
          }
        },
        "interaction" => %{
          "selected" => true,
          "resources" => %{
            "engines" => 0,
            "readers" => 0,
            "writers" => 0,
            "retention_engines" => 0,
            "drain_timers" => 0,
            "scratch_bytes" => 0,
            "data_listeners" => 0,
            "data_live" => 0,
            "data_retiring" => 0,
            "data_candidates" => 0
          }
        },
        "retained_bytes" => 0
      },
      opts
    )
  end

  defp connected do
    %{
      put_in(new().expected.operation, hex(@op_id))
      | connection: %{generation: 1, epoch: 1},
        snapshot: Status.from_wire(snapshot(1, 1))
    }
  end

  defp read(s), do: step(s, {:command, :reader, self(), {:read, :stdout, 0, 8}, 100})

  defp event(s, seq, bytes \\ 0) do
    status =
      snapshot(seq, 1, %{"retained_bytes" => bytes})
      |> put_in(["streams", "stdout", "next"], to_string(bytes))
      |> put_in(["streams", "stdout", "retained_end"], to_string(bytes))

    step(s, {:event, 1, 1, %{"event_seq" => seq, "tag" => "snapshot", "snapshot" => status}})
  end

  defp busy(s, token),
    do: step(s, {:completed, token, {:error, Error.new(:busy, :read, :safe)}, :connected})

  test "terminal geometry binds the Direct spec without changing the pipe vector" do
    ctx = %{
      id: @handle.id,
      owner: self(),
      cwd: "/tmp",
      env: %{},
      windows: false,
      transport: :port
    }

    encode = &Core.encode_spec("/bin/echo", [], &1, ctx)
    grid = %{rows: 24, cols: 80}
    opts = [terminal: grid]
    assert {:ok, _, _, pipes} = encode.([])
    assert {:ok, spec, digest, bytes} = encode.(opts)
    assert %{stdin: :pipe, stdout: :capture, stderr: :merge} = spec.native
    # JSON map key order depends on the VM. Compare both encodings in this VM.
    assert pipes ==
             JSON.encode!(spec.native |> Map.delete(:terminal) |> Map.put(:stderr, :capture))

    assert JSON.decode!(bytes)["terminal"] == %{"revision" => 1, "rows" => 24, "cols" => 80}

    assert {:ok, _, ^digest, ^bytes} =
             encode.(opts ++ [stdin: :pipe, stdout: :capture, stderr: :merge])

    assert {:ok, _, changed, _} = encode.(terminal: %{rows: 1, cols: 32_767})
    refute changed == digest

    for bad <- [
          nil,
          %{},
          %{rows: 1},
          %{cols: 2},
          Map.put(grid, :term, "x"),
          %{rows: 0, cols: 1},
          %{rows: 1, cols: -1},
          %{rows: 1.0, cols: 1},
          %{rows: 1, cols: 32_768}
        ] do
      assert {:error, %Error{code: :invalid_spec}} = encode.(terminal: bad)
    end

    for conflict <- [
          opts,
          [stdin: :closed],
          [stdout: :discard],
          [stderr: :capture],
          [stderr: :discard]
        ] do
      assert {:error, %Error{code: :invalid_spec}} = encode.(opts ++ conflict)
    end

    assert {:error, _} = Core.reduce_options(opts)

    assert {:error, _} =
             Core.run_options(opts ++ [max_output_bytes: 1, max_input_bytes: 1, timeout: 1])
  end

  test "only a compatible prepared guardian can receive a terminal START" do
    for {platform, backend, revision, supported} <- [
          {"linux", "unix_pty", 1, true},
          {"windows", "conpty", 1, true},
          {"linux", "unix_pty", nil, false},
          {"linux", "unix_pty", 2, false},
          {"linux", "conpty", 1, false},
          {"windows", "none", 1, false}
        ] do
      s = %{new() | spec: %{owner: nil, native: %{terminal: %{revision: 1, rows: 24, cols: 80}}}}
      {s, effects} = step(s, {:command, :starter, self(), :start, 100})
      {:io, token, :connect, _} = List.last(effects)

      caps = %{
        "transport" => "port",
        "platform" => platform,
        "terminal" => backend,
        "terminal_revision" => revision,
        "supported" => true
      }

      prepared =
        snapshot(0, 1, %{
          "phase" => "prepared",
          "pid" => nil,
          "containment_actual" => nil,
          "startup_operation" => nil,
          "streams" => %{},
          "capabilities" => caps
        })

      {_, effects} = step(s, {:completed, token, {:ok, prepared}, :connected})

      if supported do
        assert {:io, _, {:request, ^token, :start, _}, _} = List.last(effects)
      else
        assert [
                 :release_unstarted,
                 :stop,
                 {:finish, :starter, {:error, %Error{code: :unsupported_capability}}}
               ] = effects
      end
    end
  end

  test "direct validation enforces platform paths and ownership" do
    ctx = %{
      id: @handle.id,
      owner: self(),
      cwd: "/tmp",
      env: %{},
      windows: false,
      transport: :port
    }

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
  end

  test "an older event releases its window without replacing a newer reply" do
    {s, [{:finish, :call, {:ok, snap}}]} = reply(connected(), :status, snapshot(3, 1))
    {s, [{:io, _, {:request, 1, :event_ack, %{event_seq: 2}}, _}]} = event(s, 2)
    assert s.snapshot == snap

    partial = snapshot(2, 1, %{"phase" => "finalizing"})

    missing =
      Enum.map(~w(root_exit stop_reason startup_failure cleanup), &Map.delete(partial, &1))

    invalid = [
      %{"cleanup" => ["confirmed", "group"]},
      %{"root_exit" => ["code", 256], "cleanup" => ["confirmed", "root"]},
      %{"startup_failure" => "invalid"},
      %{"stop_reason" => "invalid", "startup_failure" => "spawn_failed"}
    ]

    for value <- missing ++ Enum.map(invalid, &Map.merge(partial, &1)) do
      {bad, effects} = reply(connected(), :status, value)
      assert is_nil(bad.connection)
      assert [{:close, 1}, {:finish, :call, {:error, %Error{code: :protocol_mismatch}}}] = effects
    end
  end

  test "a parked read acknowledges unrelated events and wakes on new stdout without a timer" do
    {s, [{:io, token, {:request, 1, :credit, _}, 100}]} = read(connected())
    {s, []} = busy(s, token)
    assert Map.has_key?(s.waiting, :reader)
    {s, [{:io, ack, {:request, 1, :event_ack, %{event_seq: 2}}, _}]} = event(s, 2)
    {s, []} = step(s, {:completed, ack, {:ok, %{"event_seq" => 2}, []}, :connected})
    assert Map.has_key?(s.waiting, :reader)
    {s, [{:io, ack, {:request, 1, :event_ack, %{event_seq: 3}}, _}]} = event(s, 3, 1)

    {s, [{:io, _, {:request, 1, :credit, _}, 100}]} =
      step(s, {:completed, ack, {:ok, %{"event_seq" => 3}, []}, :connected})

    assert s.waiting == %{}
  end

  test "stdout arriving before a busy response cannot lose a wakeup" do
    {s, [{:io, token, _, _}]} = read(connected())
    {s, []} = event(s, 2, 1)
    {s, [{:io, ack, {:request, 1, :event_ack, _}, _}]} = busy(s, token)
    assert s.waiting == %{}

    {_, [{:io, _, {:request, 1, :credit, _}, 100}]} =
      step(s, {:completed, ack, {:ok, %{"event_seq" => 2}, []}, :connected})
  end

  test "transport loss finishes a parked caller without reconnect or timer" do
    {s, [{:io, token, _, _}]} = read(connected())
    {s, []} = busy(s, token)

    {s, [{:finish, :reader, {:error, %Error{code: :guardian_lost}}}]} =
      step(s, {:down, 1, :guardian_lost})

    assert s.waiting == %{}
    assert s.connection == nil
  end

  test "malformed credit receipt closes the connection rather than accepting later work" do
    {s, [{:io, token, _, _}]} = read(connected())
    {s, effects} = step(s, {:completed, token, {:ok, %{}, []}, :connected})
    assert s.connection == nil
    assert {:close, 1} in effects
    assert {:finish, :reader, {:error, %Error{code: :protocol_mismatch, stage: :read}}} in effects
  end

  test "acknowledgements must identify the exact cursor and event" do
    {s, [{:io, token, _, _}]} =
      step(connected(), {:command, :ack, self(), {:ack, :stdout, 3}, 100})

    {s, effects} = step(s, {:completed, token, {:ok, %{"ack" => "2"}, []}, :connected})
    assert s.connection == nil

    assert {:finish, :ack,
            {:error, %Error{code: :protocol_mismatch, stage: :ack, retry: :reconcile}}} in effects

    {s, [{:io, token, _, _}]} = event(connected(), 2)
    {s, effects} = step(s, {:completed, token, {:ok, %{"event_seq" => 1}, []}, :connected})
    assert s.connection == nil
    assert {:close, 1} in effects
  end

  test "one stop passes a pending credit, retains both correlations and expires as uncertain" do
    {s, [{:io, token, {:request, 1, :credit, _}, 100}]} = read(connected())
    {s, []} = step(s, {:command, :second, self(), {:read, :stderr, 0, 8}, 100})

    {s, [{:io, stop, {:request, 1, :cancel, _}, 20}]} =
      step(s, {:command, :stopper, self(), {:control, :cancel, []}, 20})

    {s, []} = step(s, {:command, :next, self(), {:control, :kill, []}, 100})
    assert Enum.map(s.queue, & &1.id) == [:next, :second]
    assert s.flight.token == token

    {s, [{:reply, :stopper, {:error, %Error{code: :timeout, retry: :reconcile}}}]} =
      step(s, {:expire, :stopper, :timeout}, 20)

    {s, []} = busy(s, token)
    assert s.flight.token == stop
    assert s.active.abandoned?

    {_, [{:release, :stopper}, {:io, _, {:request, 1, :kill, _}, 100}]} =
      step(s, {:completed, stop, {:error, Error.new(:busy, :request)}, :connected}, 21)
  end

  test "request normalization bounds values before crossing the actor boundary" do
    big = :binary.copy(<<1>>, 1_048_576)
    slice = binary_part(big, 10_000, 1024)

    {:ok, {:write, compact, [op_id: id]}} =
      Core.operation({:write, slice, [op_id: binary_part(big, 0, 16)]})

    assert compact == slice
    assert :binary.referenced_byte_size(compact) == byte_size(compact)
    assert :binary.referenced_byte_size(id) == 16

    for op <- [
          {:write, <<1>>, [op_id: big]},
          {:write, <<1>>, [unknown: big]},
          {:write, <<1>>, [expected_offset: -1]},
          {:write, <<1>>, [timeout: 1, timeout: 2]},
          {:control, :kill, [scope: big]},
          {:close_stdin, [op_id: @op_id]},
          {:control, :cancel, [op_id: @op_id]},
          {:control, :kill, [op_id: @op_id]},
          {:read, :stdout, 0, 131_073},
          {:ack, :stdout, -1}
        ] do
      assert {:error, %Error{code: :invalid_spec}} = Core.operation(op)
    end
  end

  test "expired initial start retires an unengaged reservation" do
    s = %{new() | spec: %{}}

    {s, [:release_unstarted, :stop, {:finish, :starter, {:error, %Error{code: :timeout}}}]} =
      step(s, {:command, :starter, self(), :start, 10}, 10)

    assert s.stopping?
  end

  defp dispatched_start do
    s = %{new() | spec: %{owner: nil, native: %{}}}
    {s, effects} = step(s, {:command, :starter, self(), :start, 100})
    {:io, token, :connect, _} = List.last(effects)

    {s, effects} =
      step(
        s,
        {:completed, token,
         {:ok,
          snapshot(0, 1, %{
            "phase" => "prepared",
            "pid" => nil,
            "containment_actual" => nil,
            "startup_operation" => nil,
            "streams" => %{}
          })}, :connected}
      )

    {:io, start_token, {:request, ^token, :start, _}, _} = List.last(effects)
    {s, []} = step(s, {:submitted, start_token})
    {s, start_token}
  end

  test "only an exact negative START witness returns engaged credit" do
    {s, token} = dispatched_start()

    detail = %{
      "operation" => hex(@op_id),
      "reason" => "no_root_acquired",
      "outcome" => "no_execution"
    }

    rejected = Error.new(:spawn_failed, :start, :never, detail)
    {_, effects} = step(s, {:completed, token, {:error, rejected}, :connected})
    assert Enum.count(effects, &(&1 == :release_rejected)) == 1

    for bad <- [
          %{rejected | stage: :spawn},
          %{rejected | retry: :safe},
          %{rejected | detail: Map.delete(detail, "operation")},
          %{rejected | detail: %{detail | "operation" => hex(@handle.id)}}
        ] do
      {_, effects} = step(s, {:completed, token, {:error, bad}, :connected})
      refute :release_rejected in effects
      assert {:finish, :starter, {:error, %Error{code: :outcome_unknown}}} = List.last(effects)
    end

    failed =
      snapshot(1, 1, %{
        "phase" => "finalizing",
        "startup_failure" => "spawn_failed",
        "pid" => nil,
        "containment_actual" => nil,
        "streams" => %{}
      })

    {_, effects} = step(s, {:completed, token, {:ok, failed, []}, :connected})
    assert {:finish, :starter, {:error, %Error{code: :outcome_unknown}}} = List.last(effects)
    refute :release_rejected in effects
  end

  test "native post-launch error retains the original reachable cleanup guardian" do
    {s, token} = dispatched_start()
    # The native registration-failure witness asserts this exact production reply.
    fixture = Path.expand("../../../../../native/tests/contracts/start_failure.json", __DIR__)
    error = fixture |> File.read!() |> JSON.decode!() |> Map.fetch!("error") |> Error.from_wire()
    {s, effects} = step(s, {:completed, token, {:error, error}, :connected})
    assert s.acquisition == :acquired_or_pending
    refute s.stopping?
    refute :stop in effects
    refute :release_rejected in effects

    assert {:finish, :starter, {:error, %Error{operation_id: @op_id, retry: :reconcile}}} =
             List.last(effects)

    assert s.connection.generation != nil
  end

  test "definite pre-send refusal differs from accepted transport loss" do
    {s, token} = dispatched_start()

    for {effect, disposition} <- [{:not_applied, :not_acquired}, {:possible, :unknown}] do
      error = Error.new(:busy, :transport, :safe, %{effect: effect})
      {next, effects} = step(s, {:completed, token, {:error, error}, :disconnected})
      assert next.acquisition == disposition
      assert :release_rejected in effects == (effect == :not_applied)
      assert {:finish, :starter, {:error, %Error{operation_id: @op_id}}} = List.last(effects)
    end
  end

  test "a successful START receipt after caller abandonment retains cleanup custody" do
    {s, start_token} = dispatched_start()
    {s, []} = step(s, {:expire, :starter, :down}, 1)

    {s, effects} =
      step(s, {:completed, start_token, {:ok, snapshot(1, 1), []}, :connected}, 2)

    refute s.stopping?
    refute :stop in effects
    assert s.acquisition == :acquired_or_pending
    assert {:release, :starter} in effects
    refute :release_unstarted in effects
  end

  test "lost state request reply carries no operation ID; accepted close is separate from closure" do
    {s, [{:io, token, {:request, 1, :close_stdin, %{}}, 100}]} =
      step(connected(), {:command, :closer, self(), {:close_stdin, []}, 100})

    {s,
     [{:reply, :closer, {:error, %Error{code: :timeout, operation_id: nil, retry: :reconcile}}}]} =
      step(s, {:expire, :closer, :timeout}, 101)

    {s, [{:release, :closer}]} =
      step(
        s,
        {:completed, token,
         {:ok,
          %{"stdin_close_requested" => true, "stdin_closed" => false, "accepted_input" => "0"},
          []}, :connected},
        102
      )

    {s, [{:io, token, {:request, 1, :snapshot, %{}}, _}]} =
      step(s, {:command, :observer, self(), :status, 200}, 103)

    {_, effects} =
      step(
        s,
        {:completed, token, {:ok, snapshot(2, 1, %{"stdin_close_requested" => true}), []},
         :connected},
        104
      )

    assert {:finish, :observer,
            {:ok, %Status{stdin_close_requested?: true, stdin_closed?: false}}} =
             List.last(effects)
  end

  defp final do
    base = snapshot(2, 1)

    stream = %{
      base["streams"]["stdout"]
      | "next" => "4",
        "retained_end" => "4",
        "closed" => true,
        "end" => "eof",
        "complete" => true
    }

    streams = %{"stdout" => stream}

    r = %{
      "id" => base["session_id"],
      "incarnation" => base["incarnation"],
      "root_exit" => ["code", 0],
      "termination_reason" => "natural",
      "started_at_wall_ms" => 2,
      "finished_at_wall_ms" => 1,
      "elapsed_ms" => 3,
      "stream_summaries" => streams,
      "output_complete" => true,
      "containment_requested" => "root",
      "containment_actual" => "root",
      "cleanup" => ["confirmed", "root"],
      "final_event_seq" => 2
    }

    Map.merge(base, %{
      "phase" => "finalized",
      "root_exit" => r["root_exit"],
      "final" => r,
      "cleanup" => r["cleanup"],
      "streams" => streams,
      "retained_bytes" => 4,
      "stdin_closed" => true
    })
  end

  defp reply(s, op, value) do
    {s, [{:io, token, _, _}]} = step(s, {:command, :call, self(), op, 100})
    step(s, {:completed, token, {:ok, value, []}, :connected})
  end

  property "reordered observations cannot change a frozen result or spend credit twice" do
    check all(cursors <- list_of(integer(0..4), min_length: 1, max_length: 20)) do
      {initial, _} = reply(connected(), :status, final())

      Enum.reduce(cursors, initial, fn n, s ->
        remaining = min(s.snapshot.retained_bytes, 4 - n)

        ack = %{
          "ack" => to_string(4 - remaining),
          "channel" => "stdout",
          "terminal_retained_bytes" => remaining,
          "event_seq" =>
            s.snapshot.event_seq + if(remaining < s.snapshot.retained_bytes, do: 1, else: 0)
        }

        {next, effects} = reply(s, {:ack, :stdout, 4 - remaining}, ack)
        assert next.snapshot.final == initial.snapshot.final
        assert next.snapshot.retained_bytes == remaining
        assert {:shrink, next.snapshot} in effects == s.snapshot.retained_bytes > remaining
        {pending, [{:io, token, {:request, 1, :event_ack, %{event_seq: 1}}, _}]} = event(next, 1)

        {resumed, []} =
          step(pending, {:completed, token, {:ok, %{"event_seq" => 1}, []}, :connected})

        assert resumed.snapshot == next.snapshot
        resumed
      end)
    end
  end

  test "only a current coherent terminal observation can retire a session" do
    good = final()

    for {path, bad} <- [
          {["retained_bytes"], nil},
          {["retained_bytes"], 4.0},
          {["retained_bytes"], -1},
          {["cleanup"], ["not_requested"]},
          {["cleanup"], ["confirmed", "group"]},
          {["attachment_epoch"], "01"},
          {["startup_operation"], hex(@handle.id)},
          {["final", "root_exit"], ["code", 1]},
          {["final", "elapsed_ms"], -1},
          {["final", "id"], "bad"},
          {["final", "output_complete"], false},
          {["streams", "stdout", "next"], "18446744073709551616"},
          {["streams", "stdout", "ack"], "1"},
          {["event_seq"], 0}
        ] do
      {s, effects} = reply(connected(), :forget, put_in(good, path, bad))
      assert is_nil(s.connection)
      assert [{:close, 1}, {:finish, :call, {:error, %Error{code: :protocol_mismatch}}}] = effects
    end

    late = [
      "unconfirmed",
      "cleanup_timeout",
      %{"scope" => "root", "reason" => "cleanup_budget_elapsed"}
    ]

    pending = good |> put_in(["cleanup"], late) |> put_in(["final", "cleanup"], late)
    {s, effects} = reply(connected(), :forget, pending)
    refute Enum.any?(effects, &match?({:shrink, _}, &1))
    {next, effects} = reply(s, :forget, put_in(pending, ["cleanup"], good["cleanup"]))
    assert next.snapshot.freshness == :stale
    assert next.snapshot.final == s.snapshot.final

    assert [
             {:shrink,
              %Status{freshness: :authoritative, cleanup: {:confirmed, :root}, retained_bytes: 4} =
                proof},
             {:schedule, :expire_direct, _},
             {:close, 1},
             :stop,
             {:finish, :call, :ok}
           ] = effects

    assert proof.final == s.snapshot.final
  end

  test "acknowledged bytes come from the named interval exactly once" do
    {s, _} = reply(connected(), :status, final())
    ack = %{"channel" => "stdout", "ack" => "2", "terminal_retained_bytes" => 2, "event_seq" => 4}
    op = {:ack, :stdout, 2}

    for bad <- [
          %{ack | "channel" => "stderr"},
          %{ack | "terminal_retained_bytes" => 0},
          %{ack | "event_seq" => 2},
          Map.delete(ack, "event_seq")
        ] do
      {_, [{:close, 1}, {:finish, :call, {:error, %Error{code: :protocol_mismatch}}}]} =
        reply(s, op, bad)
    end

    {s,
     [
       {:shrink, %Status{freshness: :authoritative, retained_bytes: 2} = proof},
       {:finish, :call, :ok}
     ]} = reply(s, op, ack)

    assert proof == s.snapshot
    assert s.snapshot.final.stream_summaries["stdout"]["ack"] == "0"
    {_, [{:finish, :call, :ok}]} = reply(s, op, ack)
    {_, [{:finish, :call, :ok}]} = reply(s, op, Map.take(ack, ["channel", "ack"]))

    {_, [{:close, 1}, {:finish, :call, {:error, %Error{code: :protocol_mismatch}}}]} =
      reply(s, op, Map.delete(ack, "event_seq"))
  end

  test "a terminal data ACK can overtake an older control event without losing custody" do
    {s, _} = reply(connected(), :status, final())
    ack = %{"channel" => "stdout", "ack" => "2", "terminal_retained_bytes" => 2, "event_seq" => 4}
    {s, _} = reply(s, {:ack, :stdout, 2}, ack)
    old = %{"event_seq" => 3, "tag" => "snapshot", "snapshot" => %{final() | "event_seq" => 3}}

    {next, [{:io, _, {:request, 1, :event_ack, %{event_seq: 3}}, _}]} =
      step(s, {:event, 1, 1, old})

    assert next.snapshot == s.snapshot
    assert next.snapshot.event_seq == 4
    assert next.snapshot.retained_bytes == 2
  end

  test "discard admission charges process slots alongside retained output debt" do
    slots = Map.new(1..192, &{&1, %{actor: &1, bytes: 4096, phase: :inactive}})
    limit = %{bytes: 192 * 4096, max_records: 256, max_active: 64}

    full =
      Enum.reduce(193..256, slots, fn i, acc ->
        assert Core.direct?(acc, limit, i, 0)
        refute Core.direct?(acc, limit, i, 1)
        Map.put(acc, i, %{actor: i, bytes: 0, phase: :engaged})
      end)

    refute Core.direct?(full, %{limit | max_records: 257}, 257, 0)
    refute Core.direct?(full, %{limit | max_active: 65}, 257, 0)
  end

  test "deadline and caller death preserve a late write without replay or a second reply" do
    write = {:write, <<7>>, [expected_offset: 0, op_id: @op_id]}
    command = {:command, :writer, self(), write, 100}
    {_, [{:finish, :writer, {:error, %Error{retry: :safe}}}]} = step(connected(), command, 100)
    {sent, [{:io, token, {:request, 1, :write, _}, 100}]} = step(connected(), command, 99)

    receipt = %{
      "op_id" => hex(@op_id),
      "input_offset" => "0",
      "accepted_bytes" => 1,
      "written_bytes" => 1,
      "state" => "written",
      "completion_unconfirmed" => false
    }

    completion = {:completed, token, {:ok, receipt, []}, :connected}
    {_, [{:finish, :writer, {:ok, %{state: :written}}}]} = step(sent, completion, 99)

    {at_limit, [{:finish, :writer, {:error, %Error{retry: :reconcile, operation_id: @op_id}}}]} =
      step(sent, completion, 100)

    assert at_limit.latest_write.state == :written

    for reason <- [:timeout, :down] do
      {waiting, replies} = step(sent, {:expire, :writer, reason}, 100)

      if reason == :down do
        assert replies == []
      else
        assert [{:reply, :writer, {:error, %Error{retry: :reconcile, operation_id: @op_id}}}] =
                 replies
      end

      assert waiting.flight.token == token
      {settled, [{:release, :writer}]} = step(waiting, completion, 101)
      assert settled.latest_write == at_limit.latest_write
      assert settled.active == nil
      assert settled.flight == nil
    end
  end

  test "explicit writes dispatch once, implicit offsets observe first" do
    for offset <- [0, 42] do
      op = {:write, <<7>>, [expected_offset: offset, op_id: @op_id]}

      {s, [{:io, token, {:request, 1, :write, payload}, _}]} =
        step(connected(), {:command, :call, self(), op, 100})

      assert payload == <<@op_id::binary, offset::64, 7>>

      {_, [{:reply, :call, {:error, %Error{operation_id: @op_id, session_id: id}}}]} =
        step(s, {:expire, :call, :timeout}, 101)

      assert id == @handle.id

      {_, effects} =
        step(s, {:completed, token, {:error, Error.new(:invalid_spec, :write)}, :connected}, 1)

      assert [{:finish, :call, {:error, %Error{operation_id: @op_id}}}] = effects
    end

    {_, [{:io, _, {:request, 1, :snapshot, _}, _}]} =
      step(connected(), {:command, :call, self(), {:write, <<7>>, []}, 100})
  end

  test "unrelated or inconsistent write progress fences the sender and preserves identity" do
    r = %{
      "op_id" => hex(@op_id),
      "input_offset" => "0",
      "accepted_bytes" => 2,
      "written_bytes" => 1,
      "state" => "accepted",
      "completion_unconfirmed" => false
    }

    for {key, bad} <- [
          {"op_id", hex(@handle.id)},
          {"written_bytes", 3},
          {"input_offset", "-1"},
          {"state", "written"},
          {"completion_unconfirmed", true}
        ] do
      {_, [{:close, 1}, {:finish, :call, {:error, %Error{operation_id: @op_id, session_id: id}}}]} =
        reply(connected(), {:op_status, @op_id}, Map.put(r, key, bad))

      assert id == @handle.id
    end

    {pending, [{:finish, :call, {:ok, %{state: :accepted}}}]} =
      reply(connected(), {:op_status, @op_id}, r)

    {terminal, _} = reply(pending, {:op_status, @op_id}, %{r | "state" => "partial"})

    for {prior, bad} <- [
          {terminal, r},
          {pending, %{r | "written_bytes" => 0}},
          {pending, %{r | "accepted_bytes" => 3}}
        ] do
      {_,
       [
         {:close, 1},
         {:finish, :call, {:error, %Error{code: :protocol_mismatch, operation_id: @op_id}}}
       ]} =
        reply(prior, {:op_status, @op_id}, bad)
    end
  end

  test "protected stop completes before an older matching snapshot without losing either receipt" do
    {s, [{:io, status, {:request, 1, :snapshot, _}, 100}]} =
      step(connected(), {:command, :observer, self(), :status, 100})

    {s, [{:io, stop, {:request, 1, :cancel, _}, 100}]} =
      step(s, {:command, :stopper, self(), {:control, :cancel, []}, 100})

    stopped = snapshot(2, 1, %{"control_request" => "cancel"})

    {s, [{:finish, :stopper, {:ok, observed}}]} =
      step(s, {:completed, stop, {:ok, stopped, []}, :connected})

    assert observed["control_request"] == "cancel"
    assert s.flight.token == status
    assert s.stop_flight == nil

    {s, [{:finish, :observer, {:ok, %Status{control_request: :cancel, event_seq: 2}}}]} =
      step(s, {:completed, status, {:ok, snapshot(1, 1), []}, :connected})

    assert s.connection == %{generation: 1, epoch: 1}
    assert s.snapshot.event_seq == 2
  end
end
