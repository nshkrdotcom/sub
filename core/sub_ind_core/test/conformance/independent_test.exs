defmodule SubIndTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubInd.Core

  @h %Handle{namespace: <<1::128>>, id: <<2::128>>, incarnation: <<3::128>>}
  @op <<4::128>>
  @raw ~s({"test":true})
  @anchor %RecoveryAnchor{
    handle: @h,
    operation_id: @op,
    digest: Base.encode16(:crypto.hash(:sha256, @raw), case: :lower),
    profile_sha256: Base.encode16(:crypto.hash(:sha256, @raw), case: :lower),
    artifact: String.duplicate("a", 64),
    bytes: 65_536,
    claim_ms: 10_000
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
      "interaction" => %{
        "selected" => false,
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
    }
  end

  defp connected(mode, epoch) do
    {s, _} = cmd(new(), {:independent_connect, mode})
    token = s.flight.token
    {s, _} = step(s, {:completed, token, {:ok, snapshot(epoch), epoch}, :connected})
    s
  end

  defp final_snapshot(epoch) do
    final = %{
      "id" => hex(@h.id),
      "incarnation" => hex(@h.incarnation),
      "root_exit" => ["code", 0],
      "termination_reason" => "natural",
      "started_at_wall_ms" => 1,
      "finished_at_wall_ms" => 2,
      "elapsed_ms" => 1,
      "stream_summaries" => %{},
      "output_complete" => true,
      "containment_requested" => "root",
      "containment_actual" => "root",
      "cleanup" => ["confirmed", "root"],
      "final_event_seq" => 1
    }

    Map.merge(snapshot(epoch, "running"), %{
      "phase" => "finalized",
      "event_seq" => 1,
      "root_exit" => final["root_exit"],
      "cleanup" => final["cleanup"],
      "final" => final
    })
  end

  test "private policy requires explicit retention" do
    ctx = %{id: @h.id, owner: self(), cwd: "/tmp", env: %{}, windows: false, transport: :port}

    ctx = Map.put(ctx, :lifetime, :independent)
    assert {:error, _} = Core.validate("/bin/echo", [], [], ctx)

    opts = [
      session_id: @h.id,
      deadline_ms: 5000,
      drain_timeout_ms: 1000,
      output: %{bytes: 65_536, overflow: :block, retention_ms: 4000}
    ]

    assert {:ok, %SubInd.Contract.SpawnSpec{}, _} =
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

  test "Independent validates retention and indefinite admission before START" do
    ctx = %{lifetime: :independent, windows: false, env: %{}, cwd: "/", transport: :port, id: nil}

    opts = [
      session_id: @h.id,
      drain_timeout_ms: 1000,
      deadline_ms: :infinity,
      stdout: :discard,
      stderr: :discard,
      output: %{bytes: 65_536, overflow: :block, retention_ms: 1}
    ]

    validate = fn o -> Core.validate("/bin/echo", [], o, ctx) end
    assert {:ok, %{native: %{output_bytes: 0, deadline_ms: nil}}, digest} = validate.(opts)
    assert {:ok, _, ^digest} = validate.(Keyword.put(opts, :output, %{opts[:output] | bytes: 0}))
    assert {:error, _} = validate.(Keyword.delete(opts, :deadline_ms))
    capture = Keyword.put(opts, :stderr, :capture)
    assert {:ok, _, _} = validate.(capture)
    lossy = Keyword.put(capture, :output, %{opts[:output] | overflow: :drop_oldest})
    assert {:ok, _, _} = validate.(lossy)
    assert {:ok, _, _} = validate.(Keyword.put(lossy, :stdout, :capture))

    assert {:ok, _, _} =
             validate.(Keyword.put(capture, :output, %{opts[:output] | overflow: :terminate}))

    assert {:error, _} = validate.(Keyword.put(lossy, :output, %{lossy[:output] | bytes: 0}))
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
    {s, []} = step(s, {:submitted, token})
    busy = Error.new(:busy, :start, :safe, %{"reason" => "admission_busy_unaccepted"})
    {s, _} = step(s, {:completed, token, {:error, busy}, :connected})
    assert s.start_state == :ready

    {s, [{:io, token, {:request, _, :start, {:encoded, ^payload}}, _}]} =
      cmd(s, {:independent_start, @raw})

    {s, []} = step(s, {:submitted, token})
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

  test "forget requires durable settlement before releasing the attachment" do
    s = connected(:recover, 6)
    gen = s.connection.generation
    snapshot = final_snapshot(6)

    {s, [{:io, token, {:request, ^gen, :snapshot, %{}}, _}]} = cmd(s, :forget)

    {s, effects} = step(s, {:completed, token, {:ok, snapshot, []}, :connected})

    assert {:io, barrier, {:request, ^gen, :ping, %{await_settlement: true}}, _} =
             List.last(effects)

    refute Enum.any?(effects, &match?({:finish, :call, _}, &1))
    refute {:close, gen} in effects
    refute s.stopping?

    {failed, effects} = step(s, {:completed, barrier, {:ok, %{}, []}, :connected})

    assert Enum.any?(
             effects,
             &match?({:finish, :call, {:error, %Error{code: :protocol_mismatch}}}, &1)
           )

    refute failed.stopping?

    echo = {:ok, %{"await_settlement" => true}, []}
    {late, effects} = step(s, {:completed, barrier, echo, :connected}, 100)
    assert Enum.any?(effects, &match?({:finish, :call, {:error, %Error{code: :timeout}}}, &1))
    assert late.connection.generation == gen
    refute late.stopping?

    {done, effects} = step(s, {:completed, barrier, echo, :connected})
    assert {:close, gen} in effects
    assert {:finish, :call, :ok} in effects
    assert done.stopping?
  end

  test "validated final receipt and event remain known after ordered transport loss" do
    for source <- [:receipt, :event] do
      s = connected(:recover, 6)
      gen = s.connection.generation
      snapshot = final_snapshot(6)

      {observed, effects} =
        case source do
          :receipt ->
            {s, [{:io, token, {:request, ^gen, :snapshot, %{}}, _}]} = cmd(s, :status)
            step(s, {:completed, token, {:ok, snapshot, []}, :connected})

          :event ->
            event = %{"event_seq" => 1, "tag" => "finalized", "snapshot" => snapshot}
            step(s, {:event, gen, 6, event})
        end

      assert observed.snapshot.freshness == :authoritative
      assert observed.snapshot.cleanup == {:confirmed, :root}

      if source == :receipt do
        assert {:finish, :call, {:ok, observed.snapshot}} in effects
      end

      {disconnected, _} = step(observed, {:down, gen, :closed})
      assert disconnected.connection == nil
      assert disconnected.snapshot.freshness == :stale
      assert disconnected.snapshot.final == observed.snapshot.final
      assert disconnected.snapshot.cleanup == {:confirmed, :root}
    end
  end

  test "a write after control loss preserves the failing operation without replay" do
    s = connected(:recover, 6)
    gen = s.connection.generation

    event = %{
      "event_seq" => 1,
      "tag" => "snapshot",
      "snapshot" => %{snapshot(6, "running") | "event_seq" => 1}
    }

    {ack, [{:io, token, {:request, ^gen, :event_ack, _}, _}]} = step(s, {:event, gen, 6, event})
    failure = {:error, Error.new(:busy, :transport, :safe, %{effect: :not_applied})}

    for {input, state, expected} <- [
          {{:down, gen, :stdout_eof}, s, %{operation: :control, reason: :stdout_eof}},
          {{:completed, token, failure, :connected}, ack,
           %{operation: :event_ack, reason: :busy, event_seq: 1}}
        ] do
      {lost, _} = step(state, input)

      assert {_,
              [
                {:finish, :call,
                 {:error,
                  %Error{
                    code: :unreachable,
                    stage: :transport,
                    retry: :reconcile,
                    operation_id: @op,
                    detail: %{last_disconnect: ^expected}
                  }}}
              ]} =
               cmd(lost, {:write, "chunk", [op_id: @op, expected_offset: 0]})
    end
  end

  test "stale generation and epoch cannot update the replacement" do
    s = connected(:recover, 6)
    gen = s.connection.generation
    stale = %{"event_seq" => 0, "tag" => "snapshot", "snapshot" => snapshot(5, "running")}
    assert {^s, []} = step(s, {:event, gen - 1, 5, stale})
    assert {^s, []} = step(s, {:down, gen - 1, :closed})
    {s, effects} = step(s, {:event, gen, 5, stale})
    assert s.connection == nil
    assert {:close, gen} in effects
  end

  test "protected renewal completes while the original ordinary snapshot is held" do
    s = connected(:recover, 2)
    {s, [{:io, status, {:request, generation, :snapshot, _}, 100}]} = cmd(s, :status, :observer)
    {s, [{:io, renewal, {:request, ^generation, :ping, _}, 100}]} = cmd(s, {:renew, 1}, :renewer)
    assert s.flight.token == status
    value = %{"renewal_seq" => "1", "lease_state" => "active", "remaining_ms" => 500}

    {s, [{:finish, :renewer, {:ok, ^value}}]} =
      step(s, {:completed, renewal, {:ok, value, []}, :connected})

    assert s.progress_flight == nil
    assert s.flight.token == status

    {s, [{:finish, :observer, {:ok, _}}]} =
      step(s, {:completed, status, {:ok, snapshot(2), []}, :connected})

    assert s.connection.generation == generation
  end

  test "managed recovery reconciles the original START before issuing a fresh data binding" do
    s = connected(:recover, 2)

    {s, [{:io, original, {:request, generation, :op_status, %{op_id: operation}}, 100}]} =
      cmd(s, :reconcile_start, :recoverer)

    assert operation == hex(@op)
    running = snapshot(2, "running") |> put_in(["interaction", "selected"], true)
    {s, effects} = step(s, {:completed, original, {:ok, running, []}, :connected})

    assert [{:io, binding, {:request, ^generation, :bind_data, %{remaining_ms: 100}}, 100}] =
             effects

    assert s.start_state == :resolved
    refute Enum.any?(effects, &match?({:io, _, {:request, _, :start, _}, _}, &1))

    {s, [{:finish, :recoverer, {:ok, observed}}]} =
      step(s, {:completed, binding, {:ok, %{"data_ready" => true}, []}, :connected})

    assert observed.pid == 42
    assert s.start_state == :resolved
  end
end

# A separate real-process predicate, not another pure-client model test.
# ExUnit schedules modules concurrently. Every recovery scenario owns fresh
# directories, BEAM instances and native authorities.
