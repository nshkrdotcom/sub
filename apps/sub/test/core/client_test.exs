defmodule Sub.ClientTest do
  use ExUnit.Case, async: true
  alias Sub.Contract.{Error, Event, Handle, ReadResult, SpawnSpec, Status}
  alias Sub.Core
  alias Sub.Core.Monitors

  @handle %Handle{namespace: <<1::128>>, id: <<2::128>>, incarnation: <<3::128>>}
  @op_id <<4::128>>

  defp facts(now),
    do: %{
      now: now,
      op_id: @op_id,
      monitor_ref: :subscriber,
      spec_digest: String.duplicate("0", 64)
    }

  defp step(s, input, now \\ 0), do: Core.client_step(s, input, facts(now))
  defp command(s, id, op, deadline \\ 100), do: step(s, {:command, id, self(), op, deadline})
  defp new, do: Core.client(%{handle: @handle, lifetime: :recover})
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
        "event_seq" => seq,
        "accepted_input" => "0",
        "written_input" => "0",
        "stdin_closed" => false,
        "streams" => %{
          "stdout" => %{"ack" => "0", "earliest" => "0", "next" => "0", "eof" => false}
        },
        "retained_bytes" => 0
      },
      opts
    )
  end

  defp connected do
    {s, [{:io, generation, {:connect, generation, false}, 100}]} =
      command(new(), :status, :status)

    {s, [{:io, token, {:request, ^generation, :snapshot, %{}}, 100}]} =
      step(s, {:completed, generation, {:ok, snapshot(1, 1), 1}, :connected})

    {s, [{:finish, :status, {:ok, %Status{event_seq: 1}}}]} =
      step(s, {:completed, token, {:ok, snapshot(1, 1), []}, :connected})

    s
  end

  defp locally_detached do
    s = connected()
    generation = s.connection.generation

    {s, [{:watch_owner, nil, _}, {:io, token, {:detach, ^generation}, 100}]} =
      command(s, :detach, :detach)

    {s, [{:finish, :detach, :ok}]} = step(s, {:completed, token, :ok, :disconnected})
    assert s.detached?
    assert s.connection == nil
    s
  end

  test "local detach retries only safe busy handshakes without takeover" do
    s = locally_detached()
    busy = {:error, Error.new(:attachment_busy, :attach, :safe)}

    {s, [{:io, attempt, {:connect, attempt, false}, 2000}]} =
      command(s, :attach, {:attach, [owner: nil]}, 2000)

    {s, [{:schedule, {:retry, timer}, 10}]} =
      step(s, {:completed, attempt, busy, :disconnected}, 1)

    assert {^s, []} = step(s, {:retry, timer + 1}, 2)
    assert {^s, []} = step(s, {:completed, attempt, busy, :disconnected}, 2)

    {s, [{:io, next, {:connect, next, false}, 2000}]} = step(s, {:retry, timer}, 11)

    {s, [{:watch_owner, nil, _}, {:io, token, {:request, ^next, :snapshot, %{}}, 2000}]} =
      step(s, {:completed, next, {:ok, snapshot(2, 2), 2}, :connected}, 12)

    {s, [{:finish, :attach, {:ok, %Status{attachment_epoch: 2}}}]} =
      step(s, {:completed, token, {:ok, snapshot(2, 2), []}, :connected}, 13)

    refute s.detached?
    assert s.retry == nil
  end

  test "fresh, nonretryable and expired attachment attempts do not gain takeover" do
    busy = {:error, Error.new(:attachment_busy, :attach, :safe)}
    denied = {:error, Error.new(:attachment_busy, :attach, :never)}

    for {s, result} <- [{new(), busy}, {locally_detached(), denied}] do
      {s, [{:io, attempt, {:connect, attempt, false}, 2000}]} =
        command(s, :attach, {:attach, [owner: nil]}, 2000)

      assert {_, [{:finish, :attach, ^result}]} =
               step(s, {:completed, attempt, result, :disconnected}, 1)
    end

    {s, [{:io, attempt, {:connect, attempt, false}, 2000}]} =
      command(locally_detached(), :attach, {:attach, [owner: nil]}, 2000)

    {s, [{:schedule, {:retry, timer}, 1}]} =
      step(s, {:completed, attempt, busy, :disconnected}, 999)

    assert {_, [{:finish, :attach, ^busy}]} = step(s, {:retry, timer}, 1000)

    {s, [{:io, attempt, {:connect, attempt, false}, 5}]} =
      command(locally_detached(), :attach, {:attach, [owner: nil]}, 5)

    {s, [{:schedule, {:retry, timer}, 3}]} =
      step(s, {:completed, attempt, busy, :disconnected}, 2)

    assert {s, [{:finish, :attach, {:error, %Error{code: :timeout}}}]} =
             step(s, {:retry, timer}, 5)

    assert {^s, []} = step(s, {:retry, timer}, 6)
  end

  test "native metrics are sampled by one fenced timer and redact unrecognized fields" do
    s = %{connected() | sample_metrics?: true}
    gen = s.connection.generation
    {s, [{:schedule, {:sample_metrics, ^gen, timer}, 1000}]} = step(s, {:poll, nil})
    assert {^s, []} = step(s, {:sample_metrics, gen + 1, timer})

    {s, [{:io, request, {:request, ^gen, :stats, %{}}, _}]} =
      step(s, {:sample_metrics, gen, timer}, 1000)

    sample = %{
      "metrics_scope" => "guardian",
      "accepted_input" => "10",
      "written_input" => "8",
      "input_queue_bytes" => 2,
      "input_busy_count" => 1,
      "secret" => "redact-this",
      "retained_bytes" => 5,
      "overflow_mode" => "block",
      "output_metrics" => %{
        "credit_bytes" => 16,
        "delivered_bytes" => 8,
        "acknowledged_bytes" => 3,
        "logical_retained_bytes" => 5,
        "manifest" => %{"ack" => %{"count" => 1, "failures" => 0, "duration_ns" => 100}}
      }
    }

    {s, effects} = step(s, {:completed, request, {:ok, sample, []}, :connected}, 1001)

    assert {:telemetry, [:sub, :input, :queue],
            %{accepted_input: 10, written_input: 8, input_queue_bytes: 2, input_busy_count: 1},
            %{lifetime: :recover, transport: :port, scope: "guardian", aggregation: :cumulative}} in effects

    assert Enum.any?(
             effects,
             &match?(
               {:telemetry, [:sub, :manifest, :publish],
                %{count: 1, failures: 0, duration_ns: 100}, %{barrier: "ack"}},
               &1
             )
           )

    refute inspect(effects) =~ "redact-this"
    assert {^gen, next} = s.metrics_timer
    assert {:schedule, {:sample_metrics, gen, next}, 1000} in effects
    {s, effects} = step(s, {:down, gen}, 1002)
    assert {:cancel_timer, {:sample_metrics, gen, next}} in effects
    assert {^s, []} = step(s, {:sample_metrics, gen, next}, 1003)
  end

  test "generation-correlated native evidence is required for reply and freshness" do
    s = connected()
    old = s.connection.generation
    {s, []} = step(s, {:down, old})
    assert s.snapshot.freshness == :stale
    {s, [{:io, gen, {:connect, gen, false}, 100}]} = command(s, :status, :status)

    {s, [{:io, token, {:request, ^gen, :snapshot, %{}}, 100}]} =
      step(s, {:completed, gen, {:ok, snapshot(2, 2), 2}, :connected})

    assert {^s, []} = step(s, {:completed, gen, {:ok, snapshot(99, 1), []}, :connected})

    assert {^s, []} =
             step(
               s,
               {:event, old, 1,
                %{"event_seq" => 99, "tag" => "started", "snapshot" => snapshot(99, 1)}}
             )

    assert {^s, []} = step(s, {:down, old})

    {s, [{:finish, :status, {:ok, %Status{event_seq: 2, freshness: :authoritative}}}]} =
      step(s, {:completed, token, {:ok, snapshot(2, 2), []}, :connected})

    assert s.connection.generation == gen
  end

  test "expired write-offset query never produces a late write and retains its slot until settled" do
    s = connected()

    {s, [{:io, token, {:request, _, :snapshot, %{}}, 5}]} =
      command(s, :write, {:write, "bytes", []}, 5)

    {s, []} = command(s, :status, :status)

    {s, [{:reply, :write, {:error, %Error{code: :timeout, operation_id: @op_id}}}]} =
      step(s, {:expire, :write, :timeout}, 5)

    assert s.active.id == :write
    assert s.active.abandoned?

    {s, [{:release, :write}, {:io, next, {:request, _, :snapshot, %{}}, 100}]} =
      step(s, {:completed, token, {:ok, snapshot(2, 1), []}, :connected}, 6)

    assert s.active.id == :status
    assert next != token
  end

  test "a read received after local deadline is neither delivered nor available for ACK reconciliation" do
    s = connected()

    {s, [{:io, token, {:request, _, :credit, <<1, 0::64, 3::32>>}, 5}]} =
      command(s, :read, {:read, :stdout, 0, 3}, 5)

    {s, [{:reply, :read, {:error, %Error{code: :timeout}}}]} =
      step(s, {:expire, :read, :timeout}, 5)

    frames = [%{kind: :output, payload: <<1, 0::64, "abc">>}]
    result = {:ok, %{"cursor" => "0", "next_cursor" => "3", "eof" => false}, frames}
    {s, [{:release, :read}]} = step(s, {:completed, token, result, :connected}, 6)
    assert s.delivered == %{}

    {s, [{:io, token, {:request, _, :ack, <<1, 3::64>>}, 100}]} =
      command(s, :ack, {:ack, :stdout, 3})

    error = Error.new(:invalid_spec, :ack)

    assert {_, [{:finish, :ack, {:error, ^error}}]} =
             step(s, {:completed, token, {:error, error}, :connected})
  end

  test "a read waiting for bytes yields the transport to writes and preserves its deadline" do
    s = connected()

    {s, [{:io, token, {:request, _, :credit, _}, 100}]} =
      command(s, :read, {:read, :stdout, 0, 3})

    {s, []} = command(s, :write, {:write, "abc", []})
    busy = Error.new(:busy, :read, :safe)

    {s,
     [
       {:schedule, {:wake, :read, wake}, 10},
       {:io, snapshot_token, {:request, _, :snapshot, %{}}, 100}
     ]} =
      step(s, {:completed, token, {:error, busy}, :connected})

    assert s.waiting.read.call.deadline == 100

    {s, [{:io, write_token, {:request, _, :write, payload}, 100}]} =
      step(s, {:completed, snapshot_token, {:ok, snapshot(2, 1), []}, :connected})

    assert payload == <<@op_id::binary, 0::64, "abc">>

    receipt = %{
      "op_id" => hex(@op_id),
      "input_offset" => "0",
      "accepted_bytes" => 3,
      "written_bytes" => 3,
      "state" => "written"
    }

    {s, [{:finish, :write, {:ok, _}}]} =
      step(s, {:completed, write_token, {:ok, receipt, []}, :connected})

    assert {_, [{:io, _, {:request, _, :credit, _}, 100}]} = step(s, {:wake, :read, wake}, 10)
  end

  test "a lost START response returns stable uncertainty without a second START" do
    s =
      Core.client(%{
        handle: @handle,
        lifetime: :recover,
        spec: %SpawnSpec{native: %{}, owner: nil}
      })

    {s, effects} = command(s, :spawn, :start, 5)
    assert [{:watch_owner, nil, _}, {:io, generation, {:connect, generation, false}, 5}] = effects

    {s, [{:io, token, {:request, ^generation, :start, %{op_id: id}}, 5}]} =
      step(
        s,
        {:completed, generation, {:ok, snapshot(1, 1, %{"phase" => "prepared"}), 1}, :connected}
      )

    assert id == hex(@op_id)

    {s, [{:reply, :spawn, {:error, %Error{code: :outcome_unknown, session_id: session_id}}}]} =
      step(s, {:expire, :spawn, :timeout}, 5)

    assert session_id == @handle.id

    assert {s, [{:release, :spawn}]} =
             step(
               s,
               {:completed, token, {:error, Error.new(:guardian_lost, :transport)},
                :disconnected},
               6
             )

    assert s.spec == nil
    assert s.active == nil
  end

  test "an acknowledged direct launch failure keeps native final evidence accessible" do
    s =
      Core.client(%{
        handle: @handle,
        lifetime: :terminate_on_vm_exit,
        spec: %SpawnSpec{native: %{}, owner: nil}
      })

    {s, [{:watch_owner, nil, _}, {:io, gen, {:connect, gen, false}, 100}]} =
      command(s, :spawn, :start)

    {s, [{:io, token, {:request, ^gen, :start, _}, 100}]} =
      step(s, {:completed, gen, {:ok, snapshot(1, 1, %{"phase" => "prepared"}), 1}, :connected})

    error = Error.new(:spawn_failed, :spawn, :reconcile, %{"cleanup" => ["not_requested"]})

    {s, [{:finish, :spawn, {:error, %Error{code: :spawn_failed, session_id: id}}}]} =
      step(s, {:completed, token, {:error, error}, :connected})

    assert id == @handle.id
    refute s.stopping?
    assert s.spec == nil

    assert {_, [{:io, _, {:request, ^gen, :snapshot, %{}}, 100}]} =
             command(s, :wait, {:wait, :final})
  end

  test "only a native terminal direct ACK releases retained admission bytes" do
    base = %{connected() | lifetime: :terminate_on_vm_exit}

    snapshot = %{
      base.snapshot
      | phase: :finalized,
        cleanup: {:confirmed, :group},
        retained_bytes: 7
    }

    final = %{base | snapshot: snapshot, retention_scheduled?: true}
    ack = %{"ack" => "7", "terminal_retained_bytes" => 0}

    for {s, reply, shrink?} <- [
          {final, ack, true},
          {base, ack, false},
          {final, %{"ack" => "7"}, false},
          {final, %{ack | "ack" => "6"}, false},
          {final, %{ack | "terminal_retained_bytes" => 8}, false},
          {%{final | lifetime: :recover}, ack, false}
        ] do
      {s, [{:io, token, {:request, _, :ack, <<1, 7::64>>}, 100}]} =
        command(s, :ack, {:ack, :stdout, 7})

      {_, effects} = step(s, {:completed, token, {:ok, reply, []}, :connected})
      assert {:finish, :ack, :ok} in effects
      assert {:shrink, 0} in effects == shrink?
    end
  end

  test "direct retention expiry is local and generation-fenced" do
    s = %{connected() | lifetime: :terminate_on_vm_exit, spec: nil, retention_ms: 1200}
    gen = s.connection.generation
    assert {^s, []} = step(s, {:down, gen + 1})
    assert {next, [{:schedule, :expire_direct, 1200}]} = step(s, {:down, gen})
    assert next.snapshot.freshness == :stale
    assert {^next, []} = step(next, {:down, gen})
    assert {expired, [:stop]} = step(next, :expire_direct)
    assert expired.stopping?
    assert expired.snapshot == next.snapshot
  end

  test "owner generations fence stale DOWN messages and select native cancellation" do
    s = %{connected() | owner_death: :terminate}
    {s, effects} = command(s, :attach, {:attach, [owner: self()]})

    assert [{:watch_owner, _, owner_token}, {:io, request, {:request, _, :snapshot, %{}}, 100}] =
             effects

    assert {^s, []} = step(s, {:owner_down, owner_token - 1})
    {s, []} = step(s, {:owner_down, owner_token})
    assert s.owner == nil

    assert {_,
            [
              {:finish, :attach, {:ok, %Status{}}},
              {:io, _, {:request, _, :cancel, %{scope: :containment, reason: :owner_down}}, _}
            ]} =
             step(s, {:completed, request, {:ok, snapshot(2, 1), []}, :connected})
  end

  test "monitor ACK windows coalesce intermediate events but retain final notification" do
    {:ok, monitors, _} = Monitors.subscribe(%{}, :sub, self(), %Status{event_seq: 1})

    {monitors, []} =
      Monitors.notify(monitors, 2, %Event{tag: :started, snapshot: %Status{event_seq: 2}})

    {monitors, []} =
      Monitors.notify(monitors, 3, %Event{tag: :root_exited, snapshot: %Status{event_seq: 3}})

    assert {3, %Event{tag: :monitor_overrun}} = monitors.sub.pending
    final = %Event{tag: :finalized, snapshot: %Status{phase: :finalized, event_seq: 4}}
    {monitors, []} = Monitors.notify(monitors, 4, final)
    assert {:error, %Error{code: :invalid_spec}} = Monitors.acknowledge(monitors, :sub, self(), 3)

    assert {:ok, monitors, [{:notify, :sub, _, 4, ^final}]} =
             Monitors.acknowledge(monitors, :sub, self(), 1)

    assert {:ok, %{sub: %{outstanding: false}}, []} =
             Monitors.acknowledge(monitors, :sub, self(), 4)
  end

  test "read parser rejects inconsistent byte ranges and mismatched channel gaps" do
    frames = [%{kind: :output, payload: <<1, 7::64, "abc">>}]
    reply = %{"cursor" => "7", "next_cursor" => "10", "eof" => false}

    assert {:ok, %ReadResult{cursor: 7, next_cursor: 10, data: "abc"}} =
             Sub.Core.Delivery.parse(:stdout, 7, 3, reply, frames)

    assert {:error, %Error{code: :protocol_mismatch}} =
             Sub.Core.Delivery.parse(:stdout, 7, 2, reply, frames)

    gap = [
      %{
        kind: :gap,
        payload: %{"channel" => "stderr", "from" => "7", "to" => "10", "reason" => "discarded"}
      }
    ]

    assert {:error, %Error{code: :protocol_mismatch}} =
             Sub.Core.Delivery.parse(:stdout, 7, 3, reply, gap)
  end
end
