defmodule Sub.ClientTest do
  use ExUnit.Case, async: true
  alias Sub.Contract.{Error, Handle, Status}
  alias Sub.Core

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
        "event_seq" => seq,
        "accepted_input" => "0",
        "written_input" => "0",
        "stdin_closed" => false,
        "stdin_close_requested" => false,
        "control_request" => "none",
        "streams" => %{
          "stdout" => %{"ack" => "0", "earliest" => "0", "next" => "0", "eof" => false}
        },
        "retained_bytes" => 0
      },
      opts
    )
  end

  defp connected do
    %{
      new()
      | connection: %{generation: 1, epoch: 1},
        snapshot: Status.from_wire(snapshot(1, 1)),
        snapshot_generation: 1
    }
  end

  defp read(s), do: step(s, {:command, :reader, self(), {:read, :stdout, 0, 8}, 100})

  defp event(s, seq),
    do:
      step(
        s,
        {:event, 1, 1, %{"event_seq" => seq, "tag" => "snapshot", "snapshot" => snapshot(seq, 1)}}
      )

  defp busy(s, token),
    do: step(s, {:completed, token, {:error, Error.new(:busy, :read, :safe)}, :connected})

  test "parked read has no retry timer and wakes on the next native event" do
    {s, [{:io, token, {:request, 1, :credit, _}, 100}]} = read(connected())
    {s, []} = busy(s, token)
    assert Map.has_key?(s.waiting, :reader)
    {s, [{:io, ack, {:request, 1, :event_ack, %{event_seq: 2}}, _}]} = event(s, 2)

    {s, [{:io, _, {:request, 1, :credit, _}, 100}]} =
      step(s, {:completed, ack, {:ok, %{"event_seq" => 2}, []}, :connected})

    assert s.waiting == %{}
  end

  test "event arriving before a busy response cannot lose a wakeup" do
    {s, [{:io, token, _, _}]} = read(connected())
    {s, []} = event(s, 2)
    {s, [{:io, ack, {:request, 1, :event_ack, _}, _}]} = busy(s, token)
    assert s.waiting == %{}

    {_, [{:io, _, {:request, 1, :credit, _}, 100}]} =
      step(s, {:completed, ack, {:ok, %{"event_seq" => 2}, []}, :connected})
  end

  test "transport loss finishes a parked caller without reconnect or timer" do
    {s, [{:io, token, _, _}]} = read(connected())
    {s, []} = busy(s, token)
    {s, [{:finish, :reader, {:error, %Error{code: :guardian_lost}}}]} = step(s, {:down, 1})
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

  test "queued stop intent passes observations without interrupting a correlated request" do
    {s, [{:io, token, {:request, 1, :credit, _}, 100}]} = read(connected())
    {s, []} = step(s, {:command, :second, self(), {:read, :stderr, 0, 8}, 100})
    {s, []} = step(s, {:command, :stopper, self(), {:control, :cancel, []}, 100})
    assert Enum.map(s.queue, & &1.id) == [:stopper, :second]
    {_, [{:io, _, {:request, 1, :cancel, _}, 100}]} = busy(s, token)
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

  test "a successful START receipt after caller abandonment closes the session" do
    s = %{new() | spec: %{owner: nil, native: %{}}}
    {s, effects} = step(s, {:command, :starter, self(), :start, 100})
    {:io, token, {:connect, gen, false}, _} = List.last(effects)

    {s, effects} =
      step(s, {:completed, token, {:ok, snapshot(0, 1, %{"phase" => "prepared"}), 1}, :connected})

    {:io, start_token, {:request, ^gen, :start, _}, _} = List.last(effects)
    {s, []} = step(s, {:expire, :starter, :down}, 1)

    {s, effects} =
      step(s, {:completed, start_token, {:ok, snapshot(1, 1), []}, :connected}, 2)

    assert s.stopping?
    assert :stop in effects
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
end
