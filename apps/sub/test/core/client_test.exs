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
      step(s, {:completed, ack, {:ok, %{}, []}, :connected})

    assert s.waiting == %{}
  end

  test "event arriving before a busy response cannot lose a wakeup" do
    {s, [{:io, token, _, _}]} = read(connected())
    {s, []} = event(s, 2)
    {s, [{:io, ack, {:request, 1, :event_ack, _}, _}]} = busy(s, token)
    assert s.waiting == %{}

    {_, [{:io, _, {:request, 1, :credit, _}, 100}]} =
      step(s, {:completed, ack, {:ok, %{}, []}, :connected})
  end

  test "transport loss finishes a parked caller without reconnect or timer" do
    {s, [{:io, token, _, _}]} = read(connected())
    {s, []} = busy(s, token)
    {s, [{:finish, :reader, {:error, %Error{code: :guardian_lost}}}]} = step(s, {:down, 1})
    assert s.waiting == %{}
    assert s.connection == nil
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
end
