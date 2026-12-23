defmodule CombinedConsumer.RuntimeTest do
  use ExUnit.Case, async: true

  test "a superseded timer cannot consume its successor in either session" do
    input = :deadline
    first = SubCore.Session.interpret({:schedule, input, 60_000}, %{timers: %{}})
    state = SubCore.Session.interpret({:schedule, input, 60_000}, first)
    stale = {:timeout, first.timers[input], {:client_timer, input}}

    for session <- [Sub.Runtime.Session, SubInd.Runtime.Session] do
      assert {:noreply, ^state} = session.handle_info(stale, state)
    end

    assert is_integer(Process.cancel_timer(state.timers[input]))
  end

  test "unresolved Direct custody survives a fence as debt with no remaining capacity" do
    count = :atomics.new(1, signed: false)
    :atomics.put(count, 1, 1)
    {:ok, capacity} = Sub.Core.capacity(nil)

    state = %{
      capacity: capacity,
      count: count,
      slots: %{},
      poisoned?: false,
      uncertain: %{self() => System.monotonic_time(:millisecond)}
    }

    assert {:reply, %{oldest_unresolved_ms: age, safe_action: :inspect_unresolved}, _} =
             Sub.Runtime.Ledger.handle_call(:admission, nil, state)

    assert age >= 0

    assert {:reply,
            %{
              fenced?: true,
              outstanding: 1,
              remaining: %{active: 0, records: 0, bytes: 0},
              safe_action: :verify_custody_before_restart
            }, _} =
             Sub.Runtime.Ledger.handle_call(:admission, nil, %{state | poisoned?: true})
  end
end
