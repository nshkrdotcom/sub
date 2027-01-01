defmodule CombinedConsumer.RuntimeTest do
  use ExUnit.Case, async: true
  alias Sub.Runtime.Ledger

  test "a superseded timer cannot consume its successor in either session" do
    input = :deadline

    for {effects, session} <- [
          {SubCore.Effects.SessionEffects, Sub.Runtime.Session},
          {SubCore.Effects.SessionEffects, SubInd.Runtime.Session}
        ] do
      first = effects.interpret({:schedule, input, 60_000}, %{timers: %{}})
      state = effects.interpret({:schedule, input, 60_000}, first)
      stale = {:timeout, first.timers[input], {:client_timer, input}}
      assert {:noreply, ^state} = session.handle_info(stale, state)
      assert is_integer(Process.cancel_timer(state.timers[input]))
    end
  end

  test "unresolved Direct custody preserves exact debt and unrelated capacity" do
    {:ok, capacity} = Sub.Core.capacity(nil)

    row = %{
      actor: self(),
      bytes: 1,
      phase: :uncertain,
      unresolved_at: System.monotonic_time(:millisecond)
    }

    state = %{
      domain: :test,
      capacity: capacity,
      records: %{make_ref() => Map.put(row, :data, %{})},
      monitors: %{}
    }

    assert {:reply,
            %{
              oldest_unresolved_ms: age,
              safe_action: :inspect_original_custody,
              remaining: remaining,
              outstanding: 1,
              fenced?: false
            }, ^state} =
             Ledger.handle_call(:admission, nil, state)

    assert age >= 0
    assert remaining.active == capacity.max_active - 1
    assert remaining.records == capacity.max_records - 1
    assert remaining.bytes == capacity.bytes - 1
  end
end
