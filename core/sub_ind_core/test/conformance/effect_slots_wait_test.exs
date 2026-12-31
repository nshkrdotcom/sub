defmodule SubInd.SlotsWaitTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  alias SubInd.Runtime.Slots

  test "local expiry retains the same ticket and preserves a known rejection" do
    operation = <<6::128>>

    ticket =
      {:sub_ticket, self(), self(), {make_ref(), operation},
       System.monotonic_time(:millisecond) + 5000}

    assert {:error,
            %Error{
              code: :timeout,
              stage: :await,
              retry: :reconcile,
              operation_id: ^operation,
              detail: %{scope: :local_wait}
            }} = Slots.await(ticket, 0)

    rejected = {:error, Error.new(:invalid_spec, :start, :never)}
    send(self(), {:sub_reply, ticket, rejected})
    assert Slots.await(ticket, 0) == rejected
    send(self(), {:sub_reply, ticket, :completed})
    assert Slots.await(ticket, 0) == :completed
    refute_received {:DOWN, _, :process, _, _}
  end

  test "unrelated replies and monitor signals are not consumed" do
    target =
      spawn(fn ->
        receive do
          :stop -> :ok
        end
      end)

    ticket =
      {:sub_ticket, self(), target, {make_ref(), <<7::128>>},
       System.monotonic_time(:millisecond) + 5000}

    other = make_ref()
    send(self(), {:sub_reply, other, :stale})
    send(self(), {:DOWN, other, :process, self(), :unrelated})
    Process.exit(target, :kill)
    assert {:error, %Error{code: :guardian_lost, stage: :request}} = Slots.await(ticket, 5000)
    assert_received {:sub_reply, ^other, :stale}
    assert_received {:DOWN, ^other, :process, _, :unrelated}
  end
end
