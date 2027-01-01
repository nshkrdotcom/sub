defmodule SubInd.EffectAdmissionTest do
  use ExUnit.Case, async: true
  alias SubInd.Channel
  alias SubCore.Effects.Slots
  alias SubCore.Channel, as: ChannelPolicy
  alias SubCore.Contract.Error

  test "expired live submissions retain eligible capacity until consumed" do
    table = Slots.new()
    state = %{admission: table}
    {wake, nil} = :ets.lookup_element(table, 61, 2)
    assert {:noreply, ^state} = Slots.consume(state, 61, wake, nil)
    opts = [timeout: 60_000]
    for _ <- 1..60, do: assert({:ok, _} = Slots.async({self(), table}, :status, opts))

    assert {:error, %Error{code: :busy, retry: :safe}} =
             Slots.async({self(), table}, :status, opts)

    for _ <- 1..3,
        do: assert({:ok, _} = Slots.async({self(), table}, :disconnect_independent, opts))

    assert_receive {:admitted, 61, ^wake}

    assert {:error, %Error{code: :busy, retry: :safe}} =
             Slots.async({self(), table}, :disconnect_independent, opts)

    assert {:ok, cancellation} = Slots.async({self(), table}, {:control, :cancel, []}, opts)
    assert_receive {:admitted, 64, stop_wake}

    # Hold every wake and move only the unclaimed deadlines past expiry.
    # The live caller still owns each envelope; no clock wait is needed.
    expired = System.monotonic_time(:millisecond) - 1

    for {slot, claim, {from, op, _}} <- :ets.tab2list(table),
        do: :ets.insert(table, {slot, claim, {from, op, expired}})

    rows = :ets.tab2list(table) |> Enum.sort()
    assert length(rows) == 64

    assert {:error, %Error{code: :busy, stage: :request, retry: :safe}} =
             Slots.async({self(), table}, {:control, :kill, []}, opts)

    assert Enum.sort(:ets.tab2list(table)) == rows

    assert {:noreply, ^state} =
             Slots.consume(state, 64, stop_wake, fn _, _, _, _, _ ->
               flunk("an expired request must not reach the admission callback")
             end)

    assert_receive {:sub_reply, ^cancellation,
                    {:error, %Error{code: :timeout, stage: :request, retry: :safe}}}

    assert {:ok, _} = Slots.async({self(), table}, {:control, :kill, []}, opts)
  end

  test "only the binding owner can retire pending lanes" do
    mon = Process.monitor(self())
    ref = {__MODULE__, self(), nil, {self(), mon}}

    channel = %ChannelPolicy{
      owner: self(),
      ref: ref,
      provider: __MODULE__,
      pending: %{start: {1, :start}, event: {2, :notice}}
    }

    assert {:error, :unavailable} = Task.async(fn -> Channel.unbind(channel) end) |> Task.await()
    assert :unmatched = Channel.receive_reply(channel, {:sub_reply, 3, :ok})

    assert {:lost, %{start: :start, event: :notice}, retired} =
             Channel.receive_reply(channel, {:sub_reply, 2, {:error, %{code: :stale_attachment}}})

    assert retired.pending == %{}
    assert :unmatched = Channel.handle_down(retired, {:DOWN, mon, :process, self(), :normal})
    assert :ok = Channel.unbind(retired)
  end

  def unbind({_, _, _, {_, mon}}), do: Process.demonitor(mon, [:flush])

end
