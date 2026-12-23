defmodule SubCore.AdmissionTest do
  use ExUnit.Case, async: true
  alias SubCore.{Channel, Slots}

  test "a stray wake cannot remove capacity and disconnect can still make progress" do
    table = Slots.new()
    state = %{admission: table}
    {wake, nil} = :ets.lookup_element(table, 61, 2)
    assert {:noreply, ^state} = Slots.consume(state, 61, wake, nil)
    for _ <- 1..60, do: assert({:ok, _} = Slots.async({self(), table}, :status, []))
    assert {:error, _} = Slots.async({self(), table}, :status, [])
    assert {:ok, _} = Slots.async({self(), table}, :disconnect_independent, [])
    assert_receive {:admitted, 61, ^wake}
  end

  test "only the binding owner can retire pending lanes" do
    mon = Process.monitor(self())
    ref = {__MODULE__, self(), nil, {self(), mon}}

    channel = %Channel{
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
