defmodule SubCore.Host.ControlBridgeTest do
  use ExUnit.Case, async: true
  alias SubCore.Host.ControlBridge

  test "losing the owner after submission ends the wait without authorizing replay" do
    ticket = make_ref()

    owner =
      spawn_link(fn ->
        receive do
          {:bridge_send, _, ^ticket, _, "frame", _} -> :ok
        end
      end)

    task =
      Task.async(fn ->
        bridge = %{bridge_owner: owner, bridge_ref: ticket}
        ControlBridge.send_frame(bridge, "frame", System.monotonic_time(:millisecond) + 60_000)
      end)

    assert {:error, :send_uncertain} = Task.await(task)
  end
end
