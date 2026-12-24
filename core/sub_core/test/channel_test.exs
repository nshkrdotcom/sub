defmodule SubCore.ChannelTest do
  use ExUnit.Case, async: true
  alias SubCore.Channel

  def bind(_), do: {:ok, :binding}
  def unbind(_), do: :ok
  def submit(_, op, _), do: {:ok, {:ticket, op}}

  test "interrupt is correlated and attachment disconnect is exclusive" do
    {:ok, channel} = Channel.bind(:handle, __MODULE__)
    assert {:ok, interrupt} = Channel.submit(channel, :interrupt, 100)
    assert {:error, :busy} = Channel.submit(interrupt, :disconnect_independent, 100)
    assert {:error, :busy} = Channel.submit(interrupt, :kill, 100)
    assert :unmatched = Channel.receive_reply(interrupt, {:sub_reply, :stale, :ok})

    assert {:ok, :interrupt, :ok, ^channel} =
             Channel.receive_reply(interrupt, {:sub_reply, {:ticket, :interrupt}, :ok})

    assert {:ok, closing} = Channel.submit(channel, :disconnect_independent, 100)
    assert {:error, :busy} = Channel.submit(closing, :status, 100)
    assert {:error, :unsupported} = Channel.submit(channel, :invented, 100)
  end
end
