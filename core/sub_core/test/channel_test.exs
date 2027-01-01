defmodule SubCore.ChannelTest do
  use ExUnit.Case, async: true
  alias SubCore.Channel

  test "supplied owner and exact tickets govern lane retirement" do
    channel = Channel.new(:owner, :original_binding, :provider)
    assert {:ok, :control, :interrupt} = Channel.prepare(channel, :interrupt, :owner)
    pending = Channel.submitted(channel, :control, :interrupt, :original_ticket)
    assert {:error, :busy} = Channel.prepare(pending, :kill, :owner)
    assert {:error, :busy} = Channel.prepare(pending, :disconnect_independent, :owner)
    assert {:error, :unavailable} = Channel.prepare(pending, :status, :foreign)
    assert :unmatched = Channel.receive_reply(pending, {:sub_reply, :foreign, :ok}, :owner)

    assert {:ok, :interrupt, :ok, ^channel} =
             Channel.receive_reply(pending, {:sub_reply, :original_ticket, :ok}, :owner)

    assert {:lost, %{control: :interrupt}, %{ref: nil, pending: %{}}} =
             Channel.receive_reply(
               pending,
               {:sub_reply, :original_ticket, {:error, %{code: :stale_attachment}}},
               :owner
             )
  end
end
