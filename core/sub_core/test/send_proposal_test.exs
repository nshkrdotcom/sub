defmodule SubCore.SendProposalTest do
  use ExUnit.Case, async: true
  alias SubCore.Wire
  @subject Wire.Frame.subject(%{namespace: <<1::128>>, id: <<2::128>>, incarnation: <<3::128>>})

  test "invalid encode and ACK preserve the original sequence and credit" do
    original = %{subject: @subject, request: 7, epoch: 2, event_pending: 11}
    context = :binary.copy(<<1>>, 48)

    assert {:error, :invalid_frame} =
             Wire.propose(original, :event_ack, %{event_seq: 12}, context)

    assert {:error, :invalid_frame} = Wire.propose(original, :removed, %{}, context)
    assert {:ok, frame, sent} = Wire.propose(original, :event_ack, %{event_seq: 11}, context)
    assert original == %{subject: @subject, request: 7, epoch: 2, event_pending: 11}
    assert sent.request == 8 and is_nil(sent.event_pending)
    assert {:ok, %{request: 8, payload: %{"event_seq" => 11}}} = Wire.decode(frame)
    # A proposal remains uncommitted until the product shell's accepted send.
    assert {:ok, _, retried} = Wire.propose(original, :event_ack, %{event_seq: 11}, context)
    assert retried == sent
  end

  test "one event credit cannot be overwritten or acknowledged by a stale epoch" do
    original = %{subject: @subject, request: 3, epoch: 2, event_pending: nil}
    event = %{subject: @subject, kind: :event, request: 0, epoch: 2, payload: %{"event_seq" => 1}}
    assert {:ok, _, received} = Wire.event(original, event)
    assert :error = Wire.event(received, event)
    assert :error = Wire.event(original, %{event | epoch: 1})
    assert :error = Wire.event(original, %{event | request: 1})
  end
end
