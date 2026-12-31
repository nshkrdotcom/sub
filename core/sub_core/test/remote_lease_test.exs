defmodule SubCore.RemoteLeaseTest do
  use ExUnit.Case, async: true
  alias SubCore.RemoteLease

  @subject %{role: :control, generation: 0, namespace: <<1::128>>, id: <<2::128>>, incarnation: <<3::128>>}
  @connection %{epoch: 7, subject: @subject}
  @nonce String.duplicate("ab", 32)

  defp challenge(sequence, remaining, nonce \\ @nonce) do
    %{kind: :challenge, request: 0, epoch: 7, subject: @subject,
      payload: %{"challenge_seq" => sequence, "nonce" => nonce, "response_remaining_ms" => remaining}}
  end

  test "first proof and duplicate retain the original startup end" do
    original = RemoteLease.new(5_000, 1_050)
    assert {:ok, pending} = RemoteLease.challenge(original, challenge(1, 4_000), @connection, 1_000)
    assert {:ok, 1, %{challenge_seq: 1, nonce: @nonce}, 1_050} = RemoteLease.proof(pending)
    assert {:duplicate, ^pending} = RemoteLease.challenge(pending, challenge(1, 5_000), @connection, 1_040)
    assert {:expired, ^pending} = RemoteLease.challenge(pending, challenge(1, 5_000), @connection, 1_050)
    assert {:expired, ^original} = RemoteLease.challenge(original, challenge(1, 5_000), @connection, 1_050)
  end

  test "only the exact sent native PONG settles a proof and duplicates never renew" do
    {:ok, pending} = RemoteLease.challenge(RemoteLease.new(5_000, 10_000), challenge(1, 500), @connection, 100)
    pong = %{"challenge_seq" => 1, "lease_remaining_ms" => 5_000}
    assert :error = RemoteLease.receipt(pending, 1, pong, 101)
    sent = RemoteLease.sent(pending)
    assert :none = RemoteLease.proof(sent)
    assert :error = RemoteLease.receipt(sent, 2, pong, 101)
    assert :error = RemoteLease.receipt(sent, 1, Map.put(pong, "extra", true), 101)
    assert {:expired, ^sent} = RemoteLease.receipt(sent, 1, pong, 600)
    assert {:ok, accepted} = RemoteLease.receipt(sent, 1, pong, 599)
    assert accepted.last == 1 and accepted.pending == nil
    assert {:duplicate, ^accepted} = RemoteLease.challenge(accepted, challenge(1, 5_000), @connection, 90_000)
    assert :none = RemoteLease.proof(accepted)
    assert :error = RemoteLease.receipt(accepted, 1, pong, 90_001)
  end

  test "wrong subject, skipped sequence, reused nonce shape and queued expiry gain no proof" do
    state = RemoteLease.new(1_000, 2_000)
    assert :error = RemoteLease.challenge(state, %{challenge(1, 10) | epoch: 8}, @connection, 100)
    assert :error = RemoteLease.challenge(state, challenge(2, 10), @connection, 100)
    assert :error = RemoteLease.challenge(state, challenge(1, 1_001), @connection, 100)
    assert :error = RemoteLease.challenge(state, challenge(1, 10, String.duplicate("0", 64)), @connection, 100)
    {:ok, pending} = RemoteLease.challenge(state, challenge(1, 10), @connection, 100)
    assert :error = RemoteLease.challenge(pending, challenge(1, 10, String.duplicate("cd", 32)), @connection, 101)
    assert {:expired, ^pending} = RemoteLease.challenge(pending, challenge(1, 10), @connection, 110)
  end
end
