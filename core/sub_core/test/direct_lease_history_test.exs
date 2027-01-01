defmodule SubCore.DirectLeaseHistoryTest do
  use ExUnit.Case, async: true
  alias SubCore.Wire.DirectLease

  test "duplicates cannot extend a challenge and only a submitted matching pong proves renewal" do
    identity = %{subject: "worker", epoch: 4}

    body = %{
      "challenge_seq" => 1,
      "nonce" => String.duplicate("ab", 32),
      "response_remaining_ms" => 20
    }

    frame = Map.merge(identity, %{kind: :challenge, request: 0, payload: body})

    assert :error =
             DirectLease.challenge(DirectLease.new(), identity, %{frame | epoch: 3}, 0, 100)

    {:ok, first} = DirectLease.challenge(DirectLease.new(), identity, frame, 10, 100)
    {:ok, repeated} = DirectLease.challenge(first, identity, frame, 15, 100)
    assert {:ok, %{deadline: 30}} = DirectLease.due(repeated)
    pong = %{"challenge_seq" => 1, "lease_remaining_ms" => 90}
    assert :error = DirectLease.pong(repeated, pong, 100)
    sent = DirectLease.submitted(repeated)
    assert :error = DirectLease.pong(sent, %{pong | "challenge_seq" => 2}, 100)
    assert {:ok, %{proven?: true} = renewed} = DirectLease.pong(sent, pong, 100)
    assert :error = DirectLease.pong(renewed, pong, 100)
    assert {:ok, ^renewed} = DirectLease.challenge(renewed, identity, frame, 31, 100)
  end
end
