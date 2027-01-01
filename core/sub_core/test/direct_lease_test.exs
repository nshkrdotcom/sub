defmodule SubCore.Wire.DirectLeaseTest do
  use ExUnit.Case, async: true
  alias SubCore.Wire.DirectLease, as: Lease

  @link %{
    subject: %{
      role: :control,
      generation: 0,
      namespace: <<1::128>>,
      id: <<2::128>>,
      incarnation: <<3::128>>
    },
    epoch: 1
  }
  defp challenge(sequence, nonce, left) do
    Map.merge(@link, %{
      kind: :challenge,
      request: 0,
      payload: %{"challenge_seq" => sequence, "nonce" => nonce, "response_remaining_ms" => left}
    })
  end

  test "only an original pending proof and matching PONG establish renewal evidence" do
    nonce = String.duplicate("ab", 32)

    assert {:ok, state} =
             Lease.challenge(Lease.new(), @link, challenge(1, nonce, 1000), 100, 1000)

    refute state.proven?
    assert :error = Lease.pong(state, %{"challenge_seq" => 1, "lease_remaining_ms" => 1000}, 1000)
    sent = Lease.submitted(state)
    assert {:ok, repeated} = Lease.challenge(sent, @link, challenge(1, nonce, 1000), 900, 1000)
    assert repeated.pending.deadline == 1100

    assert :error =
             Lease.challenge(
               sent,
               @link,
               challenge(1, String.duplicate("cd", 32), 1000),
               900,
               1000
             )

    assert :error = Lease.pong(sent, %{"challenge_seq" => 2, "lease_remaining_ms" => 1000}, 1000)

    assert {:ok, proven} =
             Lease.pong(sent, %{"challenge_seq" => 1, "lease_remaining_ms" => 999}, 1000)

    assert %{proven?: true, pending: nil} = proven
    assert {:ok, ^proven} = Lease.challenge(proven, @link, challenge(1, nonce, 1000), 1000, 1000)
    assert :error = Lease.challenge(proven, @link, challenge(3, nonce, 1000), 1000, 1000)
  end

  test "a correlated safe Busy retries the same challenge under its original end" do
    assert {:ok, initial} =
             Lease.challenge(
               Lease.new(),
               @link,
               challenge(1, String.duplicate("01", 32), 5000),
               10,
               5000
             )

    retry = initial |> Lease.submitted() |> Lease.refused()
    assert {:ok, pending} = Lease.due(retry)
    assert pending.deadline == 5010 and pending.sequence == 1
    wrong_epoch = put_in(@link.epoch, 2)

    assert :error =
             Lease.challenge(retry, wrong_epoch, challenge(1, pending.nonce, 5000), 100, 5000)
  end
end
