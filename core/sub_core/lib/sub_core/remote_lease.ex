defmodule SubCore.RemoteLease do
  @moduledoc false
  # Policy only. A challenge grants no authority until the native owner returns
  # its exact PONG. Repeated observations retain the first response deadline.
  def new(lease_ms, startup_end) when lease_ms in 1000..60_000 and is_integer(startup_end),
    do: %{lease_ms: lease_ms, startup_end: startup_end, last: 0, accepted: nil, pending: nil}

  def challenge(s, %{kind: :challenge, request: 0, epoch: epoch, subject: subject,
        payload: %{"challenge_seq" => sequence, "nonce" => nonce, "response_remaining_ms" => left} = value},
        %{epoch: epoch, subject: subject}, now)
      when epoch > 0 and map_size(value) == 3 and is_integer(sequence) and sequence > 0 and
           is_integer(left) and left > 0 and is_integer(now) do
    cond do
      left > s.lease_ms or not nonce?(nonce) -> :error
      s.pending && s.pending.sequence == sequence && s.pending.nonce == nonce ->
        if now < s.pending.deadline, do: {:duplicate, s}, else: {:expired, s}
      s.accepted == {sequence, nonce} -> {:duplicate, s}
      s.pending || sequence != s.last + 1 -> :error
      true ->
        deadline = if sequence == 1, do: min(now + left, s.startup_end), else: now + left
        if now < deadline,
          do: {:ok, %{s | pending: %{sequence: sequence, nonce: nonce, deadline: deadline, sent?: false}}},
          else: {:expired, s}
    end
  end
  def challenge(_, _, _, _), do: :error

  def proof(%{pending: %{sent?: false} = p}),
    do: {:ok, p.sequence, %{challenge_seq: p.sequence, nonce: p.nonce}, p.deadline}
  def proof(_), do: :none
  def sent(%{pending: p} = s), do: %{s | pending: %{p | sent?: true}}

  def receipt(%{pending: %{sent?: true, sequence: sequence, nonce: nonce, deadline: deadline}} = s,
        sequence, %{"challenge_seq" => sequence, "lease_remaining_ms" => left} = value, now)
      when map_size(value) == 2 and is_integer(left) and left > 0 do
    cond do
      left > s.lease_ms -> :error
      now >= deadline -> {:expired, s}
      true -> {:ok, %{s | last: sequence, accepted: {sequence, nonce}, pending: nil}}
    end
  end
  def receipt(_, _, _, _), do: :error
  defp nonce?(value), do: is_binary(value) and byte_size(value) == 64 and
    value != String.duplicate("0", 64) and Regex.match?(~r/\A[0-9a-f]{64}\z/, value)
end
