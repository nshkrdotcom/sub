defmodule SubCore.Wire.DirectLease do
  @moduledoc false

  # This state is only a controller's obligation to echo a native challenge.
  # It is not lease authority. Only the matching native PONG is evidence of
  # renewal; socket activity, START, data traffic and timers cannot renew it.
  def new, do: %{sequence: 0, nonce: nil, pending: nil, proven?: false}

  def challenge(
        state,
        %{subject: subject, epoch: epoch},
        %{kind: :challenge, request: 0, subject: subject, epoch: epoch, payload: body},
        now,
        lease_ms
      )
      when epoch > 0 and is_integer(now) and is_integer(lease_ms) do
    with true <-
           is_map(body) and
             Enum.sort(Map.keys(body)) == ~w(challenge_seq nonce response_remaining_ms),
         sequence when is_integer(sequence) and sequence > 0 <- body["challenge_seq"],
         nonce when is_binary(nonce) <- body["nonce"],
         {:ok, <<_::256>>} <- Base.decode16(nonce, case: :lower),
         left when is_integer(left) and left > 0 and left <= lease_ms <-
           body["response_remaining_ms"] do
      accept(state, sequence, nonce, now + left)
    else
      _ -> :error
    end
  end

  def challenge(_, _, _, _, _), do: :error

  defp accept(
         %{pending: %{sequence: sequence, nonce: nonce} = pending} = state,
         sequence,
         nonce,
         ending
       ),
       do: {:ok, %{state | pending: %{pending | deadline: min(pending.deadline, ending)}}}

  defp accept(
         %{pending: nil, sequence: sequence, nonce: nonce} = state,
         sequence,
         nonce,
         _ending
       ),
       do: {:ok, state}

  defp accept(%{pending: nil, sequence: previous} = state, sequence, nonce, ending)
       when sequence == previous + 1,
       do:
         {:ok,
          %{
            state
            | pending: %{sequence: sequence, nonce: nonce, deadline: ending, submitted?: false}
          }}

  defp accept(_, _, _, _), do: :error

  def due(%{pending: %{submitted?: false} = pending}), do: {:ok, pending}
  def due(_), do: :none

  def submitted(%{pending: pending} = state),
    do: %{state | pending: %{pending | submitted?: true}}

  def refused(%{pending: pending} = state), do: %{state | pending: %{pending | submitted?: false}}

  def pong(
        %{pending: %{submitted?: true, sequence: sequence, nonce: nonce}} = state,
        %{"challenge_seq" => sequence, "lease_remaining_ms" => left} = body,
        lease_ms
      )
      when map_size(body) == 2 and is_integer(left) and left > 0 and left <= lease_ms,
      do: {:ok, %{state | sequence: sequence, nonce: nonce, pending: nil, proven?: true}}

  def pong(_, _, _), do: :error
end
