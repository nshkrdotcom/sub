defmodule SubCore.Contract.WriteReceipt do
  @moduledoc "Native acceptance of bounded stdin bytes, not application consumption."
  alias SubCore.Contract.Cursor
  defstruct [:op_id, :input_offset, :accepted_bytes, :written_bytes, :state]
  @type t :: %__MODULE__{}

  def decode(m, <<_::128>> = op) do
    with %{
           "op_id" => id,
           "input_offset" => offset,
           "accepted_bytes" => n,
           "written_bytes" => k,
           "state" => state,
           "completion_unconfirmed" => flag
         } <- m,
         true <-
           Base.encode16(op, case: :lower) == id and n in 1..65_536 and is_integer(k) and k >= 0 and
             k <= n,
         offset = Cursor.parse(offset),
         true <- offset + n <= 18_446_744_073_709_551_615,
         state when not is_nil(state) <- progress(state, k == n, flag) do
      {:ok,
       %__MODULE__{
         op_id: op,
         input_offset: offset,
         accepted_bytes: n,
         written_bytes: k,
         state: state
       }}
    else
      _ -> :error
    end
  rescue
    _ -> :error
  end

  # One native writer. Seeing a later accepted interval proves every earlier
  # interval completed. Only the highest receipt can still be pending.
  def observe(nil, next), do: {:ok, next}

  def observe(%{op_id: id} = prev, %{op_id: id} = next) do
    if prev == next or
         (prev.state == :accepted and prev.input_offset == next.input_offset and
            prev.accepted_bytes == next.accepted_bytes and
            prev.written_bytes <= next.written_bytes),
       do: {:ok, next},
       else: :error
  end

  def observe(prev, next) do
    cond do
      next.input_offset + next.accepted_bytes <= prev.input_offset and next.state == :written ->
        {:ok, prev}

      prev.input_offset + prev.accepted_bytes <= next.input_offset and
          prev.state in [:written, :accepted] ->
        {:ok, next}

      true ->
        :error
    end
  end

  defp progress("accepted", false, false), do: :accepted
  defp progress("written", true, false), do: :written
  defp progress("partial", false, false), do: :partial
  defp progress("unknown", false, true), do: :unknown
  defp progress(_, _, _), do: nil
end
