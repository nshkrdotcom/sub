defmodule SubCore.Contract.Cursor do
  @moduledoc "A byte offset within a single session incarnation and channel."
  @type t :: non_neg_integer()
  @spec parse(binary()) :: t()
  def parse(s) when is_binary(s) and byte_size(s) in 1..20 do
    n = String.to_integer(s)

    if n in 0..18_446_744_073_709_551_615 and Integer.to_string(n) == s,
      do: n,
      else: raise(ArgumentError)
  end
end
