defmodule SubCore.Contract.Cursor do
  @moduledoc "A byte offset within a single session incarnation and channel."
  @max 18_446_744_073_709_551_615
  @chunk 65_536
  @credit 131_072

  defguard chunk(offset, n)
           when is_integer(offset) and offset >= 0 and n in 1..@chunk and offset <= @max - n

  defguard credit(offset, n)
           when is_integer(offset) and offset >= 0 and n in 1..@credit and offset <= @max - n

  @type t :: non_neg_integer()
  @spec parse(binary()) :: t()
  def parse(s) when is_binary(s) and byte_size(s) in 1..20 do
    n = String.to_integer(s)

    if n in 0..@max and Integer.to_string(n) == s,
      do: n,
      else: raise(ArgumentError)
  end
end
