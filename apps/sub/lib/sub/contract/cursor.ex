defmodule Sub.Contract.Cursor do
  @moduledoc "A byte offset within a single session incarnation and channel."
  @type t :: non_neg_integer()
  @spec parse(binary() | integer()) :: t()
  def parse(n) when is_integer(n) and n >= 0, do: n
  def parse(s) when is_binary(s), do: String.to_integer(s)
end
