defmodule SubCore.Contract.ReadResult do
  @moduledoc """
  One bounded read. Neither a gap nor an end marker acknowledges data.

  `eof?` means the channel ended. On that marker, `truncation` is nil for
  normal EOF, `:drain_timeout` for an expired drain or `:read_failure` for a
  failed native read. Earlier gaps can still make the final output incomplete.
  """
  defstruct [:channel, :cursor, :next_cursor, :truncation, data: <<>>, eof?: false, gap: nil]
  @type t :: %__MODULE__{}

  @doc false
  def truncation!("eof", nil), do: nil
  def truncation!("truncated", "drain_timeout"), do: :drain_timeout
  def truncation!("truncated", "read_failure"), do: :read_failure
  def truncation!(_, _), do: raise(ArgumentError)
end
