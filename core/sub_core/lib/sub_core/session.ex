defmodule SubCore.Session do
  @moduledoc false
  def operation_name(value) when is_tuple(value), do: elem(value, 0)
  def operation_name(value), do: value
  def telemetry?(operation), do: operation not in [:read, :write, :ack, :op_status, :status]
  def stream_next(%{eof?: true}, _), do: :done
  def stream_next(%{next_cursor: cursor}, auto), do: {cursor, auto}
end
