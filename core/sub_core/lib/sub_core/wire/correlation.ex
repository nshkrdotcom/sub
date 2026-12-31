defmodule SubCore.Wire.Correlation do
  @moduledoc false

  # A lane admits one ordinary operation and, on control, one monotone stop
  # and one protected progress operation. Each entry owns the immutable
  # proposed connection/context and original watchdog token. Completion may
  # overtake another class; it may never consume that class's receipt.
  def class(kind) when kind in [:cancel, :kill], do: :stop
  def class(kind) when kind in [:ping, :unbind_data], do: :progress
  def class(_), do: :ordinary

  def available?(pending, kind) when length(pending) < 3 do
    selected = class(kind)
    Enum.all?(pending, fn {_, other, _, _} -> class(other) != selected end)
  end

  def available?(_, _), do: false

  def take(pending, %{request: request}) when is_integer(request) and request > 0 do
    case Enum.split_with(pending, fn {_, _, sent, _} -> sent.request == request end) do
      {[entry], rest} -> {:ok, entry, rest}
      _ -> :error
    end
  end

  def take(_, _), do: :error
end
