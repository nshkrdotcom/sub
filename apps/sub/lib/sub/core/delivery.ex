defmodule Sub.Core.Delivery do
  @moduledoc false
  def read_decision(snapshot, channel, cursor) do
    case snapshot[Atom.to_string(channel)] do
      nil ->
        :absent

      %{"earliest" => first, "next" => last, "eof" => eof} ->
        cond do
          cursor < String.to_integer(first) -> :gap
          cursor < String.to_integer(last) -> :data
          cursor > String.to_integer(last) -> :invalid_cursor
          eof -> :eof
          true -> :pending
        end
    end
  end
end
