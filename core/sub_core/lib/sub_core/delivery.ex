defmodule SubCore.Delivery do
  @moduledoc false
  alias SubCore.Contract.{Channel, Cursor, Error, ReadResult}

  def parse(channel, cursor, limit, [%{kind: kind, payload: payload}]) do
    code = Channel.code(channel)
    name = Atom.to_string(channel)
    result = %ReadResult{channel: channel, cursor: cursor, next_cursor: cursor}

    case {kind, payload} do
      {:output, <<^code, ^cursor::64, data::binary>>} when byte_size(data) in 1..limit//1 ->
        {:ok, %{result | next_cursor: cursor + byte_size(data), data: data}}

      {:gap, %{"channel" => ^name, "from" => from, "to" => to, "reason" => reason}}
      when reason in ["acknowledged", "drop_oldest", "output_quota"] ->
        next = Cursor.parse(to)

        if Cursor.parse(from) == cursor and next > cursor,
          do: {:ok, %{result | next_cursor: next, gap: {cursor, next, reason}}},
          else: invalid()

      {:stream_end,
       %{"channel" => ^name, "next_offset" => offset, "status" => status, "reason" => reason}}
      when {status, reason} in [
             {"eof", nil},
             {"truncated", "drain_timeout"},
             {"truncated", "read_failure"}
           ] ->
        if Cursor.parse(offset) == cursor, do: {:ok, %{result | eof?: true}}, else: invalid()

      _ ->
        invalid()
    end
  rescue
    _ -> invalid()
  end

  def parse(_, _, _, _), do: invalid()
  defp invalid, do: {:error, Error.new(:protocol_mismatch, :read)}
end
