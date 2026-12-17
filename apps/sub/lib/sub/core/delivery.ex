defmodule Sub.Core.Delivery do
  @moduledoc false
  # The only client cursor evidence is what was actually returned to a caller.
  # Native credit and ACK acceptance remain authoritative.
  def native_ack(snapshot, channel) do
    with %Sub.Contract.Status{streams: streams} when is_map(streams) <- snapshot,
         %{"ack" => ack} <- Map.get(streams, Atom.to_string(channel)) do
      Sub.Contract.Cursor.parse(ack)
    else
      _ -> 0
    end
  end

  def note(delivered, snapshot, channel, {:ok, %Sub.Contract.ReadResult{} = r}) do
    prefix = max(Map.get(delivered, channel, 0), native_ack(snapshot, channel))

    if r.cursor <= prefix,
      do: Map.put(delivered, channel, max(prefix, r.next_cursor)),
      else: delivered
  end

  def note(delivered, _, _, _), do: delivered

  def parse(channel, cursor, limit, r, frames) do
    alias Sub.Contract.{Channel, Cursor, Error, ReadResult}
    ch = Channel.code(channel)
    name = Atom.to_string(channel)

    with ^cursor <- Cursor.parse(r["cursor"]),
         next when is_integer(next) and next >= cursor and next <= 18_446_744_073_709_551_615 <-
           Cursor.parse(r["next_cursor"]) do
      case Enum.reject(frames, &(&1.kind == :reply)) do
        [%{kind: :output, payload: <<^ch, ^cursor::64, data::binary>>}]
        when next == cursor + byte_size(data) and byte_size(data) > 0 and byte_size(data) <= limit ->
          if r["eof"] == false,
            do:
              {:ok, %ReadResult{channel: channel, cursor: cursor, next_cursor: next, data: data}},
            else: {:error, Error.new(:protocol_mismatch, :read)}

        [
          %{
            kind: :gap,
            payload: %{"channel" => ^name, "from" => from, "to" => to, "reason" => reason}
          }
        ]
        when next > cursor and is_binary(reason) ->
          if Cursor.parse(from) == cursor and Cursor.parse(to) == next and r["eof"] == false,
            do:
              {:ok,
               %ReadResult{
                 channel: channel,
                 cursor: cursor,
                 next_cursor: next,
                 gap: {cursor, next, reason}
               }},
            else: {:error, Error.new(:protocol_mismatch, :read)}

        [%{kind: :stream_end, payload: %{"channel" => ^name, "next_offset" => offset}}]
        when next == cursor ->
          if Cursor.parse(offset) == next and r["eof"] == true,
            do:
              {:ok, %ReadResult{channel: channel, cursor: cursor, next_cursor: next, eof?: true}},
            else: {:error, Error.new(:protocol_mismatch, :read)}

        _ ->
          {:error, Error.new(:protocol_mismatch, :read)}
      end
    else
      _ -> {:error, Error.new(:protocol_mismatch, :read)}
    end
  rescue
    _ -> {:error, Sub.Contract.Error.new(:protocol_mismatch, :read)}
  end
end
