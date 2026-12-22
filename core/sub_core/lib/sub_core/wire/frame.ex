defmodule SubCore.Wire.Frame do
  @moduledoc false
  alias SubCore.Wire.Codec

  @kinds %{
    hello: 1,
    challenge: 2,
    auth: 3,
    attached: 4,
    snapshot: 5,
    snapshot_reply: 6,
    start: 0x10,
    write: 0x11,
    close_stdin: 0x12,
    op_status: 0x13,
    interrupt: 0x14,
    terminate: 0x15,
    kill: 0x16,
    cancel: 0x17,
    resize: 0x18,
    stats: 0x19,
    release: 0x1A,
    credit: 0x20,
    output: 0x21,
    ack: 0x22,
    gap: 0x23,
    stream_end: 0x24,
    event: 0x25,
    event_ack: 0x26,
    ping: 0x30,
    pong: 0x31,
    reply: 0x32,
    error: 0x33
  }
  @reverse Map.new(@kinds, fn {k, v} -> {v, k} end)
  @raw [:write, :credit, :output, :ack]
  @async [:event]
  @max 262_144
  @max_cursor 18_446_744_073_709_551_615
  def packet_limit, do: @max

  def encode(kind, req, epoch, payload, ctx)
      when is_integer(req) and req >= 0 and req <= 18_446_744_073_709_551_615 and
             is_integer(epoch) and epoch >= 0 and epoch <= 18_446_744_073_709_551_615 do
    with {:ok, code} <- Map.fetch(@kinds, kind),
         true <- req != 0 or kind in @async,
         true <- kind not in @async or req == 0,
         {:ok, p} <- payload(kind, payload),
         true <- byte_size(p) + 72 <= @max,
         true <- valid_context?(ctx) do
      {:ok, <<2, code, 1::16, req::64, epoch::64, 0::32, ctx::binary, p::binary>>}
    else
      _ -> {:error, :invalid_frame}
    end
  end

  def encode(_, _, _, _, _), do: {:error, :invalid_frame}

  def decode(<<2, code, 1::16, req::64, epoch::64, 0::32, ctx::binary-size(48), p::binary>> = b)
      when byte_size(b) <= @max do
    with true <- valid_context?(ctx),
         {:ok, kind} <- Map.fetch(@reverse, code),
         true <- req != 0 or kind in @async,
         true <- kind not in @async or req == 0,
         {:ok, payload} <- decode_payload(kind, p) do
      {:ok, %{kind: kind, request: req, epoch: epoch, context: ctx, payload: payload}}
    else
      _ -> {:error, :invalid_frame}
    end
  end

  def decode(_), do: {:error, :invalid_frame}

  defp valid_context?(<<t::128, s::64, _::64, a::128>>), do: t != 0 and s != 0 and a != 0
  defp valid_context?(_), do: false
  defdelegate channel(channel), to: SubCore.Contract.Channel, as: :code

  defp payload(:start, {:encoded, data}) when is_binary(data) do
    case Codec.decode(data) do
      {:ok, %{"op_id" => _, "spec_digest" => _, "spec" => spec}} when is_map(spec) -> {:ok, data}
      _ -> {:error, :invalid_frame}
    end
  end

  defp payload(kind, data) when kind in @raw, do: decode_payload(kind, data)
  defp payload(_, data), do: Codec.encode(data)

  defp decode_payload(:write, <<_::128, offset::64, data::binary>> = b)
       when byte_size(data) in 1..65_536 and offset <= @max_cursor - byte_size(data),
       do: {:ok, b}

  defp decode_payload(:output, <<ch, offset::64, data::binary>> = b)
       when ch in 1..2 and byte_size(data) in 1..65_536 and
              offset <= @max_cursor - byte_size(data),
       do: {:ok, b}

  defp decode_payload(:credit, <<ch, offset::64, n::32>> = b)
       when ch in 1..2 and n in 1..131_072 and offset <= @max_cursor - n,
       do: {:ok, b}

  defp decode_payload(:ack, <<ch, _::64>> = b) when ch in 1..2, do: {:ok, b}
  defp decode_payload(kind, _) when kind in @raw, do: {:error, :invalid_frame}
  defp decode_payload(_, p), do: Codec.decode(p)
end
