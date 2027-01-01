defmodule SubCore.Wire.Frame do
  @moduledoc false
  alias SubCore.Wire.Codec
  require SubCore.Contract.Cursor, as: Cursor

  @kinds %{
    hello: 1,
    challenge: 2,
    auth: 3,
    attached: 4,
    snapshot: 5,
    snapshot_reply: 6,
    data_offer: 7,
    bind_data: 8,
    unbind_data: 9,
    start: 0x10,
    write: 0x11,
    close_stdin: 0x12,
    op_status: 0x13,
    interrupt: 0x14,
    kill: 0x16,
    cancel: 0x17,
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
    reply: 0x32
  }
  @reverse Map.new(@kinds, fn {k, v} -> {v, k} end)
  @raw [:write, :credit, :output, :ack]
  @max 262_144
  @data_max 65_688
  @metadata_max 4096
  @control [
    :hello,
    :challenge,
    :auth,
    :attached,
    :snapshot,
    :snapshot_reply,
    :data_offer,
    :bind_data,
    :unbind_data,
    :start,
    :op_status,
    :interrupt,
    :kill,
    :cancel,
    :release,
    :event,
    :event_ack,
    :ping,
    :pong,
    :reply
  ]
  @data [
    :hello,
    :attached,
    :write,
    :close_stdin,
    :op_status,
    :credit,
    :output,
    :ack,
    :gap,
    :stream_end,
    :reply
  ]
  @protected [:challenge, :ping, :pong, :unbind_data, :cancel, :kill]
  @u64 18_446_744_073_709_551_615
  def packet_limit, do: @max
  def packet_limit(:control), do: @max
  def packet_limit(:data), do: @data_max
  def metadata_limit, do: @metadata_max

  def subject(
        %{namespace: namespace, id: id, incarnation: incarnation},
        role \\ :control,
        generation \\ 0
      ),
      do: %{
        role: role,
        generation: generation,
        namespace: namespace,
        id: id,
        incarnation: incarnation
      }

  def encode(kind, req, epoch, payload, ctx, subject)
      when is_integer(req) and req in 0..@u64 and is_integer(epoch) and epoch in 0..@u64 do
    with {:ok, code} <- Map.fetch(@kinds, kind),
         true <- valid_subject?(subject),
         true <- allowed?(subject.role, kind),
         true <- sequence?(kind, req, epoch, subject.role),
         {:ok, p} <- payload(kind, payload),
         true <- fits?(subject.role, kind, epoch, byte_size(p) + 128),
         true <- valid_context?(ctx) do
      role = if subject.role == :control, do: 0, else: 1

      {:ok,
       <<3, code, role, 0, req::64, epoch::64, subject.generation::64,
         subject.namespace::binary-size(16), subject.id::binary-size(16),
         subject.incarnation::binary-size(16), 0::32, ctx::binary, p::binary>>}
    else
      _ -> {:error, :invalid_frame}
    end
  end

  def encode(_, _, _, _, _, _), do: {:error, :invalid_frame}

  def decode(
        <<3, code, role, 0, req::64, epoch::64, generation::64, namespace::binary-size(16),
          id::binary-size(16), incarnation::binary-size(16), 0::32, ctx::binary-size(48),
          p::binary>> = bytes
      )
      when role in 0..1 do
    selected = if role == 0, do: :control, else: :data

    subject = %{
      role: selected,
      generation: generation,
      namespace: namespace,
      id: id,
      incarnation: incarnation
    }

    with true <- valid_subject?(subject) and valid_context?(ctx),
         {:ok, kind} <- Map.fetch(@reverse, code),
         true <- allowed?(selected, kind) and sequence?(kind, req, epoch, selected),
         true <- fits?(selected, kind, epoch, byte_size(bytes)),
         {:ok, payload} <- decode_payload(kind, p) do
      {:ok,
       %{kind: kind, request: req, epoch: epoch, subject: subject, context: ctx, payload: payload}}
    else
      _ -> {:error, :invalid_frame}
    end
  end

  def decode(_), do: {:error, :invalid_frame}
  defp allowed?(:control, kind), do: kind in @control
  defp allowed?(:data, kind), do: kind in @data
  defp allowed?(_, _), do: false
  defp sequence?(:event, req, epoch, :control), do: req == 0 and epoch > 0
  defp sequence?(:challenge, 0, epoch, :control), do: epoch > 0
  defp sequence?(_, 0, _, _), do: false
  defp sequence?(_, _, 0, :data), do: false
  defp sequence?(_, _, _, _), do: true
  defp fits?(_, _, 0, size), do: size <= @metadata_max
  defp fits?(:data, kind, _, size) when kind in [:write, :output], do: size <= @data_max
  defp fits?(:data, _, _, size), do: size <= @metadata_max
  defp fits?(:control, kind, _, size) when kind in @protected, do: size <= @metadata_max
  defp fits?(:control, _, _, size), do: size <= @max

  defp valid_subject?(
         %{
           role: role,
           generation: generation,
           namespace: <<n::128>>,
           id: <<s::128>>,
           incarnation: <<i::128>>
         } = subject
       )
       when map_size(subject) == 5 do
    n > 0 and s > 0 and i > 0 and
      ((role == :control and generation == 0) or
         (role == :data and is_integer(generation) and generation in 1..@u64))
  end

  defp valid_subject?(_), do: false

  defp valid_context?(<<t::128, s::64, _::64, a::128>>), do: t != 0 and s != 0 and a != 0
  defp valid_context?(_), do: false
  defdelegate channel(channel), to: SubCore.Contract.Channel, as: :code

  defp payload(:start, {:encoded, data}) when is_binary(data) do
    case Codec.decode(data) do
      {:ok, %{"op_id" => _, "spec_digest" => _, "spec" => spec}} when is_map(spec) -> {:ok, data}
      _ -> {:error, :invalid_frame}
    end
  end

  defp payload(:close_stdin, data) when data != %{}, do: {:error, :invalid_frame}
  defp payload(kind, data) when kind in @raw, do: decode_payload(kind, data)
  defp payload(_, data), do: Codec.encode(data)

  defp decode_payload(:write, <<_::128, offset::64, data::binary>> = b)
       when Cursor.chunk(offset, byte_size(data)),
       do: {:ok, b}

  defp decode_payload(:output, <<ch, offset::64, data::binary>> = b)
       when ch in 1..2 and Cursor.chunk(offset, byte_size(data)),
       do: {:ok, b}

  defp decode_payload(:credit, <<ch, offset::64, n::32>> = b)
       when ch in 1..2 and Cursor.credit(offset, n),
       do: {:ok, b}

  defp decode_payload(:ack, <<ch, _::64>> = b) when ch in 1..2, do: {:ok, b}
  defp decode_payload(kind, _) when kind in @raw, do: {:error, :invalid_frame}

  defp decode_payload(:close_stdin, p) do
    with {:ok, value} when value == %{} <- Codec.decode(p),
         do: {:ok, value},
         else: (_ -> {:error, :invalid_frame})
  end

  defp decode_payload(_, p), do: Codec.decode(p)
end
