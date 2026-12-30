defmodule SubCore.Wire do
  @moduledoc false
  defdelegate encode(kind, request, epoch, payload, ctx), to: SubCore.Wire.Frame
  defdelegate decode(frame), to: SubCore.Wire.Frame
  defdelegate channel(channel), to: SubCore.Wire.Frame
  alias SubCore.Contract.Error
  # Proposal is pure: callers commit this connection only after accepted send.
  def propose(conn, kind, payload, context) do
    with true <-
           kind != :event_ack or
             (is_integer(conn.event_pending) and payload[:event_seq] == conn.event_pending),
         {:ok, frame} <- encode(kind, conn.request + 1, conn.epoch, payload, context) do
      sent = Map.merge(conn, %{request: conn.request + 1, context: context})
      {:ok, frame, if(kind == :event_ack, do: %{sent | event_pending: nil}, else: sent)}
    else
      _ -> {:error, :invalid_frame}
    end
  end

  def event(conn, frame) when is_binary(frame) do
    with {:ok, decoded} <- decode(frame), do: event(conn, decoded)
  end

  def event(
        %{event_pending: nil, epoch: epoch} = conn,
        %{kind: :event, request: 0, epoch: epoch, payload: %{"event_seq" => seq} = value}
      )
      when epoch > 0 and is_integer(seq) and seq >= 0,
      do: {:ok, value, %{conn | event_pending: seq}}

  def event(_, _), do: :error

  # Never skip an unexpected kind, epoch or request ID to reach a later reply.
  def response(%{context: a} = conn, _, %{context: b}) when a != b, do: mismatch(conn)

  def response(conn, kind, %{request: req, epoch: epoch} = f)
      when req == conn.request do
    decode_response(conn, kind, f, epoch)
  end

  def response(conn, _, _), do: mismatch(conn)

  defp decode_response(conn, :hello, %{kind: :attached, payload: value} = f, 1)
       when is_map(value),
       do: {:ok, value, [f], conn}

  defp decode_response(%{epoch: epoch} = conn, kind, f, epoch) do
    case {kind, f.kind, f.payload} do
      {:snapshot, :snapshot_reply, value} when is_map(value) ->
        {:ok, value, [f], conn}

      {:ping, :pong, value} ->
        {:ok, value, [f], conn}

      {:credit, delivery, value}
      when delivery in [:output, :gap, :stream_end] ->
        {:ok, value, [f], conn}

      {_, :reply, %{"status" => "error", "error" => error}}
      when is_map(error) ->
        {:error, Error.from_wire(error), conn}

      {kind, :reply, %{"status" => "ok", "result" => value}}
      when kind not in [:hello, :snapshot, :ping, :credit] and
             is_map(value) ->
        {:ok, value, [f], conn}

      _ ->
        mismatch(conn)
    end
  end

  defp decode_response(conn, _, _, _), do: mismatch(conn)

  defp mismatch(conn), do: {:error, Error.new(:protocol_mismatch, :transport, :reconcile), conn}
end
