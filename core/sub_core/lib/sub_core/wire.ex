defmodule SubCore.Wire do
  @moduledoc false
  defdelegate encode(kind, request, epoch, payload, ctx), to: SubCore.Wire.Frame
  defdelegate decode(frame), to: SubCore.Wire.Frame
  defdelegate channel(channel), to: SubCore.Wire.Frame
  alias SubCore.Contract.Error
  # Never skip an unexpected kind, epoch or request ID to reach a later reply.
  def response(%{context: a} = conn, _, %{context: b}) when a != b, do: mismatch(conn)

  def response(conn, kind, %{request: req, epoch: epoch} = f)
      when req == conn.request do
    case {kind, f.kind, f.payload} do
      {:hello, :attached, value} when epoch == 1 and is_map(value) ->
        {:ok, value, [f], conn}

      {:snapshot, :snapshot_reply, value} when epoch == conn.epoch and is_map(value) ->
        {:ok, value, [f], conn}

      {:ping, :pong, value} when epoch == conn.epoch ->
        {:ok, value, [f], conn}

      {:credit, delivery, value}
      when epoch == conn.epoch and delivery in [:output, :gap, :stream_end] ->
        {:ok, value, [f], conn}

      {_, :reply, %{"status" => "error", "error" => error}}
      when epoch == conn.epoch and is_map(error) ->
        {:error, Error.from_wire(error), conn}

      {_, :error, error} when epoch == conn.epoch and is_map(error) ->
        {:error, Error.from_wire(error), conn}

      {kind, :reply, %{"status" => "ok", "result" => value}}
      when kind not in [:hello, :snapshot, :ping, :credit] and epoch == conn.epoch and
             is_map(value) ->
        {:ok, value, [f], conn}

      _ ->
        mismatch(conn)
    end
  end

  def response(conn, _, _), do: mismatch(conn)
  defp mismatch(conn), do: {:error, Error.new(:protocol_mismatch, :transport, :reconcile), conn}
end
