defmodule SubInd.Runtime.Effects do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Transport

  # The separate local ledger creates independent workers after charging
  # capacity, but the worker's link is to its controller only.
  def start_independent(owner, config) do
    spawn(fn ->
      Process.flag(:trap_exit, true)
      Process.link(owner)
      loop(owner, config, nil, nil)
    end)
  end

  defp loop(owner, config, conn, generation) do
    # Do not acquire new work after controller loss, even if a command was
    # already queued ahead of its EXIT signal.
    if not Process.alive?(owner), do: exit(:shutdown)

    receive do
      {:EXIT, ^owner, _} ->
        exit(:shutdown)

      {:run, token, {:connect, gen, takeover}, deadline, _} ->
        Transport.close(conn)

        result =
          before_deadline(deadline, config.lifetime, fn timeout ->
            if Process.alive?(takeover.endpoint),
              do: connect(owner, config, takeover, timeout),
              else: {:error, Error.new(:timeout, :attach, :safe)}
          end)

        case result do
          {:ok, snapshot, new_conn} ->
            send(
              owner,
              {:io_completed, self(), token, {:ok, snapshot, new_conn.epoch}, :connected}
            )

            {initial, new_conn} = Map.pop(new_conn, :initial_event)
            if initial, do: send(owner, {:io_event, self(), gen, new_conn.epoch, initial})
            loop(owner, config, new_conn, gen)

          {:error, _} = error ->
            send(owner, {:io_completed, self(), token, error, :disconnected})
            loop(owner, config, nil, nil)
        end

      {:run, token, {:request, ^generation, kind, payload}, deadline, trace}
      when not is_nil(conn) ->
        target = {owner, generation}

        result =
          if expired?(deadline) do
            {:error, Error.new(:timeout, :request, :safe), conn}
          else
            Transport.request(conn, kind, payload, 5000, target, trace, deadline)
          end

        pending =
          case result do
            {:ok, _, _, conn} -> Map.get(conn, :stop)
            {:error, _, conn} -> Map.get(conn, :stop)
          end

        conn = complete(result, kind, token, target, config.lifetime)

        conn =
          case pending do
            nil ->
              conn

            {stop_token, control, sent, until} when not is_nil(conn) ->
              Transport.stop_response(Map.delete(conn, :stop), control, sent, until, target)
              |> complete(control, stop_token, target, config.lifetime)

            {stop_token, _, _, _} ->
              error =
                Error.new(
                  :unreachable,
                  :transport,
                  :reconcile
                )

              send(owner, {:io_completed, self(), stop_token, {:error, error}, :disconnected})
              nil
          end

        loop(owner, config, conn, if(conn, do: generation))

      {:run, token, {:request, _, _, _}, _, _} ->
        error = Error.new(:guardian_lost, :transport, :reconcile)
        send(owner, {:io_completed, self(), token, {:error, error}, :disconnected})
        loop(owner, config, conn, generation)

      {:close, ^generation} ->
        disconnect(conn, config.lifetime)
        loop(owner, config, nil, nil)

      {:close, _} ->
        loop(owner, config, conn, generation)

      {tag, socket, frame}
      when not is_nil(conn) and {tag, conn.adapter} in [{:ssl, :tls}, {:tcp, :socket}] and
             socket == conn.port ->
        case {Transport.event(conn, frame), Transport.rearm(conn)} do
          {{:ok, value, conn}, :ok} ->
            send(owner, {:io_event, self(), generation, conn.epoch, value})
            loop(owner, config, conn, generation)

          _ ->
            lost(owner, config, conn, generation)
        end

      {tag, socket}
      when tag in [:ssl_closed, :tcp_closed] and not is_nil(conn) and socket == conn.port ->
        lost(owner, config, conn, generation)

      {tag, socket, _}
      when tag in [:ssl_error, :tcp_error] and not is_nil(conn) and socket == conn.port ->
        lost(owner, config, conn, generation)

      {tag, _, _} when tag in [:ssl, :ssl_error] ->
        loop(owner, config, conn, generation)

      {:ssl_closed, _} ->
        loop(owner, config, conn, generation)

      {:tcp, _, _} ->
        loop(owner, config, conn, generation)

      {:tcp_closed, _} ->
        loop(owner, config, conn, generation)

      {:tcp_error, _, _} ->
        loop(owner, config, conn, generation)

      {port, {:data, frame}} when not is_nil(conn) and port == conn.port ->
        case Transport.event(conn, frame) do
          {:ok, value, conn} ->
            send(owner, {:io_event, self(), generation, conn.epoch, value})
            loop(owner, config, conn, generation)

          _ ->
            lost(owner, config, conn, generation)
        end

      {port, :eof} when not is_nil(conn) and port == conn.port ->
        lost(owner, config, conn, generation)

      {port, {:exit_status, _}} when not is_nil(conn) and port == conn.port ->
        lost(owner, config, conn, generation)

      {:EXIT, port, _} when not is_nil(conn) and port == conn.port ->
        lost(owner, config, conn, generation)

      {port, _} when is_port(port) ->
        loop(owner, config, conn, generation)

      {:EXIT, port, _} when is_port(port) ->
        loop(owner, config, conn, generation)
    end
  end

  defp lost(owner, config, conn, generation) do
    Transport.close(conn)
    send(owner, {:io_down, self(), generation})
    loop(owner, config, nil, nil)
  end

  # The transport deadline is separate from the caller's wait deadline. A
  # short application timeout cannot interrupt the reply/credit sequence, but a
  # failed transport is closed when its own deadline expires.
  defp expired?(deadline), do: deadline <= System.monotonic_time(:millisecond)

  defp before_deadline(deadline, _lifetime, fun) do
    if expired?(deadline) do
      {:error, Error.new(:timeout, :request, :safe)}
    else
      timeout = min(5000, max(1, deadline - System.monotonic_time(:millisecond)))

      fun.(timeout)
    end
  end

  defp complete(response, kind, token, {owner, _}, lifetime) do
    {result, conn} =
      case response do
        {:ok, value, frames, conn} ->
          {{:ok, value, frames}, conn}

        {:error, %Error{code: code, stage: stage} = error, conn} ->
          if code in [:guardian_lost, :protocol_mismatch, :stale_attachment, :transport_down] or
               (code == :timeout and stage == :transport) do
            :telemetry.execute([:sub_ind, :native, :failure], %{count: 1}, %{
              stage: stage,
              outcome: code,
              transport: conn.adapter,
              operation: kind,
              lifetime: lifetime
            })

            Transport.close(conn)

            error =
              if code in [:guardian_lost, :transport_down],
                do: %{error | code: :unreachable},
                else: error

            {{:error, error}, nil}
          else
            {{:error, error}, conn}
          end
      end

    send(
      owner,
      {:io_completed, self(), token, result, if(conn, do: :connected, else: :disconnected)}
    )

    conn
  end

  defp connect(owner, %{lifetime: :independent, anchor: anchor}, takeover, timeout),
    do: Transport.connect_independent(anchor, takeover, timeout, owner)

  defp disconnect(conn, lifetime) do
    if conn do
      :telemetry.execute([:sub_ind, :attachment, :change], %{count: 1}, %{
        cause: :disconnect,
        lifetime: lifetime,
        outcome: :ok
      })
    end

    Transport.close(conn)
  end
end
