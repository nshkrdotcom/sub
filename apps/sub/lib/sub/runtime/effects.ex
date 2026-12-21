defmodule Sub.Runtime.Effects do
  @moduledoc false
  alias Sub.Contract.Error
  alias Sub.Transport

  # One linked executor owns the transport. The session may dispatch one
  # stop behind a normal request. All completions are delivered in wire order.
  def start_link(owner, config) do
    spawn_link(fn ->
      Process.flag(:trap_exit, true)
      loop(owner, config, nil, nil)
    end)
  end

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

      {:run, token, {:connect, gen, takeover}, deadline} ->
        Transport.close(conn)

        result =
          before_deadline(deadline, config.lifetime, fn timeout ->
            connect(owner, config, takeover, timeout)
          end)

        case result do
          {:ok, snapshot, new_conn} ->
            send(
              owner,
              {:io_completed, self(), token, {:ok, snapshot, new_conn.epoch}, :connected}
            )

            loop(owner, config, new_conn, gen)

          {:error, _} = error ->
            send(owner, {:io_completed, self(), token, error, :disconnected})
            loop(owner, config, nil, nil)
        end

      {:run, token, {:request, ^generation, kind, payload}, deadline} when not is_nil(conn) ->
        target = {owner, generation}

        result =
          if expired?(deadline) do
            {:error, Error.new(:timeout, :request, :safe), conn}
          else
            Transport.request(conn, kind, payload, transport_timeout(deadline), target)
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
                  if(config.lifetime == :independent, do: :unreachable, else: :guardian_lost),
                  :transport,
                  :reconcile
                )

              send(owner, {:io_completed, self(), stop_token, {:error, error}, :disconnected})
              nil
          end

        loop(owner, config, conn, if(conn, do: generation))

      {:run, token, {:request, _, _, _}, _} ->
        error = Error.new(:guardian_lost, :transport, :reconcile)
        send(owner, {:io_completed, self(), token, {:error, error}, :disconnected})
        loop(owner, config, conn, generation)

      {:close, ^generation} ->
        disconnect(conn, config.lifetime)
        loop(owner, config, nil, nil)

      {:close, _} ->
        loop(owner, config, conn, generation)

      {:tcp, socket, frame}
      when not is_nil(conn) and conn.adapter == :socket and socket == conn.port ->
        case {Transport.event(conn, frame), Transport.rearm(conn)} do
          {{:ok, value, conn}, :ok} ->
            send(owner, {:io_event, self(), generation, conn.epoch, value})
            loop(owner, config, conn, generation)

          _ ->
            lost(owner, config, conn, generation)
        end

      {:tcp_closed, socket} when not is_nil(conn) and socket == conn.port ->
        lost(owner, config, conn, generation)

      {:tcp_error, socket, _} when not is_nil(conn) and socket == conn.port ->
        lost(owner, config, conn, generation)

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
  defp transport_timeout(_deadline), do: 5000
  defp expired?(deadline), do: deadline <= System.monotonic_time(:millisecond)

  defp before_deadline(deadline, lifetime, fun) do
    if expired?(deadline) do
      {:error, Error.new(:timeout, :request, :safe)}
    else
      timeout =
        if lifetime == :independent,
          do: min(5000, max(1, deadline - System.monotonic_time(:millisecond))),
          else: transport_timeout(deadline)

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
            :telemetry.execute([:sub, :native, :failure], %{count: 1}, %{
              stage: stage,
              outcome: code,
              transport: conn.adapter,
              operation: kind,
              lifetime: lifetime
            })

            Transport.close(conn)

            error =
              if lifetime == :independent and code in [:guardian_lost, :transport_down],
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

  defp connect(owner, config, takeover, timeout) do
    started = System.monotonic_time()
    h = config.handle

    hello = %{
      namespace_id: hex(h.namespace),
      session_id: hex(h.id),
      incarnation: hex(h.incarnation),
      vm_identity: :crypto.hash(:sha256, System.pid()) |> hex(),
      client_nonce: hex(:crypto.strong_rand_bytes(32)),
      minor: 0,
      takeover: takeover
    }

    result = Transport.open(hello, timeout, owner)

    :telemetry.execute(
      [:sub, :attachment, :change],
      %{duration: System.monotonic_time() - started},
      %{
        cause: if(takeover, do: :takeover, else: :connect),
        lifetime: config.lifetime,
        outcome: if(match?({:ok, _, _}, result), do: :ok, else: :error)
      }
    )

    result
  end

  defp disconnect(conn, lifetime) do
    if conn do
      :telemetry.execute([:sub, :attachment, :change], %{count: 1}, %{
        cause: :disconnect,
        lifetime: lifetime,
        outcome: :ok
      })
    end

    Transport.close(conn)
  end

  defp hex(b), do: Base.encode16(b, case: :lower)
end
