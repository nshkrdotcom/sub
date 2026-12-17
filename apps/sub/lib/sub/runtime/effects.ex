defmodule Sub.Runtime.Effects do
  @moduledoc false
  alias Sub.Contract.Error
  alias Sub.Runtime.Recover
  alias Sub.Transport

  # One linked I/O executor per session owns the transport handle. The session
  # GenServer remains available to receive callers, deadlines, DOWNs and events.
  # The pure client issues at most one native operation at a time. Local caller
  # expiry does not abort a native request or permit a second credit in flight.
  def start_link(owner, config) do
    spawn_link(fn -> loop(owner, config, nil, nil) end)
  end

  defp loop(owner, config, conn, generation) do
    receive do
      {:run, token, {:connect, gen, takeover}, deadline} ->
        Transport.close(conn)
        result = before_deadline(deadline, fn timeout -> connect(config, takeover, timeout) end)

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
        {result, conn} =
          if expired?(deadline) do
            {{:error, Error.new(:timeout, :request, :safe)}, conn}
          else
            request(conn, kind, payload, transport_timeout(deadline), {owner, generation})
          end

        link = if conn, do: :connected, else: :disconnected
        send(owner, {:io_completed, self(), token, result, link})
        loop(owner, config, conn, if(conn, do: generation))

      {:run, token, {:request, _, _, _}, _} ->
        error = Error.new(:guardian_lost, :transport, :reconcile)
        send(owner, {:io_completed, self(), token, {:error, error}, :disconnected})
        loop(owner, config, conn, generation)

      {:run, token, {:detach, ^generation}, _} ->
        disconnect(conn, config.lifetime)
        send(owner, {:io_completed, self(), token, :ok, :disconnected})
        loop(owner, config, nil, nil)

      {:run, token, {:detach, _}, _} ->
        send(
          owner,
          {:io_completed, self(), token, :ok, if(conn, do: :connected, else: :disconnected)}
        )

        loop(owner, config, conn, generation)

      {:run, token, :forget, deadline} ->
        Transport.close(conn)

        result =
          before_deadline(deadline, fn timeout ->
            Recover.forget(config.handle, config.state_dir, timeout)
          end)

        send(owner, {:io_completed, self(), token, result, :disconnected})
        loop(owner, config, nil, nil)

      {:close, ^generation} ->
        disconnect(conn, config.lifetime)
        loop(owner, config, nil, nil)

      {:close, _} ->
        loop(owner, config, conn, generation)

      {:transport, ref, {:down, _}} when not is_nil(conn) and ref == conn.ref ->
        Transport.close(conn)
        send(owner, {:io_down, self(), generation})
        loop(owner, config, nil, nil)

      {:transport, ref, {:frame, frame}} when not is_nil(conn) and ref == conn.ref ->
        case Transport.event(frame, conn.epoch, Map.get(conn, :maintenance_only, false)) do
          {:ok, value} ->
            send(owner, {:io_event, self(), generation, conn.epoch, value})
            loop(owner, config, conn, generation)

          :error ->
            # A frame left outside a correlated request cannot be attributed
            # to a future credit. Treat it as an invalid transport response.
            Transport.close(conn)
            send(owner, {:io_down, self(), generation})
            loop(owner, config, nil, nil)
        end

      {:sub_native_event, ref, epoch, value}
      when not is_nil(conn) and ref == conn.ref and epoch == conn.epoch ->
        send(owner, {:io_event, self(), generation, epoch, value})
        loop(owner, config, conn, generation)

      {:sub_native_event, _, _, _} ->
        loop(owner, config, conn, generation)

      {:transport, _, _} ->
        loop(owner, config, conn, generation)
    end
  end

  # The transport deadline is separate from the caller's wait deadline. A
  # short application timeout cannot interrupt the reply/credit sequence, but a
  # failed transport is closed when its own deadline expires.
  defp transport_timeout(deadline), do: max(5000, deadline - System.monotonic_time(:millisecond))
  defp expired?(deadline), do: deadline <= System.monotonic_time(:millisecond)

  defp before_deadline(deadline, fun) do
    if expired?(deadline),
      do: {:error, Error.new(:timeout, :request, :safe)},
      else: fun.(transport_timeout(deadline))
  end

  defp request(conn, kind, payload, timeout, event_target) do
    case Transport.request(conn, kind, payload, timeout, event_target) do
      {:ok, value, frames, conn} ->
        {{:ok, value, frames}, conn}

      {:error, %Error{code: code, stage: stage} = error, conn} ->
        if code in [:guardian_lost, :protocol_mismatch, :stale_attachment, :transport_down] or
             (code == :timeout and stage == :transport) do
          :telemetry.execute([:sub, :native, :failure], %{count: 1}, %{
            stage: stage,
            outcome: code,
            transport: :port
          })

          Transport.close(conn)
          {{:error, error}, nil}
        else
          {{:error, error}, conn}
        end
    end
  end

  defp connect(config, takeover, timeout) do
    started = System.monotonic_time()
    h = config.handle

    hello = %{
      namespace_id: hex(h.namespace),
      session_id: hex(h.id),
      incarnation: hex(h.incarnation),
      vm_identity: :crypto.hash(:sha256, System.pid()) |> hex(),
      client_nonce: hex(:crypto.strong_rand_bytes(32)),
      minor_range: [0, 0],
      takeover: takeover
    }

    result =
      if config.lifetime == :recover do
        Transport.open(
          "bridge",
          [config.state_dir, hex(h.id), hex(h.incarnation)],
          hello,
          config[:secret],
          timeout
        )
      else
        with {:ok, identity} <- Transport.vm_identity() do
          Transport.open(
            "direct",
            [hex(h.namespace), hex(h.id), hex(h.incarnation), System.pid(), identity],
            hello,
            nil,
            timeout
          )
        end
      end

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
