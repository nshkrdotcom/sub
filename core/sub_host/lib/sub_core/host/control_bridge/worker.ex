defmodule SubCore.Host.ControlBridge.Worker do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Host.NativeCommand

  def run(registry, job) do
    Process.flag(:trap_exit, true)

    monitors =
      for pid <- Enum.uniq([registry, job.caller, job.controller]),
          is_pid(pid),
          do: Process.monitor(pid)

    state = %{
      registry: registry,
      job: job,
      monitors: monitors,
      port: nil,
      pid: nil,
      identity: nil,
      ready: false,
      published: false,
      retiring: false,
      eof: false,
      status: nil,
      stop: nil,
      stop_result: nil,
      stop_decided: false,
      cleanup_end: nil,
      receipt: nil
    }

    result =
      with true <-
             before_end?(job) and Process.alive?(job.caller) and Process.alive?(job.controller),
           :ok <- register(job),
           true <- before_end?(job),
           {:ok, conn} <- NativeCommand.open_port(job.path, job.args, self()),
           do: {:ok, conn}

    case result do
      {:ok, %{port: port}} ->
        pid =
          case Port.info(port, :os_pid) do
            {:os_pid, pid} -> pid
            _ -> nil
          end

        notify(
          state,
          {:control_bridge_acquired, job.ownership.row, job.ownership.grant, self(),
           %{pid: pid, port: port}}
        )

        send(registry, {:bridge_acquired, job.ticket, self(), %{pid: pid, port: port}})
        :erlang.start_timer(max(job.deadline - now(), 0), self(), :startup_end)
        loop(%{state | port: port, pid: pid})

      _ ->
        state =
          publish(
            state,
            {:error, Error.new(:unreachable, :attach, :safe, %{effect: :not_applied})}
          )

        finish(%{state | receipt: %{creation: :refused}})
    end
  end

  defp before_end?(job), do: now() < job.deadline

  defp register(job) do
    GenServer.call(
      job.ownership.ledger,
      {:control_bridge_register, job.ownership.row, job.ownership.grant, self(),
       job.ownership.identity},
      max(job.deadline - now(), 1)
    )
  catch
    :exit, _ -> :error
  end

  defp loop(state) do
    %{port: port, job: %{ticket: ticket, caller: caller}} = state

    receive do
      {^port, {:data, bytes}} when not state.ready ->
        loop(first_report(state, bytes))

      {^port, {:data, bytes}} ->
        if not state.retiring, do: send(caller, {port, {:data, bytes}})
        loop(state)

      {^port, :eof} ->
        send(caller, {port, :eof})
        maybe_finished(%{state | eof: true})

      {^port, {:exit_status, code}} ->
        send(caller, {port, {:exit_status, code}})
        maybe_finished(%{state | status: code})

      {:EXIT, ^port, _} ->
        loop(state)

      {:bridge_send, ^caller, ^ticket, reply, bytes, deadline} ->
        result =
          cond do
            now() >= deadline ->
              {:error, :timeout}

            state.ready and not state.retiring ->
              try do
                if Port.command(port, bytes, [:nosuspend]), do: :ok, else: {:error, :busy}
              rescue
                ArgumentError -> {:error, :closed}
              end

            true ->
              {:error, :closed}
          end

        send(reply, {:bridge_sent, ticket, result})
        loop(state)

      {:bridge_retire, ^caller, ^ticket} ->
        loop(retire(state))

      {:timeout, _, :startup_end} ->
        if state.published,
          do: loop(state),
          else:
            loop(
              retire(
                publish(
                  state,
                  {:error, Error.new(:timeout, :attach, :reconcile)}
                )
              )
            )

      {:bridge_stop_result, worker, result} ->
        if state.stop && elem(state.stop, 0) == worker,
          do: loop(%{state | stop_result: result}),
          else: loop(state)

      {:DOWN, ref, :process, worker, _} ->
        cond do
          ref in state.monitors ->
            loop(retire(state))

          state.stop == {worker, ref} ->
            next = %{
              state
              | stop: nil,
                stop_decided: not match?({:error, %{effect: :not_applied}}, state.stop_result)
            }

            if match?({:error, %{effect: :not_applied}}, state.stop_result) and
                 now() < state.cleanup_end,
               do: :erlang.start_timer(20, self(), :retry_stop)

            maybe_finished(next)

          true ->
            loop(state)
        end

      {:timeout, _, :retry_stop} ->
        loop(begin_stop(state))

      _ ->
        loop(state)
    end
  end

  defp first_report(state, bytes) when byte_size(bytes) <= 16_384 do
    case JSON.decode(bytes) do
      {:ok,
       %{"schema" => "sub.bridge-owner/1", "pid" => pid, "identity" => identity, "body" => body} =
           envelope}
      when map_size(envelope) == 4 and pid == state.pid and is_binary(identity) and is_map(body) ->
        if Regex.match?(~r/\A[0-9]{1,20}\z/, identity) do
          state = %{state | identity: identity, ready: true}

          notify(
            state,
            {:control_bridge_identity, state.job.ownership.row, state.job.ownership.grant, self(),
             %{pid: pid, identity: identity}}
          )

          if state.retiring or not before_end?(state.job) do
            retire(publish(state, {:error, Error.new(:timeout, :attach, :reconcile)}))
          else
            conn = %{
              port: state.port,
              bridge_owner: self(),
              bridge_ref: state.job.ticket,
              adapter: :port,
              controller: state.job.controller,
              request: 0,
              epoch: 0,
              event_pending: nil
            }

            send(state.job.caller, {state.port, {:data, JSON.encode!(body)}})
            publish(state, {:ok, conn})
          end
        else
          retire(publish(state, {:error, Error.new(:protocol_mismatch, :attach, :reconcile)}))
        end

      _ ->
        retire(publish(state, {:error, Error.new(:protocol_mismatch, :attach, :reconcile)}))
    end
  end

  defp first_report(state, _),
    do: retire(publish(state, {:error, Error.new(:protocol_mismatch, :attach, :reconcile)}))

  defp retire(state) do
    notify(
      state,
      {:control_bridge_retiring, state.job.ownership.row, state.job.ownership.grant, self()}
    )

    begin_stop(%{state | retiring: true})
  end

  defp begin_stop(%{status: code} = state) when is_integer(code), do: state
  defp begin_stop(%{stop_decided: true} = state), do: state
  defp begin_stop(%{identity: nil} = state), do: state
  defp begin_stop(%{stop: stop} = state) when not is_nil(stop), do: state

  defp begin_stop(state) do
    end_at = state.cleanup_end || now() + 5_000

    if now() < end_at do
      owner = self()

      {worker, ref} =
        spawn_monitor(fn ->
          result =
            NativeCommand.run(
              state.job.path,
              ["bridge-stop", Integer.to_string(state.pid), state.identity],
              end_at,
              max_bytes: 1024
            )

          send(owner, {:bridge_stop_result, self(), result})
        end)

      %{state | cleanup_end: end_at, stop: {worker, ref}, stop_result: nil}
    else
      state
    end
  end

  defp maybe_finished(%{eof: true, status: code, stop: nil} = state) when is_integer(code) do
    state = publish(state, {:error, Error.new(:unreachable, :attach, :reconcile)})
    # Native process exit is the auxiliary resource boundary. No conclusion
    # about the Independent Root or its containment follows from this receipt.
    finish(%{
      state
      | receipt: %{
          pid: state.pid,
          identity: state.identity,
          port: state.port,
          eof: true,
          exit_status: code
        }
    })
  end

  defp maybe_finished(state), do: loop(state)

  defp finish(state) do
    if state.port do
      try do
        Port.close(state.port)
      rescue
        ArgumentError -> :ok
      end
    end

    # A ledger restart can lose an in-flight acquired/identity notification.
    # Replay the same original resource before its complete retirement receipt;
    # neither notification can replace an already recorded original handle.
    if state.port do
      notify(
        state,
        {:control_bridge_acquired, state.job.ownership.row, state.job.ownership.grant, self(),
         %{pid: state.pid, port: state.port}}
      )

      if state.identity do
        notify(
          state,
          {:control_bridge_identity, state.job.ownership.row, state.job.ownership.grant, self(),
           %{pid: state.pid, identity: state.identity}}
        )
      end
    end

    notify(
      state,
      {:control_bridge_retired, state.job.ownership.row, state.job.ownership.grant, self(),
       state.receipt}
    )

    receive do
      {:control_bridge_receipt_ack, grant} when grant == state.job.ownership.grant ->
        send(state.registry, {:bridge_retired, state.job.ticket, self(), state.receipt})
        :ok
    after
      100 -> finish(state)
    end
  end

  defp notify(state, message) do
    send(state.job.ownership.ledger, message)
  rescue
    ArgumentError -> :ok
  end

  defp publish(%{published: true} = state, _), do: state

  defp publish(state, result) do
    send(state.job.reply_to, {:control_bridge_result, state.job.ticket, result})
    %{state | published: true}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
