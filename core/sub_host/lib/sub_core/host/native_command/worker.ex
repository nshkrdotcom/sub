defmodule SubCore.Host.NativeCommand.Worker do
  @moduledoc false
  alias SubCore.Host.NativeCommand.Owner

  def run(owner, job) do
    Process.flag(:trap_exit, true)
    controller = Keyword.get(job.opts, :controller, job.caller)
    controller_monitor = if is_pid(controller), do: Process.monitor(controller), else: nil

    case before_open(job, controller) do
      {:ok, port} ->
        monitor = :erlang.monitor(:port, port)
        evidence = %{worker: self(), port: port, os_pid: port_pid(port), deadline: job.deadline}
        send(owner, {:command_acquired, job.ticket, self(), evidence})
        Owner.observe(job, :entered, evidence)

        read(%{
          owner: owner,
          job: job,
          port: port,
          monitor: monitor,
          controller: controller,
          controller_monitor: controller_monitor,
          bytes: <<>>,
          received: false,
          published: false,
          eof: false,
          status: nil,
          limit:
            Keyword.get(job.opts, :max_bytes, if(job.kind == :native, do: 16_384, else: 65_536))
        })

      {:error, reason} ->
        send(
          owner,
          {:command_result, job.ticket, self(),
           {:error, %{reason: :probe_failed, effect: :not_applied, detail: reason}}}
        )

        send(owner, {:command_retired, job.ticket, self(), %{creation: :refused}})
    end
  end

  defp before_open(job, controller) do
    cond do
      System.monotonic_time(:millisecond) >= job.deadline -> {:error, :original_end}
      is_pid(controller) and not Process.alive?(controller) -> {:error, :controller_down}
      true -> open(job)
    end
  end

  defp open(job) do
    platform = if match?({:win32, _}, :os.type()), do: [:overlapped_io], else: []
    merge = if job.kind == :external, do: [:stderr_to_stdout], else: []
    args = if job.kind == :native, do: job.args ++ ["--await-receipt"], else: job.args

    port =
      Port.open(
        {:spawn_executable, String.to_charlist(job.path)},
        platform ++
          merge ++
          [
            :binary,
            :eof,
            :exit_status,
            :use_stdio,
            :hide,
            {:busy_limits_port, {65_536, 131_072}},
            {:busy_limits_msgq, {65_536, 131_072}},
            args: args,
            env: Keyword.get(job.opts, :env, [])
          ]
      )

    {:ok, port}
  rescue
    exception in [ArgumentError, ErlangError] -> {:error, Exception.message(exception)}
  end

  defp port_pid(port) do
    case Port.info(port, :os_pid) do
      {:os_pid, pid} -> pid
      _ -> nil
    end
  end

  defp read(state) do
    state =
      if not state.published and System.monotonic_time(:millisecond) >= state.job.deadline,
        do: publish(state, {:error, %{reason: :probe_timeout, effect: :possible}}),
        else: state

    if state.eof and is_integer(state.status) do
      complete(state)
    else
      wait(state)
    end
  end

  defp wait(state) do
    %{port: port, monitor: monitor, controller_monitor: controller_monitor} = state

    timeout =
      if state.published,
        do: :infinity,
        else: max(state.job.deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {^port, {:data, chunk}} ->
        read(data(state, chunk))

      {^port, :eof} ->
        Owner.observe(state.job, :eof, %{port: port, exit_status: state.status})
        read(%{state | eof: true})

      {^port, {:exit_status, status}} when is_integer(status) ->
        Owner.observe(state.job, :exit_status, %{port: port, exit_status: status, eof: state.eof})
        read(%{state | status: status})

      {:DOWN, ^monitor, :port, ^port, reason} ->
        # Port closure is not a process-wait receipt. Earlier data/EOF/exit
        # signals may still be queued. Retain the slot if either fact is absent.
        Owner.observe(state.job, :driver_down, %{port: port, reason: reason})
        read(state)

      {:EXIT, ^port, _} ->
        read(state)

      {:DOWN, ^controller_monitor, :process, _, _} when not is_nil(controller_monitor) ->
        read(publish(state, {:error, %{reason: :probe_controller_lost, effect: :possible}}))
    after
      timeout -> read(publish(state, {:error, %{reason: :probe_timeout, effect: :possible}}))
    end
  end

  defp data(state, chunk) do
    # The one-byte receipt only lets an already completed command finish its
    # original exit path. It cannot acquire custody or renew a lease.
    state =
      if state.job.kind == :native and not state.received and
           :binary.match(chunk, "\n") != :nomatch do
        case receipt(state.port) do
          :ok -> %{state | received: true}
          :busy -> publish(state, {:error, %{reason: :probe_receipt_busy, effect: :possible}})
        end
      else
        state
      end

    if state.published do
      state
    else
      if byte_size(state.bytes) + byte_size(chunk) <= state.limit do
        %{state | bytes: state.bytes <> chunk}
      else
        publish(state, {:error, %{reason: :probe_oversize, effect: :possible}})
      end
    end
  end

  defp complete(state) do
    result =
      cond do
        state.status != 0 ->
          {:error, %{reason: :probe_exit, exit_status: state.status, effect: :possible}}

        state.job.kind == :native and not state.received ->
          {:error,
           %{
             reason: :probe_incomplete_response,
             received_bytes: byte_size(state.bytes),
             effect: :possible
           }}

        true ->
          {:ok, state.bytes}
      end

    state = publish(state, result)
    :erlang.demonitor(state.monitor, [:flush])
    if state.controller_monitor, do: Process.demonitor(state.controller_monitor, [:flush])
    # Both EOF and real exit status have been received; close only this retired
    # driver endpoint. Owner still waits for this worker's actual DOWN.
    try do
      Port.close(state.port)
    rescue
      ArgumentError -> :ok
    end

    send(
      state.owner,
      {:command_retired, state.job.ticket, self(),
       %{eof: true, exit_status: state.status, port: state.port}}
    )

    :ok
  end

  defp publish(%{published: true} = state, _result), do: state

  defp publish(state, result) do
    send(state.owner, {:command_result, state.job.ticket, self(), result})
    %{state | published: true, bytes: <<>>}
  end

  defp receipt(port) do
    if Port.command(port, <<1>>, [:nosuspend]), do: :ok, else: :busy
  rescue
    ArgumentError -> :ok
  end
end
