defmodule SubCore.NativeCommand do
  @moduledoc false
  use Boundary, top_level?: true, type: :strict, deps: [SubCore], exports: []
  alias SubCore.Contract.Error
  alias SubCore.Wire.Frame

  def context(nil), do: context()

  def context(%{trace_id: t, span_id: s, parent_span_id: p}),
    do: context(t <> s <> (p || <<0::64>>))

  def context(<<_::256>> = trace), do: trace <> :crypto.strong_rand_bytes(16)

  def context do
    <<:crypto.strong_rand_bytes(24)::binary, 0::64, :crypto.strong_rand_bytes(16)::binary>>
  end

  # Keep the Port.open link: controller -> executor -> port is the custody
  # chain. The executor traps exits to distinguish port failure from controller
  # death; a hard-killed executor must still close its linked port.
  def open_port(path, args, controller) do
    platform_options =
      if match?({:win32, _}, :os.type()),
        do: [:eof, :overlapped_io],
        else: [:exit_status]

    # A legal request can fill the default 8 KiB port queue before a stop
    # or event ACK is submitted. Allow two framed packets, keeping :nosuspend.
    packet = Frame.packet_limit() + 4
    limits = {packet, 2 * packet}

    port =
      Port.open(
        {:spawn_executable, String.to_charlist(path)},
        platform_options ++
          [
            :binary,
            {:packet, 4},
            {:busy_limits_port, limits},
            {:busy_limits_msgq, limits},
            :use_stdio,
            :hide,
            args: Enum.map(args, &String.to_charlist/1)
          ]
      )

    {:ok,
     %{
       port: port,
       adapter: :port,
       controller: controller,
       request: 0,
       epoch: 0,
       event_pending: nil
     }}
  rescue
    _ -> {:error, Error.new(:artifact_missing, :transport)}
  end

  # OTP's Windows port driver can report exit before its pending stdout read.
  # Our one-line native commands optionally wait for a receipt so that both
  # complete stdout and the real exit status are available to the caller.
  def run(path, args, deadline, opts \\ []) do
    case SubCore.Deadline.remaining(deadline, System.monotonic_time(:millisecond)) do
      {:ok, _} -> run_command(path, args, deadline, opts)
      :expired -> {:error, %{reason: :probe_timeout, effect: :not_applied}}
    end
  end

  defp run_command(path, args, deadline, opts) do
    max_bytes = Keyword.get(opts, :max_bytes, 16_384)
    controller = Keyword.get(opts, :controller)

    port =
      Port.open({:spawn_executable, String.to_charlist(path)}, [
        :binary,
        :exit_status,
        :use_stdio,
        :hide,
        env: Keyword.get(opts, :env, []),
        args: args ++ ["--await-receipt"]
      ])

    monitor = :erlang.monitor(:port, port)
    if is_nil(controller), do: :erlang.unlink(port)

    try do
      read(port, monitor, <<>>, false, deadline, max_bytes, controller)
    after
      close(port)
      :erlang.demonitor(monitor, [:flush])

      receive do
        {:EXIT, ^port, _} -> :ok
      after
        0 -> :ok
      end
    end
  rescue
    _ -> {:error, %{reason: :probe_failed}}
  end

  defp read(port, monitor, acc, received?, deadline, max_bytes, controller) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, %{reason: :probe_timeout}}
    else
      read_next(port, monitor, acc, received?, deadline, max_bytes, remaining, controller)
    end
  end

  defp read_next(port, monitor, acc, received?, deadline, max_bytes, remaining, controller) do
    receive do
      {^port, {:data, data}} when byte_size(acc) + byte_size(data) <= max_bytes ->
        response = acc <> data

        if not received? and :binary.match(response, "\n") != :nomatch do
          case receipt(port) do
            :ok -> read(port, monitor, response, true, deadline, max_bytes, controller)
            :busy -> {:error, %{reason: :probe_receipt_busy}}
          end
        else
          read(port, monitor, response, received?, deadline, max_bytes, controller)
        end

      {^port, {:data, _}} ->
        {:error, %{reason: :probe_oversize}}

      {^port, {:exit_status, 0}} when received? ->
        {:ok, acc}

      {^port, {:exit_status, 0}} ->
        {:error, %{reason: :probe_incomplete_response, received_bytes: byte_size(acc)}}

      {^port, {:exit_status, code}} ->
        {:error, %{reason: :probe_exit, exit_status: code}}

      {:DOWN, ^monitor, :port, ^port, _} ->
        {:error, %{reason: :probe_closed}}

      {:EXIT, ^port, _} ->
        {:error, %{reason: :probe_closed}}

      {:EXIT, ^controller, _} when is_pid(controller) ->
        exit(:shutdown)
    after
      remaining ->
        {:error, %{reason: :probe_timeout}}
    end
  end

  defp receipt(port) do
    if Port.command(port, <<1>>, [:nosuspend]), do: :ok, else: :busy
  rescue
    # The port can close before the receipt write. A complete response and
    # actual successful exit status are still required.
    ArgumentError -> :ok
  end

  defp close(port) do
    Port.close(port)
  rescue
    ArgumentError -> :ok
  end
end
