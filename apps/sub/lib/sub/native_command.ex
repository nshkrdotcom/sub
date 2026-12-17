defmodule Sub.NativeCommand do
  @moduledoc false
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []

  # OTP's Windows port driver can report exit before its pending stdout read.
  # Our one-line native commands optionally wait for a receipt so that both
  # complete stdout and the real exit status are available to the caller.
  def run(path, args, timeout, opts \\ []) do
    deadline = System.monotonic_time(:millisecond) + timeout
    max_bytes = Keyword.get(opts, :max_bytes, 16_384)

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
    :erlang.unlink(port)

    try do
      read(port, monitor, <<>>, false, deadline, max_bytes)
    after
      close(port)
      :erlang.demonitor(monitor, [:flush])
    end
  rescue
    _ -> {:error, %{reason: :probe_failed}}
  end

  defp read(port, monitor, acc, received?, deadline, max_bytes) do
    receive do
      {^port, {:data, data}} when byte_size(acc) + byte_size(data) <= max_bytes ->
        response = acc <> data

        if not received? and :binary.match(response, "\n") != :nomatch do
          case receipt(port) do
            :ok -> read(port, monitor, response, true, deadline, max_bytes)
            :busy -> {:error, %{reason: :probe_receipt_busy}}
          end
        else
          read(port, monitor, response, received?, deadline, max_bytes)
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
    after
      max(deadline - System.monotonic_time(:millisecond), 0) ->
        {:error, %{reason: :probe_timeout}}
    end
  end

  defp receipt(port) do
    if Port.command(port, <<1>>, [:nosuspend]), do: :ok, else: :busy
  rescue
    # The port can close before the receipt write. A complete response and
    # actual successful exit status are still required. Retained helpers use
    # run_without_receipt/4 instead.
    ArgumentError -> :ok
  end

  # Retained helpers may predate the receipt protocol. Do not append its
  # argument or write to their stdin. EOF and exit_status are independent;
  # accept a complete one-line response only after both have arrived.
  def run_without_receipt(path, args, timeout, opts \\ []) do
    deadline = System.monotonic_time(:millisecond) + timeout
    max_bytes = Keyword.get(opts, :max_bytes, 16_384)

    port =
      Port.open({:spawn_executable, String.to_charlist(path)}, [
        :binary,
        :exit_status,
        :eof,
        :use_stdio,
        :hide,
        env: Keyword.get(opts, :env, []),
        args: args
      ])

    monitor = :erlang.monitor(:port, port)
    :erlang.unlink(port)

    try do
      read_without_receipt(port, monitor, <<>>, false, nil, deadline, max_bytes)
    after
      close(port)
      :erlang.demonitor(monitor, [:flush])
    end
  rescue
    _ -> {:error, %{reason: :probe_failed}}
  end

  defp read_without_receipt(_port, _monitor, acc, true, status, _deadline, _max_bytes)
       when is_integer(status) do
    cond do
      status != 0 ->
        {:error, %{reason: :probe_exit, exit_status: status}}

      not complete_line?(acc) ->
        {:error, %{reason: :probe_incomplete_response, received_bytes: byte_size(acc)}}

      true ->
        {:ok, acc}
    end
  end

  defp read_without_receipt(port, monitor, acc, eof, status, deadline, max_bytes) do
    receive do
      {^port, {:data, data}} when not eof and byte_size(acc) + byte_size(data) <= max_bytes ->
        read_without_receipt(port, monitor, acc <> data, eof, status, deadline, max_bytes)

      {^port, {:data, _}} when eof ->
        {:error, %{reason: :probe_data_after_eof}}

      {^port, {:data, _}} ->
        {:error, %{reason: :probe_oversize}}

      {^port, :eof} when not eof ->
        read_without_receipt(port, monitor, acc, true, status, deadline, max_bytes)

      {^port, {:exit_status, code}} when is_nil(status) ->
        read_without_receipt(port, monitor, acc, eof, code, deadline, max_bytes)

      {^port, :eof} ->
        {:error, %{reason: :probe_duplicate_terminal}}

      {^port, {:exit_status, _}} ->
        {:error, %{reason: :probe_duplicate_terminal}}

      {:DOWN, ^monitor, :port, ^port, _} ->
        {:error, %{reason: :probe_closed}}
    after
      max(deadline - System.monotonic_time(:millisecond), 0) ->
        {:error, %{reason: :probe_timeout}}
    end
  end

  defp complete_line?(raw) do
    case :binary.split(raw, "\n", [:global]) do
      [line, ""] -> byte_size(line) > 0
      _ -> false
    end
  end

  defp close(port) do
    Port.close(port)
  rescue
    ArgumentError -> :ok
  end
end
