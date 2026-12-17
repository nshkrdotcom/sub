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
    # Older retained helpers can exit without waiting for a receipt. Their
    # response still has to be complete and their actual exit status zero.
    ArgumentError -> :ok
  end

  defp close(port) do
    Port.close(port)
  rescue
    ArgumentError -> :ok
  end
end
