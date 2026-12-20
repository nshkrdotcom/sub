defmodule SubPortConsumer.Witness do
  @moduledoc false

  # Compare the filesystem objects, not their names. On Windows an OTP
  # application path can contain an 8.3 alias even when the runtime root
  # uses the long spelling. The native fixture holds both handles together.
  def same_object?(fixture, left, right) do
    true = Path.type(left) == :absolute and Path.type(right) == :absolute
    port = open(fixture, ["same-object", left, right, "--await-receipt"], 64)

    try do
      result = line!(port, 5_000)
      true = result in ["same", "different"]
      acknowledge!(port)
      exit!(port, 5_000)
      result == "same"
    after
      close(port)
    end
  end

  # The same read-only OS identity command is used on both sides of the
  # release boundary. The receipt prevents Windows port exit from racing stdout.
  def identity!(helper, pid) do
    pid = to_string(pid)
    true = Regex.match?(~r/\A[1-9][0-9]*\z/, pid)
    port = open(helper, ["vm-identity", pid, "--await-receipt"], 256)

    try do
      identity = line!(port, 5_000)
      true = Regex.match?(~r/\A(?:[0-9]+|[0-9a-f-]+:[0-9]+)\z/, identity)
      acknowledge!(port)
      exit!(port, 5_000)
      identity
    after
      close(port)
    end
  end

  def open(exe, args, limit) do
    Port.open({:spawn_executable, Path.expand(exe)}, [
      :binary,
      :hide,
      :use_stdio,
      :exit_status,
      {:line, limit},
      {:args, args}
    ])
  end

  def line!(port, timeout) do
    receive do
      {^port, {:data, {:eol, line}}} -> String.trim_trailing(line, "\r")
      {^port, other} -> raise "unexpected native witness response: #{inspect(other)}"
    after
      timeout -> raise "native witness response timed out"
    end
  end

  def acknowledge!(port) do
    true = Port.command(port, <<1>>, [:nosuspend])
    :ok
  end

  def exit!(port, timeout) do
    receive do
      {^port, {:exit_status, 0}} -> :ok
      {^port, other} -> raise "native witness did not exit successfully: #{inspect(other)}"
    after
      timeout -> raise "native witness exit timed out"
    end
  end

  def close(port) do
    if Port.info(port), do: Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end
end
