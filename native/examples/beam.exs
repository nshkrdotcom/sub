# This is an executable-port transport test, independent of Mix and the Sub session protocol.
defmodule BeamPort do
  @windows match?({:win32, _}, :os.type())
  @max 262_144

  def roundtrip(exe) do
    termination = if @windows, do: :eof, else: :exit_status
    port = open(exe, [termination, {:packet, 4} | async_options()])

    try do
      frames = for size <- [1, 65_536, @max, 37], do: :crypto.strong_rand_bytes(size)
      for frame <- frames, do: true = Port.command(port, frame)
      for frame <- frames, do: {:data, ^frame} = event(port)

      # Close the exchange only once the final payload actually reached the peer.
      true = Port.command(port, <<>>)
      expected = if @windows, do: :eof, else: {:exit_status, 0}
      ^expected = event(port)
    after
      if Port.info(port), do: Port.close(port)
    end
  end

  def reject_invalid(exe) do
    port = open(exe, [:exit_status | async_options()])
    # Feed the raw length alone. Rejection must not wait for a body or EOF.
    true = Port.command(port, <<@max + 1::32>>)
    {:exit_status, 1} = event(port)

    if @windows do
      # A synchronous handle must fail registration before waiting for input.
      port = open(exe, [:exit_status])
      {:exit_status, 1} = event(port)
    end
  end

  defp open(exe, opts) do
    Port.open({:spawn_executable, exe}, [:binary, :hide, :use_stdio | opts])
  end

  defp async_options, do: if(@windows, do: [:overlapped_io], else: [])

  defp event(port) do
    receive do
      {^port, message} -> message
    after
      5_000 -> raise "port stalled"
    end
  end
end

[exe] = System.argv()
path = exe |> Path.expand() |> String.to_charlist()
BeamPort.reject_invalid(path)

1..8
|> Task.async_stream(fn _ -> BeamPort.roundtrip(path) end, max_concurrency: 4, timeout: 15_000)
|> Enum.each(fn {:ok, _} -> :ok end)

IO.puts("OTP transport passed on #{:erlang.system_info(:system_architecture)}")
