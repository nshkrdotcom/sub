quote do
  def scope!(program, args, opts) do
    exe = System.find_executable(program) || raise "missing executable #{program}"
    cwd = Keyword.fetch!(opts, :cd)
    deadline = System.monotonic_time(:millisecond) + Keyword.fetch!(opts, :timeout)
    limit = Keyword.fetch!(opts, :max_output)

    env =
      for {k, v} <- Keyword.get(opts, :env, []),
          do: {String.to_charlist(k), if(v, do: String.to_charlist(v), else: false)}

    stderr = if opts[:stderr_to_stdout], do: [:stderr_to_stdout], else: []

    port =
      Port.open(
        {:spawn_executable, exe},
        stderr ++
          [
            :binary,
            :exit_status,
            :use_stdio,
            :hide,
            args: args,
            cd: cwd,
            env: env
          ]
      )

    try do
      output = collect(port, deadline, limit, [])
      %{output: output, exit_status: 0, executable: exe}
    after
      if Port.info(port), do: Port.close(port)
    end
  end

  defp collect(port, deadline, remaining, chunks) do
    left = deadline - System.monotonic_time(:millisecond)
    if left <= 0, do: raise("build timeout, discard unpublished output")

    receive do
      {^port, {:data, data}} when byte_size(data) <= remaining ->
        collect(port, deadline, remaining - byte_size(data), [data | chunks])

      {^port, {:data, _}} ->
        raise "build output limit exceeded"

      {^port, {:exit_status, 0}} ->
        IO.iodata_to_binary(Enum.reverse(chunks))

      {^port, {:exit_status, status}} ->
        raise "build command failed (#{status}): #{IO.iodata_to_binary(Enum.reverse(chunks))}"
    after
      left -> raise "build timeout, discard unpublished output"
    end
  end
end
