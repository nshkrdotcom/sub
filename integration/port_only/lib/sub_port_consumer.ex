defmodule SubPortConsumer do
  @moduledoc "Independent port-only consumer and release entrypoint."
  def run(executable, args), do: Sub.run(executable, args)

  def smoke! do
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    {:ok, %{transport: :port}} = Sub.capabilities()
    false = Code.ensure_loaded?(SubNif)

    {executable, args} =
      case :os.type() do
        {:win32, _} ->
          {Path.join(System.fetch_env!("SystemRoot"), "System32/cmd.exe"),
           ["/d", "/c", "echo consumer"]}

        _ ->
          {"/bin/echo", ["consumer"]}
      end

    {:ok, %{output_complete?: true}, %{stdout: stdout}} = run(executable, args)
    "consumer" = String.trim(stdout)

    # An independent packaged consumer must also recover an immutable result
    # using only runtime APIs and the installed executable.
    dir =
      Path.join(
        System.tmp_dir!(),
        "sub-consumer-" <> Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
      )

    {:ok, handle} =
      Sub.spawn(executable, args, lifetime: :recover, state_dir: dir, stdin: :closed)

    try do
      {:ok, final} = Sub.wait(handle, timeout: 15_000)
      :ok = Sub.detach(handle)
      {:ok, _} = Sub.attach(handle, state_dir: dir, owner: nil)
      {:ok, ^final} = Sub.wait(handle, timeout: 15_000)
      deadline = System.monotonic_time(:millisecond) + 15_000
      {stdout, cursor} = collect(handle, 0, <<>>, deadline)
      "consumer" = String.trim(stdout)
      :ok = Sub.ack(handle, :stdout, cursor)
      :ok = Sub.forget(handle)
      File.rm_rf!(dir)
    rescue
      error ->
        # Preserve native evidence on failure. Cleanup must go through the
        # exact handle, never remove a possibly live native session directory.
        with {:ok, _} <- Sub.attach(handle, state_dir: dir, owner: nil, takeover: true),
             {:ok, _} <- Sub.kill(handle),
             {:ok, _} <- Sub.wait(handle, timeout: 15_000) do
          Sub.forget(handle)
        end

        reraise(error, __STACKTRACE__)
    end

    :ok
  end

  defp collect(handle, cursor, acc, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    if remaining <= 0, do: raise("consumer output deadline")
    {:ok, result} = Sub.read(handle, :stdout, cursor, timeout: remaining)
    nil = result.gap
    data = acc <> result.data
    if byte_size(data) > 1024, do: raise("unexpected consumer output size")

    if result.eof?,
      do: {data, result.next_cursor},
      else: collect(handle, result.next_cursor, data, deadline)
  end
end
