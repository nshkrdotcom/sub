defmodule SubPortConsumer do
  @moduledoc "Independent port-only consumer and release entrypoint."
  def run(executable, args), do: Sub.run(executable, args)

  def smoke! do
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    {:ok, %{transport: :port}} = Sub.capabilities()
    false = Code.ensure_loaded?(SubNif)

    # Use ordinary argv-aware executables in both lifetimes. In particular,
    # cmd.exe has its own command-tail parser and is not an argv smoke test.
    {sort, input} =
      case :os.type() do
        {:win32, _} ->
          {Path.join(System.fetch_env!("SystemRoot"), "System32/sort.exe"), "zeta\r\nalpha\r\n"}

        _ ->
          {"/usr/bin/sort", "zeta\nalpha\n"}
      end

    :ok = direct_smoke!(sort, input)
    :ok = recovery_smoke!(sort, input)
    :ok
  end

  defp direct_smoke!(sort, input) do
    # Exercise a real filename argument containing spaces, without shell
    # interpolation, a test fixture executable, or build-time dependencies.
    path = Path.join(System.tmp_dir!(), "sub consumer #{unique_name()}.txt")
    File.write!(path, input, [:exclusive])

    try do
      {:ok, final, %{stdout: stdout, stderr: <<>>}} = run(sort, [path])
      true = final.output_complete?
      true = final.root_exit in [{:code, 0}, {:windows_code, 0}]
      {:confirmed, _} = final.cleanup
      {:ok, handle} = Sub.lookup(final.id)
      :ok = Sub.forget(handle)
      {:error, %{code: :not_found}} = Sub.lookup(final.id)
      :ok = sorted!(stdout)
    after
      File.rm!(path)
    end
  end

  defp recovery_smoke!(sort, input) do
    # An independent packaged consumer must also recover an immutable result
    # using only runtime APIs and the installed executable.
    dir = Path.join(System.tmp_dir!(), "sub-consumer-" <> unique_name())

    {:ok, handle} = Sub.spawn(sort, [], lifetime: :recover, state_dir: dir)

    try do
      {:ok, receipt} = Sub.write(handle, input)

      {:ok, %{state: :written, written_bytes: written}} =
        Sub.await_write(handle, receipt.op_id, 15_000)

      true = written == byte_size(input)
      {:ok, before} = Sub.status(handle)
      true = is_integer(before.pid) and before.pid > 0
      :ok = Sub.detach(handle)
      {:ok, %{phase: :running} = attached} = Sub.attach(handle, state_dir: dir, owner: nil)
      true = attached.pid == before.pid
      true = attached.incarnation == handle.incarnation
      true = attached.attachment_epoch == before.attachment_epoch + 1
      {:ok, _} = Sub.close_stdin(handle)
      {:ok, final} = Sub.wait(handle, timeout: 15_000)
      true = final.output_complete?
      true = final.root_exit in [{:code, 0}, {:windows_code, 0}]
      {:confirmed, _} = final.cleanup
      :ok = Sub.detach(handle)
      {:ok, _} = Sub.attach(handle, state_dir: dir, owner: nil)
      {:ok, ^final} = Sub.wait(handle, timeout: 15_000)
      deadline = System.monotonic_time(:millisecond) + 15_000
      {stdout, cursor} = collect(handle, :stdout, 0, <<>>, deadline)
      {<<>>, 0} = collect(handle, :stderr, 0, <<>>, deadline)
      :ok = sorted!(stdout)
      :ok = Sub.ack(handle, :stdout, cursor)
      :ok = Sub.forget(handle)

      {:ok, %{entries: [], diagnostics: diagnostics}} =
        Sub.recover(state_dir: dir, read_only: true)

      0 = diagnostics["records"]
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

  defp unique_name, do: Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)

  defp sorted!(stdout) do
    ["alpha", "zeta"] = String.split(stdout, ["\r\n", "\n"], trim: true)
    :ok
  end

  @doc "Run the same consumer checks inside an assembled OTP release."
  def release_smoke do
    # The release must use its own installed bytes, not a checkout's build priv.
    false = Code.ensure_loaded?(Mix)
    root = System.fetch_env!("RELEASE_ROOT") |> Path.expand()
    priv = :code.priv_dir(:sub) |> List.to_string() |> Path.expand()
    relative = Path.relative_to(priv, root)
    true = Path.type(relative) == :relative and not String.starts_with?(relative, "../")
    %File.Stat{type: :directory} = File.lstat!(priv)
    manifest = File.read!(Path.join(priv, "installed-native.json")) |> JSON.decode!()
    name = manifest["name"]
    true = is_binary(name) and name == Path.basename(name)
    %File.Stat{type: :regular, size: size} = File.lstat!(Path.join([priv, "native", name]))
    ^size = manifest["size"]
    :ok = smoke!()
    IO.puts("Standalone port-only consumer release passed (#{manifest["target"]})")
    :ok
  end

  defp collect(handle, channel, cursor, acc, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    if remaining <= 0, do: raise("consumer output deadline")
    {:ok, result} = Sub.read(handle, channel, cursor, timeout: remaining)
    nil = result.gap
    data = acc <> result.data
    if byte_size(data) > 1024, do: raise("unexpected consumer output size")

    if result.eof?,
      do: {data, result.next_cursor},
      else: collect(handle, channel, result.next_cursor, data, deadline)
  end
end
