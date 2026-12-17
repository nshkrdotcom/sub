defmodule SubPortConsumer do
  @moduledoc "Independent port-only consumer and release entrypoint."
  def run(executable, args), do: Sub.run(executable, args)

  def smoke! do
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    {:ok, %{transport: :port}} = Sub.capabilities()
    false = Code.ensure_loaded?(SubNif)

    # Use ordinary argv-aware executables in both lifetimes. In particular,
    # cmd.exe has its own command-tail parser and is not an argv smoke test.
    {sort, newline} = sort_command()
    input = "zeta" <> newline <> "alpha" <> newline

    :ok = direct_smoke!(sort, input)
    :ok = recovery_smoke!(sort, input)
    :ok
  end

  defp sort_command do
    case :os.type() do
      {:win32, _} ->
        {Path.join(System.fetch_env!("SystemRoot"), "System32/sort.exe"), "\r\n"}

      _ ->
        {"/usr/bin/sort", "\n"}
    end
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
      :ok = write_all!(handle, input)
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
    report_controller()
    target = installed_target!()
    :ok = smoke!()
    IO.puts("Standalone port-only consumer release passed (#{target})")
    :ok
  end

  @doc "Start a live recoverable workload, then let this release VM exit."
  def release_restart_start do
    report_controller()
    installed_target!()
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    dir = System.fetch_env!("SUB_CONSUMER_RESTART_DIR")
    false = File.exists?(dir)
    {sort, newline} = sort_command()

    {:ok, h} =
      Sub.spawn(sort, [],
        lifetime: :recover,
        state_dir: dir,
        owner_death: :detach,
        deadline_ms: 180_000,
        cancel_plan: [kill: 0]
      )

    try do
      :ok = write_all!(h, "zeta" <> newline)
      {:ok, %{phase: :running, pid: pid, attachment_epoch: epoch}} = Sub.status(h)
      true = is_integer(pid) and pid > 0

      # Test evidence, not a second recovery ledger. The next release discovers
      # its actual handle from native storage and compares it to these facts.
      identity =
        Enum.join(
          [
            hex(h.namespace),
            hex(h.id),
            hex(h.incarnation),
            Integer.to_string(pid),
            Integer.to_string(epoch)
          ],
          " "
        )

      IO.puts("SUB_RESTART " <> identity)
      :ok
    rescue
      error ->
        cleanup_restart(h, dir)
        reraise(error, __STACKTRACE__)
    end
  end

  @doc "Recover the same workload through automatic startup discovery and finish its I/O."
  def release_restart_resume do
    report_controller()
    target = installed_target!()
    dir = System.fetch_env!("SUB_CONSUMER_RESTART_DIR")
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    ^dir = Application.fetch_env!(:sub, :state_dir)

    [namespace, id, inc, pid, epoch] =
      String.split(System.fetch_env!("SUB_CONSUMER_RESTART_EXPECTED"))

    expected = %Sub.Contract.Handle{
      namespace: Base.decode16!(namespace, case: :lower),
      id: Base.decode16!(id, case: :lower),
      incarnation: Base.decode16!(inc, case: :lower)
    }

    expected_pid = String.to_integer(pid)
    expected_epoch = String.to_integer(epoch) + 1

    try do
      status = await_startup(expected, dir, System.monotonic_time(:millisecond) + 30_000)
      ^expected_pid = status.pid
      ^expected_epoch = status.attachment_epoch
      {:ok, ^expected} = Sub.lookup(expected.id)
      {:ok, %{pid: ^expected_pid, attachment_epoch: ^expected_epoch}} = Sub.attach(expected)
      {_sort, newline} = sort_command()
      :ok = write_all!(expected, "alpha" <> newline)
      {:ok, _} = Sub.close_stdin(expected)
      {:ok, final} = Sub.wait(expected, timeout: 15_000)
      true = final.output_complete?
      true = final.root_exit in [{:code, 0}, {:windows_code, 0}]
      {:confirmed, _} = final.cleanup
      deadline = System.monotonic_time(:millisecond) + 15_000
      {stdout, cursor} = collect(expected, :stdout, 0, <<>>, deadline)
      {<<>>, 0} = collect(expected, :stderr, 0, <<>>, deadline)
      :ok = sorted!(stdout)
      :ok = Sub.ack(expected, :stdout, cursor)
      :ok = Sub.forget(expected)
      {:ok, %{entries: [], diagnostics: %{"records" => 0}}} = Sub.recover(read_only: true)
      File.rm_rf!(dir)
      IO.puts("Standalone release restart recovery passed (#{target})")
      :ok
    rescue
      error ->
        cleanup_restart(expected, dir)
        reraise(error, __STACKTRACE__)
    end
  end

  defp write_all!(h, data) do
    {:ok, receipt} = Sub.write(h, data)
    {:ok, %{state: :written, written_bytes: n}} = Sub.await_write(h, receipt.op_id, 15_000)
    true = n == byte_size(data)
    :ok
  end

  defp await_startup(h, dir, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    if remaining <= 0, do: raise("automatic release recovery deadline")

    # A local typed snapshot requires an authenticated local client. The raw
    # native inspection map alone cannot satisfy this check. list never attaches.
    status =
      with {:ok, entries} <- Sub.list(state_dir: dir, timeout: min(remaining, 1000)),
           %{
             snapshot:
               %Sub.Contract.Status{
                 phase: :running,
                 attached?: true,
                 freshness: :authoritative
               } = status
           } <-
             Enum.find(entries, &(&1.id == h.id and &1.incarnation == h.incarnation)) do
        status
      else
        _ -> nil
      end

    if status do
      status
    else
      receive do
      after
        min(20, remaining) -> :ok
      end

      await_startup(h, dir, deadline)
    end
  end

  defp cleanup_restart(h, dir) do
    # Only this unique test namespace and exact handle may be cleaned up. On
    # failure retain uncertain evidence and let the workload deadline apply.
    with {:ok, _} <- Sub.attach(h, state_dir: dir, owner: nil, takeover: true),
         {:ok, _} <- Sub.kill(h),
         {:ok, _} <- Sub.wait(h, timeout: 15_000) do
      Sub.forget(h)
    end
  end

  # The external acceptance runner observes this exact OS process separately
  # from the recoverable workload. A surviving child must not keep its logging
  # pipeline alive or be terminated to make a controller-exit check pass.
  defp report_controller do
    IO.puts("SUB_CONSUMER_VM " <> System.pid())
  end

  defp hex(bytes), do: Base.encode16(bytes, case: :lower)

  defp installed_target! do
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
    manifest["target"]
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
