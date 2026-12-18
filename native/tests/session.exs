# Run in an isolated copy of apps/sub with its normal locked Elixir dependencies.
# Only the obsolete source-build compiler is bypassed by the external runner.
# The helper is installed by the real installer; all operations go through Sub,
# Runtime.Session, Effects, PortClient, Artifacts and the production wire codec.
defmodule NativeSessionTest do
  alias Sub.Contract.{Error, Event, ReadResult, Result, Status, WriteReceipt, WriteStatus}
  @windows match?({:win32, _}, :os.type())
  @exit if(@windows, do: {:windows_code, 42}, else: {:code, 42})

  def run(helper, fixture) do
    target = Sub.Mix.Native.target!()
    binary = File.read!(helper)
    provenance = if @windows, do: "source-development-signed", else: "source"
    :ok = Sub.Mix.Native.install!(binary, target, provenance)
    {:ok, _} = Application.ensure_all_started(:sub)
    {:ok, %{supported: false, vm_death_watch: true, pipe_binary: true}} = Sub.capabilities()

    dir =
      Path.join(
        System.tmp_dir!(),
        "sub-session-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
      )

    File.mkdir!(dir)

    try do
      duplex(fixture, dir)
      saturated_cancel(fixture, dir)
      descendant(fixture, dir)
      deadline(fixture, dir)

      if not @windows do
        terminal(fixture, dir, true)
        terminal(fixture, dir, false)
        terminal_saturated(fixture, dir)
      end

      artifact_rejection(dir)
      files = File.ls!(dir) |> Enum.sort()
      expected = ["cancel", "deadline", "descendant", "descendant.descendant", "duplex"]

      expected =
        if @windows, do: expected, else: expected ++ ["pty-false", "pty-full", "pty-true"]

      ^expected = files
      IO.puts("SESSION direct workload directory contains only independent witness markers")
    after
      :ok = Application.stop(:sub)
      File.rm_rf!(dir)
    end
  end

  defp spawn!(fixture, dir, mode, marker, opts \\ []) do
    env = %{"SUB_STARTUP_TOKEN" => "public-session"}

    env =
      case System.get_env("SystemRoot") do
        nil -> env
        value -> Map.put(env, "SystemRoot", value)
      end

    defaults = [
      cwd: dir,
      cancel_plan: [kill: 0],
      env_mode: :replace,
      env: env,
      containment: :group,
      output: %{bytes: 65_536, overflow: :block, retention_ms: 60_000},
      drain_timeout_ms: 2000,
      timeout: 10_000
    ]

    {:ok, h} = Sub.spawn(fixture, [mode, Path.join(dir, marker)], Keyword.merge(defaults, opts))
    h
  end

  defp duplex(fixture, dir) do
    h = spawn!(fixture, dir, "echo", "duplex")
    data = :binary.copy(<<0, 255, 13, 10, 128, 65>>, 4096)
    op = :crypto.strong_rand_bytes(16)
    {:ok, monitor} = Sub.monitor(h)

    receive do
      {:sub, ^monitor, id, seq, %Event{tag: :snapshot}} when id == h.id ->
        :ok = Sub.ack_monitor(monitor, seq)
    after
      5000 -> raise "public monitor initial snapshot missing"
    end

    stdout = Task.async(fn -> read_all(h, :stdout, 0, []) end)
    stderr = Task.async(fn -> read_all(h, :stderr, 0, []) end)
    n = byte_size(data)

    {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: ^n}} =
      Sub.write(h, data, op_id: op, expected_offset: 0)

    {:ok, %WriteStatus{op_id: ^op, state: :written, written_bytes: ^n}} =
      Sub.await_write(h, op, 10_000)

    {:ok, _} = Sub.close_stdin(h)
    ^data = Task.await(stdout, 15_000)
    <<0, 255, 13, 10, "err">> = Task.await(stderr, 15_000)

    {:ok,
     %Result{root_exit: @exit, termination_reason: :natural, output_complete?: true} = result} =
      Sub.wait(h, timeout: 10_000)

    check_cleanup(result.cleanup)
    true = result.id == h.id and result.incarnation == h.incarnation
    true = is_integer(result.elapsed_ms) and result.elapsed_ms >= 0
    true = is_integer(result.started_at_wall_ms) and is_integer(result.finished_at_wall_ms)
    {:ok, %Status{phase: :finalized, final: ^result, retained_bytes: retained}} = Sub.status(h)
    true = retained == n + 7
    :ok = Sub.ack(h, :stdout, 17)
    {:ok, %ReadResult{gap: {0, 17, "acknowledged"}}} = Sub.read(h, :stdout, 0)
    {:ok, %Status{final: ^result, retained_bytes: after_ack}} = Sub.status(h)
    true = after_ack == retained - 17
    :ok = Sub.ack(h, :stdout, n)
    :ok = Sub.ack(h, :stderr, 7)
    {:ok, ^result} = Sub.wait(h)
    {:ok, _} = Sub.cancel(h)
    {:ok, ^result} = Sub.wait(h)
    receive_final(monitor, h.id, result, System.monotonic_time(:millisecond) + 5000)
    :ok = Sub.demonitor(monitor)
    forget(h)

    IO.puts(
      "SESSION public concurrent duplex, write receipt, partial ACK, typed final, late cancel and monitor settlement"
    )
  end

  defp saturated_cancel(fixture, dir) do
    h =
      spawn!(fixture, dir, "flood", "cancel",
        output: %{bytes: 1024, overflow: :block},
        cancel_plan: [interrupt: 200, terminate: 400, kill: 0],
        drain_timeout_ms: 500
      )

    {:ok, %Status{retained_bytes: 1024}} =
      until_full(h, System.monotonic_time(:millisecond) + 10_000)

    {:ok, _} = Sub.cancel(h, timeout: 10_000)

    {:ok, %Result{termination_reason: :cancelled, root_exit: exit} = final} =
      Sub.wait(h, timeout: 10_000)

    true = not is_nil(exit)
    check_cleanup(final.cleanup)
    {:ok, ^final} = Sub.wait(h)
    forget(h)
    IO.puts("SESSION public cancellation while output window is saturated")
  end

  defp descendant(fixture, dir) do
    h =
      spawn!(fixture, dir, "descendant", "descendant",
        stdin: :closed,
        stderr: :discard,
        deadline_ms: 1500,
        drain_timeout_ms: 1800
      )

    {:ok, @exit} = Sub.wait(h, scope: :root, timeout: 10_000)

    {:ok, %Result{root_exit: @exit, termination_reason: :natural} = final} =
      Sub.wait(h, timeout: 10_000)

    check_cleanup(final.cleanup)
    true = File.regular?(Path.join(dir, "descendant.descendant"))

    if not @windows do
      false = final.output_complete?
      %{"stdout" => %{"end" => "truncated", "reason" => "drain_timeout"}} = final.stream_summaries
    end

    {:ok, _} = Sub.cancel(h)
    {:ok, ^final} = Sub.wait(h)
    forget(h)

    IO.puts(
      "SESSION root exit with real descendant holding output; native root cause remains natural"
    )
  end

  defp deadline(fixture, dir) do
    h = spawn!(fixture, dir, "hold", "deadline", deadline_ms: 500, stdin: :closed)
    {:error, %Error{code: :timeout}} = Sub.wait(h, timeout: 10)

    {:ok, %Result{termination_reason: :deadline} = result} = Sub.wait(h, timeout: 10_000)
    check_cleanup(result.cleanup)
    {:ok, _} = Sub.cancel(h)
    {:ok, ^result} = Sub.wait(h)
    forget(h)
    IO.puts("SESSION passive wait timeout, independent total deadline and immutable result")
  end

  defp terminal(fixture, dir, echo) do
    h =
      spawn!(fixture, dir, "terminal", "pty-#{echo}",
        io: {:terminal, %{rows: 24, columns: 80, echo: echo}}
      )

    flag = if echo, do: 1, else: 0
    initial = "PTY initial rows=24 cols=80 echo=#{flag} END"
    {prefix, cursor} = terminal_until(h, 0, "", initial)
    true = String.contains?(prefix, initial)
    {:error, %Error{code: :unsupported_capability}} = Sub.read(h, :stdout, 0)
    {:error, %Error{code: :unsupported_capability}} = Sub.close_stdin(h)
    :ok = Sub.resize(h, 31, 97)
    :ok = Sub.ack(h, :terminal, cursor)
    op = :crypto.strong_rand_bytes(16)
    {:ok, %WriteReceipt{op_id: ^op, accepted_bytes: 8}} = Sub.write(h, "payload\n", op_id: op)
    {:ok, %WriteStatus{state: :written, written_bytes: 8}} = Sub.await_write(h, op, 10_000)
    output = read_all(h, :terminal, cursor, [])
    true = String.contains?(output, "PTY resized rows=31 cols=97 echo=#{flag} END")
    true = String.contains?(output, "INPUT=payload")
    # Echo is observed on the actual master, independent of the child report.
    ^echo = String.contains?(output, "payload\r\nPTY resized")

    {:ok,
     %Result{
       root_exit: @exit,
       output_complete?: true,
       termination_reason: :natural,
       stream_summaries: %{"terminal" => %{"end" => "eof"}} = streams
     }} = Sub.wait(h, timeout: 10_000)

    ["terminal"] = Map.keys(streams)
    forget(h)

    IO.puts(
      "SESSION Linux controlling PTY initial/resize/echo=#{echo}, merged stderr, no half-close, EOF"
    )
  end

  defp terminal_until(h, cursor, acc, needle) do
    {:ok, %ReadResult{gap: nil, next_cursor: next, data: data, eof?: false}} =
      Sub.read(h, :terminal, cursor, timeout: 10_000)

    combined = acc <> data
    true = byte_size(combined) <= 65_536

    if String.contains?(combined, needle),
      do: {combined, next},
      else: terminal_until(h, next, combined, needle)
  end

  defp terminal_saturated(fixture, dir) do
    h =
      spawn!(fixture, dir, "flood", "pty-full",
        io: {:terminal, %{rows: 24, columns: 80, echo: false}},
        output: %{bytes: 1024, overflow: :block},
        drain_timeout_ms: 500
      )

    {:ok, %Status{retained_bytes: 1024}} =
      until_full(h, System.monotonic_time(:millisecond) + 10_000)

    :ok = Sub.resize(h, 31, 97)
    {:ok, _} = Sub.cancel(h, timeout: 10_000)

    {:ok, %Result{termination_reason: :cancelled, stream_summaries: %{"terminal" => _}} = result} =
      Sub.wait(h, timeout: 10_000)

    check_cleanup(result.cleanup)
    forget(h)
    IO.puts("SESSION Linux PTY resize and cancellation while output is saturated")
  end

  defp artifact_rejection(dir) do
    # Use the installed manifest (not a replacement transport or fake module).
    priv = :code.priv_dir(:sub) |> List.to_string()
    manifest = Path.join(priv, "installed-native.json")
    raw = File.read!(manifest)
    path = Path.join([priv, "native", JSON.decode!(raw)["name"]])
    true = File.regular?(path)

    try do
      bad = Map.put(JSON.decode!(raw), "sha256", String.duplicate("0", 64))
      File.write!(manifest, JSON.encode!(bad))
      {:error, %Error{code: :artifact_integrity}} = Sub.capabilities()
    after
      File.write!(manifest, raw)
    end

    {:ok, _} = Sub.capabilities()
    true = File.dir?(dir)
    IO.puts("SESSION installed artifact checksum mismatch rejected by real verifier")
  end

  defp read_all(h, ch, at, acc) do
    {:ok, %ReadResult{gap: nil, next_cursor: next, data: data, eof?: eof}} =
      Sub.read(h, ch, at, timeout: 10_000, max_bytes: 4096)

    if eof, do: IO.iodata_to_binary(Enum.reverse(acc)), else: read_all(h, ch, next, [data | acc])
  end

  defp until_full(h, deadline) do
    true = System.monotonic_time(:millisecond) < deadline
    {:ok, s} = Sub.status(h)

    if s.retained_bytes == 1024 do
      {:ok, s}
    else
      Process.sleep(10)
      until_full(h, deadline)
    end
  end

  defp receive_final(ref, id, result, deadline) do
    receive do
      {:sub, ^ref, ^id, seq, %Event{tag: :finalized, snapshot: %Status{final: ^result}}} ->
        :ok = Sub.ack_monitor(ref, seq)

      {:sub, ^ref, ^id, seq, %Event{}} ->
        :ok = Sub.ack_monitor(ref, seq)
        receive_final(ref, id, result, deadline)
    after
      max(0, deadline - System.monotonic_time(:millisecond)) ->
        raise "public final monitor missing"
    end
  end

  defp check_cleanup(value) do
    if @windows do
      {:confirmed, :strong} = value
    else
      {:unconfirmed, :observation_failed, %{"scope" => "group"}} = value
    end
  end

  defp forget(h) do
    if @windows do
      :ok = Sub.forget(h)
      {:error, %Error{code: :not_found}} = Sub.status(h)
    else
      {:error, %Error{code: :cleanup_unconfirmed}} = Sub.forget(h)
    end
  end
end

[helper, fixture] = System.argv()
NativeSessionTest.run(Path.expand(helper), Path.expand(fixture))
