defmodule Sub.DirectTest do
  use ExUnit.Case, async: false
  @moduletag :conformance
  alias Sub.Contract.{Error, Event, ReadResult, Result, Status, WriteReceipt, WriteStatus}
  @windows match?({:win32, _}, :os.type())
  @exit if(@windows, do: {:windows_code, 42}, else: {:code, 42})

  setup %{tmp_dir: dir} do
    suffix = if @windows, do: ".exe", else: ""

    fixture =
      Path.join([to_string(:code.priv_dir(:sub)), "test-fixtures", "startup_fixture" <> suffix])

    {:ok, fixture: fixture, dir: dir}
  end

  @tag :tmp_dir
  test "direct duplex, write receipts, output acknowledgements and final monitor", %{
    fixture: fixture,
    dir: dir
  } do
    {:ok, %{supported: true, vm_death_watch: true, pipe_binary: true}} = Sub.capabilities()
    duplex(fixture, dir)
  end

  @tag :tmp_dir
  test "saturated output cancellation and passive wait deadline", %{fixture: fixture, dir: dir} do
    saturated_cancel(fixture, dir)
    deadline(fixture, dir)
  end

  @tag :tmp_dir
  test "root exit while descendants own inherited output", %{fixture: fixture, dir: dir} do
    descendant(fixture, dir)
  end

  @tag :tmp_dir
  test("artifact integrity", %{dir: dir}, do: artifact_rejection(dir))

  @tag :tmp_dir
  test "concurrent direct sessions and retirement", %{fixture: fixture, dir: dir} do
    for wave <- 1..3 do
      handles =
        for i <- 1..8, do: spawn!(fixture, dir, "exit", "wave-#{wave}-#{i}", stdin: :closed)

      for h <- handles do
        {:ok, %Result{root_exit: @exit}} = Sub.wait(h, timeout: 10_000)
        forget(h)
      end
    end
  end

  @tag :tmp_dir
  test "unsupported modes are rejected before launch", %{fixture: fixture, dir: dir} do
    marker = Path.join(dir, "not-created")

    for opts <- [[io: :terminal], [lifetime: :recover], [containment: :group]] do
      {:error, %Error{code: :invalid_spec}} = Sub.spawn(fixture, ["hold", marker], opts)
      refute File.exists?(marker)
    end
  end

  @tag :tmp_dir
  test "oversized input is rejected before launch or session admission", %{
    fixture: fixture,
    dir: dir
  } do
    marker = Path.join(dir, "oversized-start")

    {:error, %Error{code: :invalid_spec, stage: :validation, detail: %{field: :start_size}}} =
      Sub.spawn(fixture, ["hold", marker, :binary.copy("x", 246_000)])

    refute File.exists?(marker)
    h = spawn!(fixture, dir, "hold", "oversized-write")

    {:error, %Error{code: :invalid_spec, stage: :write}} =
      Sub.write(h, :binary.copy(<<0>>, 65_537))

    {:ok, _} = Sub.kill(h)
    {:ok, %Result{}} = Sub.wait(h, timeout: 10_000)
    forget(h)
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
      containment: if(@windows, do: :strong, else: :root),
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

    if match?({:unix, :linux}, :os.type()) do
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
      {:confirmed, :root} = value
    end
  end

  defp forget(h) do
    :ok = Sub.forget(h)
    {:error, %Error{code: :not_found}} = Sub.status(h)
  end
end
