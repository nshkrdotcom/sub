# Native registered startup, using the current production SP1 codec and OTP
# overlapped executable ports. No Mix dependencies or test-only helper mode.
root = Path.expand("../..", __DIR__)

for name <- ["contract/channel", "wire/codec", "wire/frame"] do
  Code.require_file(Path.join(root, "apps/sub/lib/sub/#{name}.ex"))
end

defmodule NativeStartupTest do
  alias Sub.Wire.Frame
  @windows match?({:win32, _}, :os.type())
  @namespace String.duplicate("01", 16)
  @session String.duplicate("02", 16)
  @incarnation String.duplicate("03", 16)
  @op String.duplicate("04", 16)
  @other_op String.duplicate("05", 16)
  @cancel %{op_id: String.duplicate("06", 16), scope: "containment"}

  def run(helper, fixture) do
    dir =
      Path.join(
        System.tmp_dir!(),
        "sub-startup-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
      )

    File.mkdir!(dir)

    try do
      owner = System.pid()
      identity = line(helper, ["vm-identity", owner])

      %{"supported" => false, "startup_only" => true, "vm_death_watch" => true} =
        JSON.decode!(line(helper, ["probe"]))

      invalid_attach(helper, owner, identity)
      cancelled_before(helper, fixture, dir, owner, identity)
      invalid_start(helper, fixture, dir, owner, identity)
      failed_launch(helper, fixture, dir, owner, identity)
      duplicate_start(helper, fixture, dir, owner, identity)
      queued_cancel(helper, fixture, dir, owner, identity)
      watched_prepared(helper, fixture)
      watched_exit(helper, fixture, dir)
      controller_loss(helper, fixture, dir, owner, identity)
      natural_exit(helper, fixture, dir, owner, identity)
    after
      File.rm_rf!(dir)
    end
  end

  defp invalid_attach(helper, owner, identity) do
    p = direct(helper, owner, identity <> "-wrong")

    try do
      ended(p)
    after
      close(p)
    end

    p = direct(helper, owner, identity)

    try do
      send_frame(p, :hello, 1, 0, %{hello(owner) | vm_identity: String.duplicate("00", 32)})
      ended(p)
    after
      close(p)
    end

    IO.puts("STARTUP wrong OS identity and HELLO identity rejected")
  end

  defp cancelled_before(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "before")

    attached(helper, owner, identity, fn p ->
      send_frame(p, :cancel, 2, 1, @cancel)
      %{"phase" => "finalizing"} = ok(p, 2)
      send_frame(p, :start, 3, 1, start(spec(fixture, dir, marker)))
      error(p, 3, "session_exists")
      false = File.exists?(marker)
    end)

    IO.puts("STARTUP cancel before registration prevents launch")
  end

  defp invalid_start(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "invalid")

    attached(helper, owner, identity, fn p ->
      data = start(spec(fixture, dir, marker))
      send_frame(p, :start, 2, 1, %{data | spec_digest: String.duplicate("00", 32)})
      error(p, 2, "invalid_spec")
      bad = %{data.spec | required_capabilities: [["terminal_resize", true]]}
      send_frame(p, :start, 3, 1, start(bad))
      error(p, 3, "unsupported_capability")
      send_frame(p, :start, 4, 1, data)
      error(p, 4, "session_exists")
      false = File.exists?(marker)
    end)

    IO.puts("STARTUP raw digest and required capabilities checked before acquisition")
  end

  defp failed_launch(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "failed")

    attached(helper, owner, identity, fn p ->
      data = start(%{spec(fixture, dir, marker) | executable: Path.join(dir, "absent.exe")})

      for req <- [2, 3] do
        send_frame(p, :start, req, 1, data)
        error(p, req, "spawn_failed")
      end

      send_frame(p, :start, 4, 1, start(spec(fixture, dir, marker), @other_op))
      error(p, 4, "session_exists")
      false = File.exists?(marker)
    end)

    IO.puts("STARTUP failed native creation seals the incarnation")
  end

  defp duplicate_start(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "duplicate")

    attached(helper, owner, identity, fn p ->
      data = start(spec(fixture, dir, marker))
      send_frame(p, :start, 2, 1, data)
      %{"phase" => "running", "pid" => pid} = ok(p, 2)
      ^pid = marker_pid(marker)
      original = line(helper, ["vm-identity", Integer.to_string(pid)])
      send_frame(p, :start, 3, 1, data)
      %{"pid" => ^pid} = ok(p, 3)
      send_frame(p, :op_status, 4, 1, %{op_id: @op})
      %{"pid" => ^pid} = ok(p, 4)
      send_frame(p, :start, 5, 1, start(spec(fixture, dir, marker), @other_op))
      error(p, 5, "session_exists")
      send_frame(p, :start, 6, 1, start(%{data.spec | args: ["exit", marker]}))
      error(p, 6, "session_exists")
      send_frame(p, :cancel, 7, 1, @cancel)
      %{"root_exit" => root_exit, "cleanup" => cleanup} = ok(p, 7)
      true = is_list(root_exit)
      expected_cleanup(cleanup)
      gone(helper, pid, original)
      ^pid = marker_pid(marker)
      send_frame(p, :cancel, 8, 1, @cancel)
      %{"root_exit" => ^root_exit} = ok(p, 8)
    end)

    IO.puts(
      "STARTUP same-op and conflicting START cannot create a second root; cancel observes native exit"
    )
  end

  defp queued_cancel(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "queued")

    attached(helper, owner, identity, fn p ->
      send_frame(p, :start, 2, 1, start(spec(fixture, dir, marker)))
      send_frame(p, :cancel, 3, 1, @cancel)
      %{kind: :reply, request: 2, epoch: 1, payload: first} = frame(p)
      true = first["status"] in ["ok", "error"]
      %{"phase" => "finalizing", "pid" => pid} = ok(p, 3)

      if is_integer(pid) do
        # Acquisition may have won the OS race, but rollback must observe it.
        absent(helper, pid)
      else
        false = File.exists?(marker)
      end

      send_frame(p, :start, 4, 1, start(spec(fixture, dir, marker), @other_op))
      error(p, 4, "session_exists")
    end)

    IO.puts("STARTUP queued cancellation seals or rolls back the registered acquisition")
  end

  defp watched_prepared(helper, fixture) do
    witness = open(fixture, ["vm"], [:exit_status])

    try do
      ready(witness, <<>>)
      {:os_pid, pid} = Port.info(witness, :os_pid)
      owner = Integer.to_string(pid)
      identity = line(helper, ["vm-identity", owner])

      attached(helper, owner, identity, fn p ->
        true = Port.command(witness, <<1>>)
        {:exit_status, 0} = event(witness)
        ended(p)
      end)
    after
      close(witness)
    end

    IO.puts("STARTUP watched process death before START ends the prepared authority")
  end

  defp watched_exit(helper, fixture, dir) do
    marker = Path.join(dir, "vm")
    witness = open(fixture, ["vm"], [:exit_status])

    try do
      ready(witness, <<>>)
      {:os_pid, pid} = Port.info(witness, :os_pid)
      owner = Integer.to_string(pid)
      identity = line(helper, ["vm-identity", owner])

      attached(helper, owner, identity, fn p ->
        send_frame(p, :start, 2, 1, start(spec(fixture, dir, marker)))
        %{"pid" => root} = ok(p, 2)
        ^root = marker_pid(marker)
        original = line(helper, ["vm-identity", Integer.to_string(root)])
        true = Port.command(witness, <<1>>)
        {:exit_status, 0} = event(witness)
        ended(p)
        gone(helper, root, original)
      end)
    after
      close(witness)
    end

    IO.puts("STARTUP death of the independently watched process forces and waits for the root")
  end

  defp controller_loss(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "control")

    attached(helper, owner, identity, fn p ->
      send_frame(p, :start, 2, 1, start(spec(fixture, dir, marker)))
      %{"pid" => root} = ok(p, 2)
      ^root = marker_pid(marker)
      original = line(helper, ["vm-identity", Integer.to_string(root)])
      close(p)
      gone(helper, root, original)
    end)

    IO.puts("STARTUP controller EOF or owner loss stops the witnessed root")
  end

  defp natural_exit(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "natural")

    attached(helper, owner, identity, fn p ->
      send_frame(p, :start, 2, 1, start(spec(fixture, dir, marker, "exit")))
      %{"pid" => pid} = ok(p, 2)
      ^pid = marker_pid(marker)
      snapshot = wait_snapshot(p, 3, System.monotonic_time(:millisecond) + 5000)
      exit_kind = if @windows, do: "windows_code", else: "code"
      %{"root_exit" => [^exit_kind, 42], "final" => nil, "cleanup" => cleanup} = snapshot
      expected_cleanup(cleanup)
    end)

    IO.puts("STARTUP natural root code 42 preserved; no fabricated final result")
  end

  defp ready(p, acc) do
    {:data, bytes} = event(p)
    data = acc <> bytes
    true = byte_size(data) <= 7
    if data == "ready\n", do: :ok, else: ready(p, data)
  end

  defp expected_cleanup(cleanup) do
    if @windows do
      ["confirmed", "strong"] = cleanup
    else
      [
        "unconfirmed",
        "observation_failed",
        %{"scope" => "group", "reason" => "group_emptiness_unverified"}
      ] = cleanup
    end
  end

  defp wait_snapshot(p, req, deadline) do
    send_frame(p, :snapshot, req, 1, %{})
    %{kind: :snapshot_reply, request: ^req, payload: snapshot} = frame(p)

    if snapshot["root_exit"] && snapshot["cleanup"] do
      snapshot
    else
      true = System.monotonic_time(:millisecond) < deadline
      Process.sleep(20)
      wait_snapshot(p, req + 1, deadline)
    end
  end

  defp spec(fixture, dir, marker, mode \\ "hold") do
    env = [["SUB_STARTUP_TOKEN", "test=value"]]

    env =
      case System.get_env("SystemRoot") do
        nil -> env
        value -> [["SystemRoot", value] | env]
      end

    %{
      executable: fixture,
      args: [mode, marker],
      cwd: dir,
      env: env,
      containment: "group",
      stdin: "closed",
      stdout: "discard",
      stderr: "discard",
      terminal: nil,
      deadline_ms: nil,
      idle_timeout_ms: nil,
      drain_timeout_ms: 100,
      on_root_exit: "terminate_containment",
      limits: %{},
      credentials: "current",
      required_capabilities: [["vm_death_watch", true]],
      cgroup_dir: nil,
      overflow: "block",
      output_bytes: 1,
      retention_ms: 1,
      cancel_plan: [["kill", 0]],
      metadata: %{label: "quoted \\\" and unicode λ"}
    }
  end

  defp start(spec, op \\ @op), do: %{op_id: op, spec_digest: hash(JSON.encode!(spec)), spec: spec}
  defp hash(s), do: Base.encode16(:crypto.hash(:sha256, s), case: :lower)

  defp hello(owner),
    do: %{
      namespace_id: @namespace,
      session_id: @session,
      incarnation: @incarnation,
      vm_identity: hash(owner),
      client_nonce: String.duplicate("07", 32),
      minor: 0,
      takeover: false
    }

  defp direct(helper, owner, identity),
    do:
      open(
        helper,
        ["direct", @namespace, @session, @incarnation, owner, identity],
        [if(@windows, do: :eof, else: :exit_status), {:packet, 4}] ++
          if(@windows, do: [:overlapped_io], else: [])
      )

  defp attached(helper, owner, identity, fun) do
    p = direct(helper, owner, identity)

    try do
      send_frame(p, :hello, 1, 0, hello(owner))

      %{
        kind: :attached,
        request: 1,
        epoch: 1,
        payload: %{"state_summary" => %{"phase" => "prepared", "pid" => nil}}
      } = frame(p)

      fun.(p)
    after
      close(p)
    end
  end

  defp marker_pid(path) do
    wait(fn ->
      case File.read(path) do
        {:ok, data} ->
          case String.split(data, "\n", trim: true) do
            [line] ->
              case String.split(line, " ") do
                [pid, "test=value"] -> {:ok, String.to_integer(pid)}
                _ -> :again
              end

            [] ->
              :again

            _ ->
              raise "more than one launch"
          end

        {:error, :enoent} ->
          :again
      end
    end)
  end

  defp gone(helper, pid, original),
    do:
      wait(fn ->
        case try_line(helper, ["vm-identity", Integer.to_string(pid)]) do
          {:ok, ^original} -> :again
          _ -> {:ok, :gone}
        end
      end)

  defp absent(helper, pid),
    do:
      wait(fn ->
        case try_line(helper, ["vm-identity", Integer.to_string(pid)]) do
          {:ok, _} -> :again
          {:error, _} -> {:ok, :gone}
        end
      end)

  defp wait(fun, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 7000

    case fun.() do
      {:ok, value} ->
        value

      :again ->
        true = System.monotonic_time(:millisecond) < deadline
        Process.sleep(20)
        wait(fun, deadline)
    end
  end

  defp line(exe, args) do
    {:ok, value} = try_line(exe, args)
    value
  end

  defp try_line(exe, args) do
    p = open(exe, args ++ ["--await-receipt"], [:exit_status])

    try do
      read_line(p, <<>>)
    after
      close(p)
    end
  end

  defp read_line(p, acc) do
    case event(p) do
      {:exit_status, code} ->
        {:error, code}

      {:data, bytes} ->
        data = acc <> bytes
        true = byte_size(data) <= 16_384

        if String.ends_with?(data, "\n") do
          true = Port.command(p, <<1>>)
          {:exit_status, 0} = event(p)
          {:ok, String.trim(data)}
        else
          read_line(p, data)
        end
    end
  end

  defp send_frame(p, k, r, e, v) do
    {:ok, bytes} = Frame.encode(k, r, e, v)
    true = Port.command(p, bytes)
  end

  defp frame(p) do
    {:data, bytes} = event(p)
    {:ok, f} = Frame.decode(bytes)
    f
  end

  defp ok(p, req) do
    %{kind: :reply, request: ^req, epoch: 1, payload: %{"status" => "ok", "result" => value}} =
      frame(p)

    value
  end

  defp error(p, req, code) do
    %{
      kind: :reply,
      request: ^req,
      epoch: 1,
      payload: %{"status" => "error", "error" => %{"code" => ^code}}
    } = frame(p)
  end

  defp ended(p) do
    case event(p) do
      :eof -> :ok
      {:exit_status, _} -> :ok
    end
  end

  defp event(p) do
    receive do
      {^p, message} -> message
    after
      12_000 -> raise "startup helper stalled"
    end
  end

  defp open(exe, args, options),
    do:
      Port.open({:spawn_executable, String.to_charlist(exe)}, [
        :binary,
        :hide,
        :use_stdio,
        {:args, Enum.map(args, &String.to_charlist/1)} | options
      ])

  defp close(p) do
    if Port.info(p), do: Port.close(p)
  rescue
    ArgumentError -> :ok
  end
end

[helper, fixture] = System.argv()
NativeStartupTest.run(Path.expand(helper), Path.expand(fixture))
