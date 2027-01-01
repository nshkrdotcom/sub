# Use the compiled SubCore codec against the actual native guardians.
Code.require_file("../../core/sub_core/test_support/marker.exs", __DIR__)

defmodule NativeStartupTest do
  alias SubCore.Contract.WriteReceipt
  alias SubCore.Wire.Frame
  @windows match?({:win32, _}, :os.type())
  @namespace String.duplicate("01", 16)
  @session String.duplicate("02", 16)
  @incarnation String.duplicate("03", 16)
  @op String.duplicate("04", 16)
  @other_op String.duplicate("05", 16)
  @cancel %{scope: "containment"}
  # Full qualification only. Pin the actual root before cutting the gateway
  # pipe or withholding renewal. No assertion depends on elapsed wall time.
  defp direct_authority(_agent, helper, fixture, dir) do
    # Exercise the configured standalone product entrypoint directly. Full
    # agent mTLS facade cells remain separate owning integration assertions.
    agent_pid = System.pid()
    agent_identity = line(helper, ["vm-identity", agent_pid])

    for loss <- [:eof, :expiry] do
      marker = Path.join(dir, "direct-#{loss}")

      p =
        open(
          helper,
          [
            "remote-owner",
            "fixture",
            @namespace,
            @session,
            @incarnation,
            agent_pid,
            agent_identity,
            "1000",
            "10000"
          ],
          [:exit_status, {:packet, 4}] ++
            if(@windows, do: [:overlapped_io], else: [])
        )

      try do
        remote_send(p, :hello, 1, 0, %{
          host_id: "fixture",
          namespace_id: @namespace,
          session_id: @session,
          incarnation: @incarnation,
          agent_identity: agent_identity,
          minor: 0
        })

        %{kind: :attached, request: 1, epoch: 1} = remote_expect(p, :attached, 1)
        %{kind: :challenge, request: 0, payload: first} = remote_expect(p, :challenge, 0)
        selected = %{spec(fixture, dir, marker) | required_capabilities: []}
        remote_send(p, :start, 2, 1, start(selected))
        remote_send(p, :snapshot, 3, 1, %{})

        # START holds the ordinary slot until the first protected proof.
        %{
          payload: %{
            "status" => "error",
            "error" => %{
              "code" => "busy",
              "stage" => "startup",
              "detail" => %{"reason" => "original_start_pending"}
            }
          }
        } =
          remote_expect(p, :reply, 3)

        false = File.exists?(marker)
        remote_send(p, :ping, 4, 1, Map.take(first, ["challenge_seq", "nonce"]))

        %{kind: :pong, request: 4, payload: %{"challenge_seq" => 1, "lease_remaining_ms" => left}} =
          remote_expect(p, :pong, 4)

        true = left in 1..1000

        %{
          kind: :reply,
          request: 2,
          payload: %{"status" => "ok", "result" => %{"pid" => pid, "startup_operation" => @op}}
        } =
          remote_expect(p, :reply, 2)

        expect_marker!(fixture, marker, pid)
        original = line(helper, ["vm-identity", Integer.to_string(pid)])
        watcher = open(fixture, ["watch", Integer.to_string(pid)], [:exit_status, {:line, 64}])

        try do
          {:data, {:eol, "ready"}} = event(watcher)
          ^original = line(helper, ["vm-identity", Integer.to_string(pid)])
          # A duplicate uses the first receipt's original end. It cannot mint a
          # second lease; the next fresh native challenge still owns expiry.
          remote_send(p, :ping, 5, 1, Map.take(first, ["challenge_seq", "nonce"]))

          %{
            kind: :pong,
            request: 5,
            payload: %{"challenge_seq" => 1, "lease_remaining_ms" => duplicate_left}
          } = remote_expect(p, :pong, 5)

          true = duplicate_left <= left
          %{kind: :challenge, request: 0, payload: next} = remote_expect(p, :challenge, 0)
          2 = next["challenge_seq"]
          true = next["nonce"] != first["nonce"]
          remote_send(p, :ping, 6, 1, Map.take(next, ["challenge_seq", "nonce"]))

          %{kind: :pong, request: 6, payload: %{"challenge_seq" => 2}} =
            remote_expect(p, :pong, 6)

          %{kind: :challenge, request: 0, payload: %{"challenge_seq" => 3}} =
            remote_expect(p, :challenge, 0)

          if loss == :eof, do: close(p)
          {:data, {:eol, "exited"}} = event(watcher)
          true = Port.command(watcher, <<1>>)
          {:exit_status, 0} = event(watcher)
          if loss == :expiry, do: ended(p)
          gone(helper, pid, original)
        after
          close(watcher)
        end
      after
        close(p)
      end
    end

    IO.puts(
      "REMOTE DIRECT first proof, duplicate nonextension, renewal, EOF and original expiry stopped pinned roots"
    )
  end

  defp remote_send(p, kind, request, epoch, payload) do
    {:ok, bytes} =
      Frame.encode(kind, request, epoch, payload, :binary.copy(<<1>>, 48), subject(:control, 0))

    true = Port.command(p, bytes)
  end

  defp remote_expect(p, kind, request) do
    buffered = Process.get({:remote_frames, p}, [])

    case Enum.split_while(buffered, &(&1.kind != kind or &1.request != request)) do
      {before, [found | rest]} ->
        Process.put({:remote_frames, p}, before ++ rest)
        found

      {_, []} ->
        {:data, bytes} = event(p)
        {:ok, value} = Frame.decode(bytes)

        if value.kind != :event do
          true = length(buffered) < 4
          Process.put({:remote_frames, p}, buffered ++ [value])
        end

        remote_expect(p, kind, request)
    end
  end

  def run(helper, fixture, independent, agent) do
    Process.put(:native_fixture_helper, helper)

    dir =
      Path.join(
        System.tmp_dir!(),
        "sub-startup-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
      )

    File.mkdir!(dir)

    try do
      owner = System.pid()
      identity = line(helper, ["vm-identity", owner])

      %{
        "supported" => true,
        "pipe_binary" => true,
        "vm_death_watch" => true
      } =
        JSON.decode!(line(helper, ["probe"]))

      invalid_attach(helper, owner, identity)
      cancelled_before(helper, fixture, dir, owner, identity)
      invalid_start(helper, fixture, dir, owner, identity)
      refused_profile(helper, fixture, dir, owner, identity)
      failed_launch(helper, fixture, dir, owner, identity)
      duplicate_start(helper, fixture, dir, owner, identity)
      queued_cancel(helper, fixture, dir, owner, identity)
      watched_prepared(helper, fixture)
      watched_exit(helper, fixture, dir)
      controller_loss(helper, fixture, dir, owner, identity)
      direct_authority(agent, helper, fixture, dir)
      natural_exit(helper, fixture, dir, owner, identity)
      duplex(helper, fixture, dir, owner, identity)
      block_resume(helper, fixture, dir, owner, identity)
      drop_oldest(helper, fixture, dir, owner, identity)
      saturated_cancel(helper, fixture, dir, owner, identity)
      quota_stop(helper, fixture, dir, owner, identity)
      total_deadline(helper, fixture, dir, owner, identity)
      idle_activity(helper, fixture, dir, owner, identity)
      staged_cancel(helper, fixture, dir, owner, identity)
      adopted_children(helper, fixture, dir, owner, identity)
    after
      File.rm_rf!(dir)
    end

    # Use the same installed helper and test-only signed witness as the other
    # native integration cases. Failed placement roots are preserved locally.
    placement_root =
      Path.join(
        System.tmp_dir!(),
        "p" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)
      )

    port =
      open(fixture, ["placement", independent, placement_root], [:exit_status, :stderr_to_stdout])

    try do
      placement_output(port, System.monotonic_time(:millisecond) + 120_000, 65_536)
    after
      close(port)
    end
  end

  defp placement_output(port, deadline, budget) do
    remaining = deadline - System.monotonic_time(:millisecond)
    if remaining <= 0, do: raise("placement trials timed out")

    receive do
      {^port, {:data, bytes}} when byte_size(bytes) <= budget ->
        IO.binwrite(bytes)
        placement_output(port, deadline, budget - byte_size(bytes))

      {^port, {:data, _}} ->
        raise "placement diagnostics exceeded bound"

      {^port, {:exit_status, 0}} ->
        :ok

      {^port, {:exit_status, code}} ->
        raise "placement trials exited #{code}"
    after
      remaining -> raise "placement trials timed out"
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

  defp refused_profile(helper, fixture, dir, owner, identity) do
    for fields <- [%{detach_policy: "retain"}, %{lease_ms: 1000}] do
      marker = Path.join(dir, "refused-#{map_size(fields)}-#{System.unique_integer([:positive])}")

      attached(helper, owner, identity, fn p ->
        data = start(Map.merge(spec(fixture, dir, marker), fields))
        send_frame(p, :start, 2, 1, data)
        error(p, 2, "unsupported_capability")
        send_frame(p, :start, 3, 1, data)
        error(p, 3, "unsupported_capability")
        send_frame(p, :start, 4, 1, start(spec(fixture, dir, marker), @other_op))
        error(p, 4, "session_exists")
        send_frame(p, :cancel, 5, 1, @cancel)
        ok(p, 5)
        false = File.exists?(marker)
      end)
    end

    IO.puts("STARTUP unsupported Direct fields reply once and seal without acquisition")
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
      expect_marker!(fixture, marker, pid)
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
      %{"stop_reason" => "cancelled"} = ok(p, 7)

      {%{"root_exit" => root_exit, "cleanup" => cleanup}, req} =
        snapshots_until(p, 8, fn s -> s["phase"] == "finalized" end)

      true = is_list(root_exit)
      expected_cleanup(cleanup)
      gone(helper, pid, original)
      expect_marker!(fixture, marker, pid)
      send_frame(p, :cancel, req, 1, @cancel)
      %{"root_exit" => ^root_exit} = ok(p, req)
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
      %{"phase" => phase, "pid" => pid, "control_request" => "cancel"} = ok(p, 3)
      true = phase in ["finalizing", "finalized"]

      req =
        cancelled_request(p, helper, pid, marker)

      send_frame(p, :start, req, 1, start(spec(fixture, dir, marker), @other_op))
      error(p, req, "session_exists")
    end)

    IO.puts("STARTUP queued cancellation seals or rolls back the registered acquisition")
  end

  defp cancelled_request(p, helper, pid, marker) do
    if is_integer(pid) do
      {_, next} = snapshots_until(p, 4, fn s -> s["phase"] == "finalized" end)
      absent(helper, pid)
      next
    else
      false = File.exists?(marker)
      4
    end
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
        expect_marker!(fixture, marker, root)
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
      expect_marker!(fixture, marker, root)
      original = line(helper, ["vm-identity", Integer.to_string(root)])
      watcher = open(fixture, ["watch", Integer.to_string(root)], [:exit_status, {:line, 64}])

      try do
        {:data, {:eol, "ready"}} = event(watcher)
        ^original = line(helper, ["vm-identity", Integer.to_string(root)])
        close(p)
        {:data, {:eol, "exited"}} = event(watcher)
        true = Port.command(watcher, <<1>>)
        {:exit_status, 0} = event(watcher)
        gone(helper, root, original)
      after
        close(watcher)
      end
    end)

    IO.puts("STARTUP controller EOF or owner loss stops the witnessed root")
  end

  defp natural_exit(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "natural")

    attached(helper, owner, identity, fn p ->
      send_frame(p, :start, 2, 1, start(spec(fixture, dir, marker, "exit")))
      %{"pid" => pid} = ok(p, 2)
      expect_marker!(fixture, marker, pid)
      snapshot = wait_snapshot(p, 3, System.monotonic_time(:millisecond) + 5000)
      exit_kind = if @windows, do: "windows_code", else: "code"

      %{
        "phase" => "finalized",
        "root_exit" => [^exit_kind, 42],
        "final" => final,
        "cleanup" => cleanup
      } = snapshot

      %{
        "root_exit" => [^exit_kind, 42],
        "termination_reason" => "natural",
        "cleanup" => ^cleanup,
        "output_complete" => true
      } = final

      expected_cleanup(cleanup)
    end)

    IO.puts("STARTUP natural root code 42 preserved in immutable final result")
  end

  defp duplex(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "duplex")
    data = :binary.copy(<<0, 255, 13, 10, 128, 65>>, 4096)
    op = :binary.copy(<<8>>, 16)

    attached(helper, owner, identity, fn p ->
      profile = %{
        spec(fixture, dir, marker, "echo")
        | stdin: "pipe",
          stdout: "capture",
          stderr: "capture",
          output_bytes: 131_072,
          drain_timeout_ms: 5000
      }

      send_frame(p, :start, 2, 1, start(profile))
      %{"phase" => "running", "stdin_closed" => false} = ok(p, 2)
      send_frame(p, :ack, 3, 1, <<1, 1::64>>)
      error(p, 3, "invalid_spec")
      request = <<op::binary, 0::64, data::binary>>
      send_frame(p, :write, 4, 1, request)

      {:ok, %WriteReceipt{op_id: ^op, input_offset: 0, accepted_bytes: n}} =
        WriteReceipt.decode(ok(p, 4), op)

      true = n == byte_size(data)
      send_frame(p, :write, 5, 1, request)
      %{"input_offset" => "0", "accepted_bytes" => ^n} = ok(p, 5)
      send_frame(p, :write, 6, 1, <<op::binary, 0::64, 9>>)
      error(p, 6, "invalid_spec")

      {:error, :invalid_frame} =
        Frame.encode(
          :close_stdin,
          2,
          1,
          %{op_id: Base.encode16(op, case: :lower)},
          :binary.copy(<<1>>, 48),
          subject(:data, 1)
        )

      %{"stdin_close_requested" => false} = snapshot(p, 7)
      send_frame(p, :close_stdin, 8, 1, %{})
      %{"stdin_close_requested" => true} = ok(p, 8)

      {^data, req} =
        read_all(p, 9, :stdout, 0, <<>>, System.monotonic_time(:millisecond) + 10_000)

      {<<0, 255, 13, 10, "err">>, req} =
        read_all(p, req, :stderr, 0, <<>>, System.monotonic_time(:millisecond) + 10_000)

      send_frame(p, :op_status, req, 1, %{op_id: Base.encode16(op, case: :lower)})

      {:ok, %WriteReceipt{state: :written, written_bytes: ^n}} =
        WriteReceipt.decode(ok(p, req), op)

      snap = wait_snapshot(p, req + 1, System.monotonic_time(:millisecond) + 5000)
      exit_kind = if @windows, do: "windows_code", else: "code"

      %{
        "root_exit" => [^exit_kind, 42],
        "retained_bytes" => 0,
        "stdin_closed" => true,
        "stdin_close_requested" => true,
        "control_request" => "none",
        "streams" => streams
      } = snap

      %{"stdout" => %{"complete" => true}, "stderr" => %{"complete" => true}} = streams
    end)

    IO.puts(
      "STREAMING byte-exact duplex, duplicate input receipt, ordered EOF, independent stderr, ACK release"
    )
  end

  defp read_all(p, req, channel, cursor, acc, deadline) do
    true = System.monotonic_time(:millisecond) < deadline
    {result, req} = read_once(p, req, channel, cursor, 8192)

    case result do
      :busy ->
        read_all(p, acknowledge_change(p, req, deadline), channel, cursor, acc, deadline)

      %SubCore.Contract.ReadResult{eof?: true, next_cursor: ^cursor} ->
        {acc, req}

      %SubCore.Contract.ReadResult{data: bytes, next_cursor: next, gap: nil}
      when byte_size(bytes) > 0 ->
        true = byte_size(acc) + byte_size(bytes) <= 131_072
        send_frame(p, :ack, req, 1, <<Frame.channel(channel), next::64>>)
        _ = ok(p, req)
        read_all(p, req + 1, channel, next, acc <> bytes, deadline)
    end
  end

  defp read_once(p, req, channel, cursor, limit) do
    send_frame(p, :credit, req, 1, <<Frame.channel(channel), cursor::64, limit::32>>)

    case frame(p) do
      %{
        kind: :reply,
        request: ^req,
        payload: %{"status" => "error", "error" => %{"code" => "busy", "retry" => "safe"}}
      } ->
        {:busy, req + 1}

      %{kind: kind, request: ^req, epoch: 1} = data when kind in [:output, :gap, :stream_end] ->
        {:ok, result} = SubCore.Delivery.parse(channel, cursor, limit, [data])
        {result, req + 1}
    end
  end

  defp block_resume(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "block_resume")

    attached(helper, owner, identity, fn p ->
      profile = %{
        spec(fixture, dir, marker, "small_burst")
        | stdout: "capture",
          output_bytes: 1024,
          drain_timeout_ms: 5000
      }

      send_frame(p, :start, 2, 1, start(profile))
      _ = ok(p, 2)
      {_, req} = snapshots_until(p, 3, fn s -> s["retained_bytes"] == 1024 end)

      {bytes, req} =
        read_all(p, req, :stdout, 0, <<>>, System.monotonic_time(:millisecond) + 10_000)

      true = bytes == :binary.copy(<<0xA5>>, 16_384)
      snap = wait_snapshot(p, req, System.monotonic_time(:millisecond) + 5000)

      %{
        "retained_bytes" => 0,
        "stop_reason" => nil,
        "streams" => %{"stdout" => %{"complete" => true}}
      } = snap
    end)

    IO.puts("STREAMING block window resumes repeatedly only after ACK")
  end

  defp drop_oldest(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "drop")

    attached(helper, owner, identity, fn p ->
      profile = %{
        spec(fixture, dir, marker, "burst")
        | stdout: "capture",
          overflow: "drop_oldest",
          output_bytes: 1024,
          drain_timeout_ms: 5000
      }

      send_frame(p, :start, 2, 1, start(profile))
      _ = ok(p, 2)

      {snap, req} =
        snapshots_until(p, 3, fn s -> get_in(s, ["streams", "stdout", "closed"]) == true end)

      %{
        "retained_bytes" => 1024,
        "streams" => %{
          "stdout" => %{"next" => "2097152", "earliest" => earliest, "dropped_oldest" => true}
        }
      } = snap

      from = String.to_integer(earliest)
      true = from == 2_097_152 - 1024

      {%SubCore.Contract.ReadResult{gap: {0, ^from, "drop_oldest"}}, req} =
        read_once(p, req, :stdout, 0, 1024)

      send_frame(p, :ack, req, 1, <<1, from::64>>)
      _ = ok(p, req)

      {%SubCore.Contract.ReadResult{data: bytes, next_cursor: 2_097_152}, req} =
        read_once(p, req + 1, :stdout, from, 1024)

      true = bytes == :binary.copy(<<0xA5>>, 1024)
      send_frame(p, :ack, req, 1, <<1, 2_097_152::64>>)
      _ = ok(p, req)

      {%SubCore.Contract.ReadResult{eof?: true}, _} =
        read_once(p, req + 1, :stdout, 2_097_152, 1024)
    end)

    IO.puts("STREAMING drop-oldest retains newest suffix and explicit acknowledged gap")
  end

  defp saturated_cancel(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "saturated")

    attached(helper, owner, identity, fn p ->
      profile = %{
        spec(fixture, dir, marker, "flood")
        | stdin: "pipe",
          stdout: "capture",
          output_bytes: 1024,
          drain_timeout_ms: 1000
      }

      send_frame(p, :start, 2, 1, start(profile))
      %{"pid" => pid} = ok(p, 2)
      original = line(helper, ["vm-identity", Integer.to_string(pid)])
      op = :binary.copy(<<10>>, 16)
      send_frame(p, :write, 3, 1, <<op::binary, 0::64, :binary.copy(<<65>>, 65_536)::binary>>)
      %{"accepted_bytes" => 65_536} = ok(p, 3)
      {_, req} = snapshots_until(p, 4, fn s -> s["retained_bytes"] == 1024 end)
      send_frame(p, :cancel, req, 1, @cancel)

      %{
        "control_request" => "cancel",
        "stop_reason" => "cancelled",
        "retained_bytes" => retained
      } = ok(p, req)

      true = retained <= 1024

      # The CANCEL receipt confirms intent. Physical stdin closure can follow it.
      {%{"root_exit" => root, "stdin_closed" => true, "cleanup" => cleanup}, next} =
        snapshots_until(p, req + 1, fn s -> s["phase"] == "finalized" end)

      expected_cleanup(cleanup)
      true = is_list(root)
      gone(helper, pid, original)
      send_frame(p, :op_status, next, 1, %{op_id: Base.encode16(op, case: :lower)})
      %{"state" => state, "written_bytes" => written} = ok(p, next)
      true = written in 0..65_536
      true = state in ["written", "partial"] or (@windows and state == "unknown")
    end)

    IO.puts("STREAMING cancellation with blocked output credit and pending input")
  end

  defp quota_stop(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "quota")

    attached(helper, owner, identity, fn p ->
      profile = %{
        spec(fixture, dir, marker, "flood")
        | stdout: "capture",
          overflow: "terminate",
          output_bytes: 1024,
          drain_timeout_ms: 1000
      }

      send_frame(p, :start, 2, 1, start(profile))
      _ = ok(p, 2)
      {snap, _req} = snapshots_until(p, 3, fn s -> is_list(s["root_exit"]) end)

      %{
        "stop_reason" => "output_quota",
        "retained_bytes" => retained,
        "streams" => %{"stdout" => %{"discarded" => true}}
      } = snap

      true = retained <= 1024
    end)

    IO.puts("STREAMING output quota forces workload and records discarded tail")
  end

  defp snapshot(p, request) do
    send_frame(p, :snapshot, request, 1, %{})
    %{kind: :snapshot_reply, request: ^request, payload: value} = frame_for(p, request)
    value
  end

  defp snapshots_until(p, req, predicate, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 10_000
    true = System.monotonic_time(:millisecond) < deadline
    send_frame(p, :snapshot, req, 1, %{})
    %{kind: :snapshot_reply, request: ^req, payload: snap} = frame(p)

    if predicate.(snap) do
      {snap, req + 1}
    else
      snapshots_until(p, acknowledge_change(p, req + 1, deadline), predicate, deadline)
    end
  end

  defp total_deadline(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "deadline")

    attached(helper, owner, identity, fn p ->
      profile = %{spec(fixture, dir, marker) | deadline_ms: 400}
      send_frame(p, :start, 2, 1, start(profile))
      %{"pid" => pid} = ok(p, 2)
      expect_marker!(fixture, marker, pid)
      {snap, req} = snapshots_until(p, 3, fn s -> s["phase"] == "finalized" end)
      %{"final" => %{"termination_reason" => "deadline"} = final, "cleanup" => cleanup} = snap
      expected_cleanup(cleanup)
      send_frame(p, :cancel, req, 1, @cancel)
      %{"final" => ^final} = ok(p, req)
      absent(helper, pid)
    end)

    IO.puts("LIFECYCLE total deadline forces once and late cancel cannot change the final result")
  end

  defp idle_activity(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "idle")

    attached(helper, owner, identity, fn p ->
      profile = %{
        spec(fixture, dir, marker, "pulse")
        | stdout: "capture",
          output_bytes: 1024,
          idle_timeout_ms: 800
      }

      send_frame(p, :start, 2, 1, start(profile))
      %{"pid" => pid} = ok(p, 2)
      expect_marker!(fixture, marker, pid)
      snap = wait_snapshot(p, 3, System.monotonic_time(:millisecond) + 10_000)

      %{
        "final" => %{"termination_reason" => "deadline", "elapsed_ms" => elapsed},
        "streams" => %{"stdout" => %{"next" => "5"}},
        "cleanup" => cleanup
      } = snap

      # Five pulses at 100ms intervals extend the 800ms idle window.
      # Snapshot traffic does not extend it further.
      true = elapsed >= 1100
      expected_cleanup(cleanup)
      absent(helper, pid)
    end)

    IO.puts("LIFECYCLE native output extends idle deadline; snapshots do not")
  end

  defp adopted_children(helper, fixture, dir, owner, identity) do
    if not match?({:win32, _}, :os.type()) do
      %{"containment_available" => scopes} = JSON.decode!(line(helper, ["probe"]))

      if "group" in scopes do
        orphan_burst(helper, fixture, dir, owner, identity)
      end
    end
  end

  defp orphan_burst(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "orphan-burst")
    profile = %{spec(fixture, dir, marker, "orphan-root") | containment: "group"}

    attached(helper, owner, identity, fn port ->
      send_frame(port, :start, 2, 1, start(profile))
      %{"pid" => root} = ok(port, 2)
      # The original root publishes only after pinned pidfds report
      # reaping, while it is still alive and awaiting our release.
      SubTest.Marker.expect!(fixture, marker <> ".ready", "ready", 12_000)
      deadline = System.monotonic_time(:millisecond) + 5000
      # Root status remains owned by Child, and ordinary progress continues.
      send_frame(port, :snapshot, 3, 1, %{})

      %{kind: :snapshot_reply, request: 3, payload: %{"pid" => ^root, "root_exit" => nil}} =
        frame(port)

      File.write!(marker <> ".release", "1")

      %{"root_exit" => ["code", 42], "cleanup" => ["confirmed", "group"]} =
        wait_snapshot(port, 4, deadline)
    end)

    IO.puts("LIFECYCLE adopted orphan burst reaped while original root is live")
  end

  defp staged_cancel(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "stages")
    plan = [["interrupt", 100], ["terminate", 2000], ["kill", 0]]
    base = %{spec(fixture, dir, marker) | cancel_plan: plan}

    profile =
      if @windows do
        base
      else
        # Ignore INT before exec, leaving TERM available. The fixture marker
        # witnesses that the dispositions are installed and exec has happened.
        %{
          base
          | executable: "/bin/sh",
            args: ["-c", "trap '' INT; exec \"$1\" hold \"$2\"", "sh", fixture, marker]
        }
      end

    attached(helper, owner, identity, fn p ->
      send_frame(p, :start, 2, 1, start(profile))
      %{"pid" => pid} = ok(p, 2)
      expect_marker!(fixture, marker, pid)
      send_frame(p, :cancel, 3, 1, @cancel)
      _ = ok(p, 3)
      snap = wait_snapshot(p, 4, System.monotonic_time(:millisecond) + 10_000)

      %{
        "final" => %{"termination_reason" => "cancelled", "root_exit" => exit},
        "cleanup" => cleanup
      } = snap

      if @windows do
        ["windows_code", 1] = exit
      else
        ["signal", 15, nil, false] = exit
      end

      expected_cleanup(cleanup)
      absent(helper, pid)
    end)

    if match?({:unix, :linux}, :os.type()) do
      preempt(helper, fixture, dir, owner, identity)
    end

    IO.puts(
      "LIFECYCLE staged cancel, unsupported Windows stages skipped; Linux explicit kill preempts grace"
    )
  end

  defp preempt(helper, fixture, dir, owner, identity) do
    marker = Path.join(dir, "preempt")

    profile = %{
      spec(fixture, dir, marker)
      | executable: "/bin/sh",
        args: ["-c", "trap '' INT TERM; exec \"$1\" hold \"$2\"", "sh", fixture, marker],
        cancel_plan: [["interrupt", 6000], ["terminate", 6000], ["kill", 0]]
    }

    attached(helper, owner, identity, fn p ->
      send_frame(p, :start, 2, 1, start(profile))
      %{"pid" => pid} = ok(p, 2)
      expect_marker!(fixture, marker, pid)
      started = System.monotonic_time(:millisecond)

      for req <- [3, 4] do
        send_frame(p, :cancel, req, 1, @cancel)

        %{"phase" => "finalizing", "root_exit" => nil, "control_request" => "cancel"} =
          ok(p, req)
      end

      send_frame(p, :snapshot, 5, 1, %{})
      %{kind: :snapshot_reply, request: 5, payload: %{"root_exit" => nil}} = frame(p)
      send_frame(p, :kill, 6, 1, @cancel)
      %{"stop_reason" => "cancelled", "control_request" => "kill"} = ok(p, 6)
      true = System.monotonic_time(:millisecond) - started < 6000
      snap = wait_snapshot(p, 7, System.monotonic_time(:millisecond) + 10_000)

      %{
        "final" => %{
          "termination_reason" => "cancelled",
          "root_exit" => ["signal", 9, nil, false]
        },
        "cleanup" => cleanup
      } = snap

      expected_cleanup(cleanup)
      absent(helper, pid)
    end)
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
      ["confirmed", "root"] = cleanup
    end
  end

  defp wait_snapshot(p, req, deadline) do
    {snapshot, _} = snapshots_until(p, req, &(&1["phase"] == "finalized"), deadline)
    snapshot
  end

  # native frame permits one unacknowledged event. A change can precede the reply
  # we're reading, so retain its sequence and acknowledge before retrying.
  defp acknowledge_change(p, req, deadline) do
    seq =
      Process.delete({:event, p}) ||
        receive do
          {^p, {:data, bytes}} ->
            {:ok, %{kind: :event, epoch: 1, payload: %{"event_seq" => seq}}} = Frame.decode(bytes)
            seq
        after
          max(0, deadline - System.monotonic_time(:millisecond)) -> raise "missing change event"
        end

    send_frame(p, :event_ack, req, 1, %{event_seq: seq})
    %{"event_seq" => ^seq} = ok(p, req)
    req + 1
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
      containment: if(@windows, do: "strong", else: "root"),
      stdin: "closed",
      stdout: "discard",
      stderr: "discard",
      bootstrap: nil,
      deadline_ms: nil,
      idle_timeout_ms: nil,
      drain_timeout_ms: 100,
      required_capabilities: [["vm_death_watch", true]],
      overflow: "block",
      output_bytes: 0,
      retention_ms: 60_000,
      cancel_plan: [["kill", 0]]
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
      minor: 0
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

  defp expect_marker!(fixture, path, pid) do
    SubTest.Marker.expect!(fixture, path, "#{pid} test=value\n", 7000)
  end

  defp gone(helper, pid, original) do
    case try_line(helper, ["vm-identity", Integer.to_string(pid)]) do
      {:ok, current} -> true = current != original
      {:error, code} -> true = code != 0
    end
  end

  defp absent(helper, pid) do
    {:error, code} = try_line(helper, ["vm-identity", Integer.to_string(pid)])
    true = code != 0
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

  defp subject(role, generation) do
    %{
      role: role,
      generation: generation,
      namespace: Base.decode16!(@namespace, case: :lower),
      id: Base.decode16!(@session, case: :lower),
      incarnation: Base.decode16!(@incarnation, case: :lower)
    }
  end

  defp send_frame(p, kind, logical, epoch, payload) do
    role =
      if kind in [:write, :close_stdin, :credit, :ack] or
           (kind == :op_status and payload[:op_id] != @op), do: :data, else: :control

    previous = Process.get({:fixture_request, p, role}, if(role == :data, do: 1, else: 0))
    request = previous + 1
    Process.put({:fixture_request, p, role}, request)
    binding = if role == :data, do: Process.get({:fixture_data, p})
    selected = if binding, do: binding.subject, else: subject(:control, 0)
    {:ok, bytes} = Frame.encode(kind, request, epoch, payload, :binary.copy(<<1>>, 48), selected)
    pending = Process.get({:fixture_pending, p}, [])
    true = length(pending) < 3
    Process.put({:fixture_pending, p}, pending ++ [{role, request, logical}])
    if role == :data, do: data_send(binding, bytes), else: true = Port.command(p, bytes)
  end

  defp frame(p) do
    [{_, _, logical} | _] = Process.get({:fixture_pending, p}, [])
    frame_for(p, logical)
  end

  defp frame_for(p, logical) do
    buffered = Process.get({:fixture_replies, p}, %{})

    case Map.pop(buffered, logical) do
      {nil, _} ->
        pending = Process.get({:fixture_pending, p}, [])
        {role, _, ^logical} = Enum.find(pending, &(elem(&1, 2) == logical))

        bytes =
          if role == :data do
            data_recv(Process.get({:fixture_data, p}))
          else
            {:data, packet} = event(p)
            packet
          end

        {:ok, received} = Frame.decode(bytes)

        cond do
          received.kind == :event ->
            nil = Process.put({:event, p}, received.payload["event_seq"])

          received.kind == :data_offer ->
            associate_data(p, received.payload)

          true ->
            {^role, request, original} =
              Enum.find(pending, &(elem(&1, 0) == role and elem(&1, 1) == received.request))

            selected =
              if role == :data,
                do: Process.get({:fixture_data, p}).subject,
                else: subject(:control, 0)

            true = received.context == :binary.copy(<<1>>, 48) and received.subject == selected
            Process.put({:fixture_pending, p}, List.delete(pending, {role, request, original}))

            Process.put(
              {:fixture_replies, p},
              Map.put(buffered, original, %{received | request: original})
            )
        end

        frame_for(p, logical)

      {found, rest} ->
        Process.put({:fixture_replies, p}, rest)
        found
    end
  end

  defp associate_data(p, offer) do
    nil = Process.get({:fixture_data, p})
    now = System.monotonic_time(:millisecond)

    handle = %{
      host: "local",
      mode: :local_direct,
      namespace: Base.decode16!(@namespace, case: :lower),
      id: Base.decode16!(@session, case: :lower),
      incarnation: Base.decode16!(@incarnation, case: :lower)
    }

    {:ok, binding} = SubCore.Wire.DataBinding.offer(handle, 1, offer, now, now + 10_000)

    connection =
      if @windows do
        {:port,
         open(
           Process.get(:native_fixture_helper),
           [
             "data-bridge",
             offer["endpoint"],
             Integer.to_string(max(1, binding.deadline - System.monotonic_time(:millisecond)))
           ],
           [:exit_status, {:packet, 4}, :overlapped_io]
         )}
      else
        {:ok, socket} =
          :gen_tcp.connect(
            {:local, String.to_charlist(offer["endpoint"])},
            0,
            [
              {:inet_backend, :inet},
              :binary,
              packet: 4,
              packet_size: 4096,
              active: false,
              send_timeout: 10_000,
              send_timeout_close: true
            ],
            max(1, binding.deadline - now)
          )

        {:socket, socket}
      end

    binding = Map.put(binding, :connection, connection)

    {:ok, hello} =
      Frame.encode(
        :hello,
        1,
        1,
        SubCore.Wire.DataBinding.hello(binding),
        :binary.copy(<<1>>, 48),
        binding.subject
      )

    data_send(binding, hello)

    {:ok,
     %{kind: :attached, request: 1, epoch: 1, payload: ready, subject: selected, context: context}} =
      Frame.decode(data_recv(binding))

    true = selected == binding.subject and context == :binary.copy(<<1>>, 48)
    true = SubCore.Wire.DataBinding.ready?(binding, ready)

    if elem(connection, 0) == :socket,
      do: :ok = :inet.setopts(elem(connection, 1), packet_size: Frame.packet_limit(:data))

    Process.put({:fixture_data, p}, binding)
  end

  defp data_send(%{connection: {:port, port}}, bytes), do: true = Port.command(port, bytes)
  defp data_send(%{connection: {:socket, socket}}, bytes), do: :ok = :gen_tcp.send(socket, bytes)

  defp data_recv(%{connection: {:port, port}}) do
    {:data, bytes} = event(port)
    bytes
  end

  defp data_recv(%{connection: {:socket, socket}}) do
    {:ok, bytes} = :gen_tcp.recv(socket, 0, 12_000)
    bytes
  end

  defp ok(p, req) do
    %{kind: :reply, request: ^req, epoch: 1, payload: %{"status" => "ok", "result" => value}} =
      frame_for(p, req)

    value
  end

  defp error(p, req, code) do
    %{
      kind: :reply,
      request: ^req,
      epoch: 1,
      payload: %{"status" => "error", "error" => %{"code" => ^code}}
    } = frame_for(p, req)
  end

  defp ended(p) do
    case event(p) do
      :eof ->
        :ok

      {:exit_status, _} ->
        :ok

      {:data, bytes} ->
        {:ok, %{kind: :event}} = Frame.decode(bytes)
        ended(p)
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
    case Process.delete({:fixture_data, p}) do
      %{connection: {:port, data}} -> close(data)
      %{connection: {:socket, socket}} -> :gen_tcp.close(socket)
      nil -> :ok
    end

    for key <- [:event, :fixture_pending, :fixture_replies, :remote_frames],
        do: Process.delete({key, p})

    for role <- [:control, :data], do: Process.delete({:fixture_request, p, role})
    if Port.info(p), do: Port.close(p)
  rescue
    ArgumentError -> :ok
  end
end

[helper, fixture, independent, agent] = System.argv()

NativeStartupTest.run(
  Path.expand(helper),
  Path.expand(fixture),
  Path.expand(independent),
  Path.expand(agent)
)
