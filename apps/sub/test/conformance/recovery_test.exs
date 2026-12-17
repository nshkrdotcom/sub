defmodule Sub.RecoveryTest do
  use ExUnit.Case, async: true
  alias Sub.Test.Fixture, as: F
  alias Sub.Contract.{Error, ReadResult}
  alias Sub.Runtime.Recover
  alias Sub.Transport
  @moduletag :conformance

  test "recoverable detach and reattach keep incarnation and replay unacknowledged bytes" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    bytes = <<0, 255, 1, 13, 10>>
    F.send_bytes(h, bytes)
    expected_cursor = byte_size(bytes)
    assert {^bytes, ^expected_cursor} = read_unacked(h, expected_cursor, 2)
    assert :ok = Sub.detach(h)
    assert {:ok, _} = Sub.attach(h, state_dir: dir, takeover: true, owner: nil)
    assert {^bytes, ^expected_cursor} = read_unacked(h, expected_cursor)
    assert :ok = Sub.ack(h, :stdout, expected_cursor)
    assert {:ok, _} = Sub.close_stdin(h)
    assert F.read_all(h, :stderr) == bytes
    assert F.read_all(h, :stdout, expected_cursor) == <<>>
    assert {:ok, result} = Sub.wait(h, timeout: 10_000)
    assert result.incarnation == h.incarnation
    assert {:ok, before_recovery} = Sub.status(h)
    assert {:ok, report} = Sub.recover(state_dir: dir, takeover: true)
    assert [entry] = Enum.filter(report.entries, &(&1.id == h.id))
    assert entry.outcome == :finished
    assert entry.result == result
    assert entry.freshness == :authoritative
    assert entry.attachment == :attached
    assert {:ok, after_recovery} = Sub.status(h)
    assert after_recovery.attachment_epoch == before_recovery.attachment_epoch
    assert after_recovery.cleanup == result.cleanup
  end

  test "immediate local reattachment preserves native identity without takeover" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    bytes = <<0, 255, 13, 10, 1>>
    F.send_bytes(h, bytes)
    assert {^bytes, 5} = read_unacked(h, 5)
    assert {:ok, before} = Sub.status(h)
    assert is_integer(before.pid) and before.pid > 0

    Enum.reduce(1..3, before, fn _, previous ->
      assert :ok = Sub.detach(h)
      assert {:ok, %{phase: :running} = attached} = Sub.attach(h, state_dir: dir, owner: nil)
      assert attached.pid == previous.pid
      assert attached.incarnation == h.incarnation
      assert attached.attachment_epoch == previous.attachment_epoch + 1
      assert {^bytes, 5} = read_unacked(h, 5)
      attached
    end)

    assert :ok = Sub.ack(h, :stdout, 5)
    assert {:ok, _} = Sub.close_stdin(h)
    assert F.read_all(h, :stderr) == bytes

    assert {:ok, %{cleanup: {:confirmed, _}, output_complete?: true}} =
             Sub.wait(h, timeout: 10_000)
  end

  test "targeted native lookup exposes only the validated handle" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["exit", "0"], lifetime: :recover, state_dir: dir)
    assert {:ok, ^h} = Recover.lookup(dir, h.id)
    assert {:ok, %{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
    assert {:ok, ^h} = Recover.lookup(dir, h.id)
    assert :ok = Sub.forget(h)
    assert {:error, %Error{code: :not_found}} = Recover.lookup(dir, h.id)
  end

  test "final publication preserves reads and explicitly acknowledged prior delivery" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    bytes = <<0, 255, 13, 10, 1>>
    F.send_bytes(h, bytes)
    expected_cursor = byte_size(bytes)
    assert {^bytes, ^expected_cursor} = read_unacked(h, expected_cursor)
    # No implicit acknowledgement is allowed for a channel the consumer has not read.
    assert {:error, %Error{code: :invalid_spec}} = Sub.ack(h, :stderr, byte_size(bytes))
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, final} = Sub.wait(h, timeout: 10_000)

    # The old guardian can exit between delivery and explicit ACK.
    assert :ok = Sub.ack(h, :stdout, expected_cursor)
    assert F.read_all(h, :stdout, expected_cursor) == <<>>
    assert F.read_all(h, :stderr) == bytes
    assert {:ok, ^final} = Sub.wait(h)
    assert {:ok, acknowledged} = Sub.status(h)
    assert acknowledged.streams["stdout"]["ack"] == Integer.to_string(byte_size(bytes))
    assert acknowledged.streams["stderr"]["ack"] == Integer.to_string(byte_size(bytes))

    assert :ok = Sub.detach(h)
    assert {:ok, _} = Sub.attach(h, state_dir: dir, owner: nil)
    assert {:ok, status} = Sub.status(h)
    assert status.final == final
    assert status.streams["stdout"]["ack"] == Integer.to_string(byte_size(bytes))
    assert status.streams["stderr"]["ack"] == Integer.to_string(byte_size(bytes))
    assert is_map(final.native_stats)
    assert {:ok, %{freshness: :final, fields: fields}} = Sub.stats(h)
    assert fields["accepted_input"] == Integer.to_string(byte_size(bytes))
    assert fields["written_input"] == Integer.to_string(byte_size(bytes))
  end

  test "recovery observation does not silently remove a local owner monitor" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    parent = self()

    owner =
      spawn(fn ->
        {:ok, h} =
          Sub.spawn(F.path(), ["hold"],
            lifetime: :recover,
            state_dir: dir,
            owner_death: :terminate,
            cancel_plan: [kill: 0]
          )

        send(parent, {:owned, h})

        receive do
          :exit -> :ok
        end
      end)

    on_exit(fn -> if Process.alive?(owner), do: Process.exit(owner, :kill) end)
    assert_receive {:owned, h}, 10_000
    on_exit(fn -> F.cleanup(h, state_dir: dir) end)
    F.read_until(h, :stdout, "READY")
    assert {:ok, before} = Sub.status(h)
    assert {:ok, report} = Sub.recover(state_dir: dir)

    assert [%{outcome: :running, attachment: :attached}] =
             Enum.filter(report.entries, &(&1.id == h.id))

    assert {:ok, after_scan} = Sub.status(h)
    assert after_scan.attachment_epoch == before.attachment_epoch
    ref = Process.monitor(owner)
    send(owner, :exit)
    assert_receive {:DOWN, ^ref, :process, ^owner, :normal}, 1000

    assert {:ok, %{termination_reason: :owner_down, cleanup: {:confirmed, _}}} =
             Sub.wait(h, timeout: 10_000)
  end

  test "listing detached recovery sessions does not acquire a controller epoch" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["hold"], lifetime: :recover, state_dir: dir)
    F.read_until(h, :stdout, "READY")
    assert {:ok, before} = Sub.status(h)
    assert :ok = Sub.detach(h)

    entry = await_detached(h, dir, System.monotonic_time(:millisecond) + 10_000)
    assert entry.outcome == :running
    assert entry.freshness == :authoritative
    assert entry.snapshot["attachment_epoch"] == Integer.to_string(before.attachment_epoch)

    assert {:ok, entries} = Sub.list(state_dir: dir)
    assert %{outcome: :running, attachment: :detached} = Enum.find(entries, &(&1.id == h.id))
    assert {:ok, after_attach} = Sub.attach(h, state_dir: dir, owner: nil)
    assert after_attach.attachment_epoch == before.attachment_epoch + 1
    assert {:ok, _} = Sub.kill(h)
    assert {:ok, _} = Sub.wait(h, timeout: 10_000)
  end

  defp await_detached(h, dir, deadline) do
    assert System.monotonic_time(:millisecond) < deadline, "guardian did not observe detach"
    assert {:ok, entries} = Sub.list(state_dir: dir)

    case Enum.find(entries, &(&1.id == h.id)) do
      %{attachment: :detached, freshness: :authoritative} = entry -> entry
      _ -> await_detached(h, dir, deadline)
    end
  end

  test "startup coordinator reconciles a detached session without changing process identity" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["hold"], lifetime: :recover, state_dir: dir)
    F.read_until(h, :stdout, "READY")
    assert {:ok, before} = Sub.status(h)
    assert :ok = Sub.detach(h)
    await_detached(h, dir, System.monotonic_time(:millisecond) + 10_000)

    assert {:ok, report} = Sub.recover(state_dir: dir, read_only: true)
    assert report.diagnostics["read_only"] == true
    assert report.diagnostics["locked_records"] == 1
    assert [%{id: id, outcome: :running, attachment: :detached}] = report.entries
    assert id == h.id

    coordinator = start_supervised!({Sub.Runtime.RecoveryCoordinator, dir})
    observed = await_reconciled(h, System.monotonic_time(:millisecond) + 10_000)
    assert observed.pid == before.pid
    assert observed.incarnation == before.incarnation
    assert observed.attachment_epoch == before.attachment_epoch + 1
    assert Process.alive?(coordinator)
    assert {:ok, _} = Sub.kill(h)
    assert {:ok, _} = Sub.wait(h, timeout: 10_000)
  end

  defp await_reconciled(h, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    assert remaining > 0, "startup coordinator did not reconcile the session"

    # This observation cannot reconnect, unlike public status/attach.
    case Sub.Runtime.call(h, :recovery_observation, min(remaining, 1000)) do
      {:ok, status} -> status
      {:error, _} -> await_reconciled(h, deadline)
    end
  end

  test "native stats measure accepted input, output credits and durable ACK barriers" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    bytes = <<0, 255, 1, 13, 10>>
    F.send_bytes(h, bytes)
    assert {^bytes, 5} = read_unacked(h, 5)
    assert :ok = Sub.ack(h, :stdout, 5)
    assert {:ok, %{fields: fields}} = Sub.stats(h)
    assert fields["metrics_scope"] == "guardian"
    assert fields["accepted_input"] == "5"
    output = fields["output_metrics"]
    assert output["credit_bytes"] >= 5
    assert output["delivered_bytes"] >= 5
    assert output["acknowledged_bytes"] == 5
    assert output["manifest"]["starting"]["count"] == 1
    assert output["manifest"]["running"]["count"] == 1
    assert output["manifest"]["ack"]["count"] >= 1
    assert output["manifest"]["ack"]["failures"] == 0
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, final} = Sub.wait(h, timeout: 10_000)
    assert final.native_stats["final_guardian_input"]["accepted_bytes"] == 5
    assert final.native_stats["final_guardian_output"]["acknowledged_bytes"] == 5
  end

  test "version one maintenance client reattaches, reads, acknowledges and kills" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    bytes = <<0, 255, 13, 10, 1>>
    F.send_bytes(h, bytes)
    assert {^bytes, 5} = read_unacked(h, 5)
    assert {:ok, before} = Sub.status(h)
    assert :ok = Sub.detach(h)
    await_detached(h, dir, System.monotonic_time(:millisecond) + 10_000)

    # Use only the frozen maintenance commands, without the session runtime.
    assert {:ok, %{"entries" => [entry]}} = Recover.inspect(dir, h.id)
    assert {:ok, ^h, secret} = Recover.identity(entry)
    hex = fn bytes -> Base.encode16(bytes, case: :lower) end

    hello = %{
      namespace_id: hex.(h.namespace),
      session_id: hex.(h.id),
      incarnation: hex.(h.incarnation),
      vm_identity: hex.(:crypto.hash(:sha256, System.pid())),
      client_nonce: hex.(:crypto.strong_rand_bytes(32)),
      minor_range: [0, 4],
      takeover: false
    }

    assert {:ok, snapshot, conn} =
             Transport.open(
               "bridge",
               [dir, hello.session_id, hello.incarnation],
               hello,
               secret,
               5000
             )

    try do
      assert conn.epoch == before.attachment_epoch + 1
      assert snapshot["incarnation"] == hello.incarnation
      assert snapshot["pid"] == before.pid
      assert {:ok, _, _, conn} = Transport.request(conn, :snapshot, %{}, 5000)

      assert {:ok, %{"next_cursor" => "1"}, frames, conn} =
               Transport.request(conn, :credit, <<1, 0::64, 1::32>>, 5000)

      assert Enum.any?(frames, &match?(%{kind: :output, payload: <<1, 0::64, 0>>}, &1))

      assert {:ok, %{"ack" => "1"}, _, conn} =
               Transport.request(conn, :ack, <<1, 1::64>>, 5000)

      assert {:ok, %{"next_cursor" => "1"}, frames, conn} =
               Transport.request(conn, :credit, <<1, 0::64, 1::32>>, 5000)

      assert Enum.any?(frames, &match?(%{kind: :gap, payload: %{"from" => "0", "to" => "1"}}, &1))

      assert {:ok, %{"next_cursor" => "2"}, frames, conn} =
               Transport.request(conn, :credit, <<1, 1::64, 1::32>>, 5000)

      assert Enum.any?(frames, &match?(%{kind: :output, payload: <<1, 1::64, 255>>}, &1))

      assert {:ok, %{"accepted" => true}, _, _} =
               Transport.request(
                 conn,
                 :kill,
                 %{scope: "containment", op_id: hex.(:crypto.strong_rand_bytes(16))},
                 5000
               )
    after
      Transport.close(conn)
    end

    assert {:ok, _} = Sub.attach(h, state_dir: dir, takeover: true, owner: nil)

    assert {:ok, %{cleanup: {:confirmed, _}, incarnation: incarnation}} =
             Sub.wait(h, timeout: 10_000)

    assert incarnation == h.incarnation
    assert {:ok, status} = Sub.status(h)
    assert status.streams["stdout"]["ack"] == "1"
  end

  test "retained helpers use exact trusted build descriptors, not paths from records" do
    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    assert {:ok, target} = Transport.target()
    assert {:ok, executable} = Transport.artifact()
    binary = File.read!(executable)

    pin = %{
      "target" => target,
      "version" => "0.1.0",
      "sha256" => Base.encode16(:crypto.hash(:sha256, binary), case: :lower),
      "size" => byte_size(binary),
      "wire_major" => 1,
      "wire_minor" => 0
    }

    retained = Path.join(dir, Path.basename(executable))
    File.cp!(executable, retained)
    if not match?({:win32, _}, :os.type()), do: File.chmod!(retained, 0o700)
    descriptor = Map.put(pin, "path", retained)
    assert {:ok, ^retained} = Sub.Transport.Artifacts.retained_executable(pin, [descriptor], 5000)

    assert {:error, %Error{code: :artifact_missing}} =
             Sub.Transport.Artifacts.retained_executable(pin, [], 5000)

    assert {:error, %Error{code: :artifact_integrity}} =
             Sub.Transport.Artifacts.retained_executable(pin, [descriptor, descriptor], 5000)

    assert {:error, %Error{code: :artifact_integrity}} =
             Sub.Transport.Artifacts.retained_executable(
               Map.put(pin, "path", retained),
               [descriptor],
               5000
             )

    # A matching file length is not evidence of a matching build. The altered
    # executable must be rejected without launching it for a version probe.
    corrupt = Path.join(dir, "corrupt-" <> Path.basename(executable))
    <<first, rest::binary>> = binary
    File.write!(corrupt, <<Bitwise.bxor(first, 1), rest::binary>>)

    assert {:error, %Error{code: :artifact_integrity}} =
             Sub.Transport.Artifacts.retained_executable(
               pin,
               [Map.put(descriptor, "path", corrupt)],
               5000
             )
  end

  test "retention tooling publishes a compact executable path usable by the native launcher" do
    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    assert {:ok, target} = Transport.target()
    descriptor = Sub.Mix.Native.retain!(dir, target)
    pin = Map.delete(descriptor, "path")
    path = descriptor["path"]
    filename = if target == "x86_64-pc-windows-msvc", do: "subd.exe", else: "subd"
    assert path == Path.join([Path.expand(dir), target, pin["sha256"], filename])
    assert {:ok, ^path} = Sub.Transport.Artifacts.retained_executable(pin, [descriptor], 5000)
    assert ^descriptor = Sub.Mix.Native.retain!(dir, target)
  end

  test "recoverable records expose build provenance without exposing credentials" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["hold"], lifetime: :recover, state_dir: dir)
    F.read_until(h, :stdout, "READY")
    assert {:ok, path} = Transport.artifact()
    assert {:ok, target} = Transport.target()

    assert {:ok, [%{artifact: artifact, outcome: :running}]} =
             Sub.list(state_dir: dir, read_only: true)

    assert artifact["sha256"] ==
             Base.encode16(:crypto.hash(:sha256, File.read!(path)), case: :lower)

    assert artifact["size"] == File.stat!(path).size
    assert artifact["target"] == target
    assert artifact["wire_major"] == 1 and artifact["wire_minor"] == 0

    assert Map.keys(artifact) |> Enum.sort() ==
             ~w(sha256 size target version wire_major wire_minor)

    assert {:ok, _} = Sub.kill(h)
    assert {:ok, %{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
  end

  test "stable ID collision does not launch a second process" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    id = :crypto.strong_rand_bytes(16)
    opts = [lifetime: :recover, state_dir: dir, session_id: id, owner: nil]
    h = F.session(["hold"], opts)
    F.read_until(h, :stdout, "READY")
    assert {:ok, pid} = Sub.os_pid(h)
    assert {:error, %Error{code: :session_exists}} = Sub.spawn(F.path(), ["exit", "0"], opts)
    assert {:ok, ^pid} = Sub.os_pid(h)
    assert {:error, %Error{code: :not_finalized}} = Sub.forget(h)
    assert {:ok, _} = Sub.kill(h)
    assert {:ok, _} = Sub.wait(h, timeout: 10_000)
  end

  test "corrupt records are not treated as permission to launch or kill" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["exit", "0"], lifetime: :recover, state_dir: dir)
    assert {:ok, %{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
    assert :ok = Sub.detach(h)

    id = h.id
    name = Base.encode16(id, case: :lower)
    key = "0" <> name
    record = Path.join([dir, "sessions", name])
    manifest = Path.join(record, "manifest.json")

    # The native creator supplies the correct owner, DACL/mode and lock file.
    # Wait for the guardian or retained reader to release native custody before
    # altering its manifest. A finished snapshot alone is not a lock barrier.
    F.await_unlocked(Path.join(record, "lock"), 10_000)

    assert {:ok, [%{id: ^id, record_key: ^key, outcome: :finished}]} =
             Sub.list(state_dir: dir, read_only: true)

    original = File.read!(manifest)

    try do
      # Truncate the existing file in place, preserving its native ownership
      # and permissions. Exercise malformed content, not foreign ownership.
      File.write!(manifest, "{broken")

      assert {:ok,
              [
                %{
                  id: ^id,
                  record_key: ^key,
                  outcome: :outcome_unknown,
                  reason: "manifest_corrupt",
                  incarnation: nil,
                  snapshot: nil,
                  result: nil
                }
              ]} = Sub.list(state_dir: dir, read_only: true)

      assert {:ok, %{entries: [%{id: ^id, outcome: :outcome_unknown}]}} =
               Sub.recover(state_dir: dir)

      assert {:error, %Error{code: :outcome_unknown}} = Recover.lookup(dir, id)

      assert {:error, %Error{code: :session_exists}} =
               Sub.spawn(F.path(), ["exit", "0"],
                 lifetime: :recover,
                 state_dir: dir,
                 session_id: id,
                 owner: nil
               )

      assert File.read!(manifest) == "{broken"
    after
      # Restore only our isolated test record so the normal fixture cleanup
      # can authenticate and forget it, including after a failed assertion.
      File.write!(manifest, original)
    end
  end

  test "short-lived native inspection delivers its reply before transport closure" do
    alias Sub.Transport.PortClient

    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    assert {:ok, path} = Transport.artifact()

    for {read_only, expected} <- [{true, "error"}, {false, "ok"}] do
      assert {:ok, ref} = PortClient.connect(self(), %{path: path, args: ["inspect"]})
      on_exit(fn -> PortClient.close(ref) end)

      assert {:ok, frame} =
               Sub.Wire.encode(:hello, 1, 0, %{state_dir: dir, read_only: read_only})

      assert :ok = PortClient.send_frame(ref, frame)
      # Match the first message of either kind, not just a selective frame receive.
      assert_receive {:transport, ^ref, message}, 5000
      assert {:frame, raw} = message

      assert {:ok, %{kind: :reply, request: 1, payload: %{"status" => ^expected}}} =
               Sub.Wire.decode(raw)

      assert_receive {:transport, ^ref, {:down, reason}}, 5000
      assert reason == if(match?({:win32, _}, :os.type()), do: :stdout_eof, else: 0)
    end
  end

  test "native inspection paginates corrupt records and preserves quarantine evidence" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    assert {:error, %Error{}} = Sub.list(state_dir: dir, read_only: true)
    refute File.exists?(dir)
    assert {:ok, _} = Sub.list(state_dir: dir)

    names = Enum.map(1..17, fn n -> Base.encode16(<<n::128>>, case: :lower) end)

    for name <- names ++ ["invalid-one", "invalid-two"] do
      path = Path.join([dir, "sessions", name])
      File.mkdir!(path)
      if not match?({:win32, _}, :os.type()), do: File.chmod!(path, 0o700)
    end

    assert {:ok, %{"entries" => [first], "continuation" => cursor} = page} =
             Transport.admin("inspect", %{state_dir: dir, page_size: 1}, 5000)

    assert cursor == %{"namespace_id" => page["namespace_id"], "after" => first["record_key"]}
    refute Map.has_key?(first, "secret")

    assert {:ok, %{"entries" => [second]}} =
             Transport.admin(
               "inspect",
               %{state_dir: dir, page_size: 1, continuation: cursor},
               5000
             )

    assert second["record_key"] > first["record_key"]

    assert {:error, %Error{code: :invalid_spec}} =
             Transport.admin(
               "inspect",
               %{
                 state_dir: dir,
                 continuation: %{cursor | "namespace_id" => String.duplicate("0", 32)}
               },
               5000
             )

    assert {:ok, entries} = Sub.list(state_dir: dir, read_only: true, timeout: 15_000)
    assert length(entries) == 19
    assert Enum.all?(entries, &(&1.outcome in [:outcome_unknown, :unreachable]))
    assert length(Enum.uniq_by(entries, & &1.record_key)) == 19
    assert Enum.count(entries, &is_nil(&1.id)) == 2

    assert Enum.sort(File.ls!(Path.join(dir, "sessions"))) ==
             Enum.sort(names ++ ["invalid-one", "invalid-two"])
  end

  test "configured recovery capacity is native and conflicting admission is rejected" do
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    capacity = %{bytes: 64 * 1024 * 1024, max_active: 1, max_records: 2}
    opts = [lifetime: :recover, state_dir: dir, namespace_capacity: capacity, owner: nil]
    h = F.session(["hold"], opts)
    F.read_until(h, :stdout, "READY")
    assert {:error, %Error{code: :quota_exceeded}} = Sub.spawn(F.path(), ["exit", "0"], opts)

    assert {:error, %Error{code: :capacity_conflict}} =
             Sub.spawn(
               F.path(),
               ["exit", "0"],
               Keyword.put(opts, :namespace_capacity, %{capacity | max_records: 3})
             )

    assert {:ok, entries} = Sub.list(state_dir: dir, read_only: true)
    assert [%{id: id, outcome: :running}] = entries
    assert id == h.id
    assert {:ok, _} = Sub.kill(h)
    assert {:ok, _} = Sub.wait(h, timeout: 10_000)
    assert :ok = Sub.forget(h)
    assert {:error, %Error{code: :not_found}} = Sub.attach(h, state_dir: dir, owner: nil)
    assert {:error, %Error{code: :not_found}} = Sub.status(h)
  end

  # Pipe writes and reads have no shared message boundaries. Collect the expected
  # prefix without acknowledging it, so replay and post-finalization ACK remain
  # under test even when the operating system splits a write across reads.
  defp read_unacked(h, count, chunk_size \\ 65_536) do
    deadline = System.monotonic_time(:millisecond) + 10_000
    read_unacked(h, count, chunk_size, 0, [], deadline)
  end

  defp read_unacked(_h, count, _chunk_size, cursor, chunks, _deadline) when cursor == count do
    {IO.iodata_to_binary(Enum.reverse(chunks)), cursor}
  end

  defp read_unacked(h, count, chunk_size, cursor, chunks, deadline) do
    timeout = deadline - System.monotonic_time(:millisecond)
    assert timeout > 0, "deadline reading unacknowledged stdout"
    limit = min(count - cursor, chunk_size)

    assert {:ok,
            %ReadResult{
              channel: :stdout,
              cursor: ^cursor,
              next_cursor: next,
              data: data,
              gap: nil,
              eof?: false
            }} = Sub.read(h, :stdout, cursor, max_bytes: limit, timeout: timeout)

    assert byte_size(data) in 1..limit
    assert next == cursor + byte_size(data)
    read_unacked(h, count, chunk_size, next, [data | chunks], deadline)
  end
end
