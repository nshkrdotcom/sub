defmodule Sub.RecoveryTest do
  use ExUnit.Case, async: true
  alias Sub.Test.Fixture, as: F
  alias Sub.Contract.Error
  @moduletag :conformance

  test "recoverable detach and reattach keep incarnation and replay unacknowledged bytes" do
    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    bytes = <<0, 255, 1, 13, 10>>
    F.send_bytes(h, bytes)
    assert {:ok, first} = Sub.read(h, :stdout, 0)
    assert first.data == bytes
    assert :ok = Sub.detach(h)
    assert {:ok, _} = Sub.attach(h, state_dir: dir, takeover: true, owner: nil)
    assert {:ok, replay} = Sub.read(h, :stdout, 0)
    assert replay.data == bytes
    assert :ok = Sub.ack(h, :stdout, replay.next_cursor)
    assert {:ok, _} = Sub.close_stdin(h)
    assert F.read_all(h, :stderr) == bytes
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

  test "final publication preserves reads and explicitly acknowledged prior delivery" do
    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    bytes = <<0, 255, 13, 10, 1>>
    F.send_bytes(h, bytes)
    assert {:ok, first} = Sub.read(h, :stdout, 0)
    assert first.data == bytes
    # No implicit acknowledgement is allowed for a channel the consumer has not read.
    assert {:error, %Error{code: :invalid_spec}} = Sub.ack(h, :stderr, byte_size(bytes))
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, final} = Sub.wait(h, timeout: 10_000)

    # The old guardian can exit between delivery and explicit ACK.
    assert :ok = Sub.ack(h, :stdout, first.next_cursor)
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
  end

  test "stable ID collision does not launch a second process" do
    dir = F.state_dir()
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
    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    assert {:ok, _} = Sub.list(state_dir: dir)
    id = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    record = Path.join([dir, "sessions", id])
    File.mkdir_p!(record)
    if not match?({:win32, _}, :os.type()), do: File.chmod!(record, 0o700)
    File.write!(Path.join(record, "manifest.json"), "{broken")
    assert {:ok, entries} = Sub.list(state_dir: dir)
    assert Enum.any?(entries, &(&1.outcome == :outcome_unknown))
    assert File.read!(Path.join(record, "manifest.json")) == "{broken"
  end
end
