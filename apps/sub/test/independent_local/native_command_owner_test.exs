defmodule SubCore.NativeCommandOwnerTest do
  use ExUnit.Case, async: true
  alias SubCore.Host.NativeCommand
  @moduletag timeout: 20_000

  test "actual EOF and caller timeout retain the still-live original command root" do
    observer = self()
    task = Task.async(fn ->
      NativeCommand.run(Sub.TestFixture.path(), ["native-command-eof-held"],
        System.monotonic_time(:millisecond) + 1500, test_observer: observer)
    end)
    assert_receive {:sub_native_command, grant, :opened, %{worker: worker, os_pid: pid}}, 5000
    assert is_integer(pid) and pid > 0
    try do
      assert_receive {:sub_native_command, ^grant, :eof, %{eof: true, exit: nil}}, 5000
      assert {:error, %{reason: :probe_timeout}} = Task.await(task, 5000)
      assert %{worker: ^worker, eof: true, exit: nil, disposed: false} = NativeCommand.test_state(grant)
      assert Process.alive?(worker)
    after
      assert :ok = NativeCommand.test_release(grant)
      assert_receive {:sub_native_command, ^grant, :released, %{eof: true, exit: 0, port_down: true, disposed: true}}, 5000
    end
  end

  test "actual root exit and caller timeout retain the still-open inherited pipe" do
    observer = self()
    task = Task.async(fn ->
      NativeCommand.run_external(Sub.TestFixture.path(), ["native-command-root-exit"],
        System.monotonic_time(:millisecond) + 1500, test_observer: observer)
    end)
    assert_receive {:sub_native_command, grant, :opened, %{worker: worker, os_pid: pid}}, 5000
    try do
      # Pin the original OS process before allowing it to create the bounded
      # inherited-pipe child and exit. OTP need not deliver exit_status before
      # pipe EOF, so the independent native waiter is the causal root witness.
      assert {:ok, watch} = Sub.spawn(Sub.TestFixture.path(), ["watch", Integer.to_string(pid)],
        stdin: :pipe, stdout: :capture, stderr: :discard, deadline_ms: 15_000,
        output: %{bytes: 4096, overflow: :block, retention_ms: 1000})
      try do
        cursor = read_exact(watch, "ready\n", 0)
        assert :ok = NativeCommand.test_release(grant)
        _ = read_exact(watch, "exited\n", cursor)
        assert {:error, %{reason: :probe_timeout, effect: :possible}} = Task.await(task, 5000)
        assert %{worker: ^worker, eof: false, disposed: false} = NativeCommand.test_state(grant)
        assert Process.alive?(worker)
        operation = :crypto.strong_rand_bytes(16)
        assert {:ok, %{op_id: ^operation}} = Sub.write(watch, <<1>>, op_id: operation)
        assert {:ok, %{state: :written}} = Sub.await_write(watch, operation, 5000)
        assert {:ok, result} = Sub.wait(watch, timeout: 5000)
        assert {:confirmed, _} = result.cleanup
      after
        Sub.kill(watch)
        Sub.wait(watch, timeout: 5000)
        Sub.forget(watch)
      end
    after
      # At most two fixed releases are accepted: root gate, then pipe gate.
      NativeCommand.test_release(grant)
      NativeCommand.test_release(grant)
      assert_receive {:sub_native_command, ^grant, :released, %{eof: true, exit: 0, port_down: true, disposed: true}}, 5000
    end
  end

  test "caller death retains the original command worker until actual release" do
    observer = self()
    caller = spawn(fn -> NativeCommand.run(Sub.TestFixture.path(), ["native-command-eof-held"],
      System.monotonic_time(:millisecond) + 15_000, test_observer: observer) end)
    monitor = Process.monitor(caller)
    assert_receive {:sub_native_command, grant, :opened, %{worker: worker}}, 5000
    try do
      assert_receive {:sub_native_command, ^grant, :eof, %{exit: nil}}, 5000
      Process.exit(caller, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^caller, :killed}, 5000
      assert %{worker: ^worker, eof: true, exit: nil, disposed: false} = NativeCommand.test_state(grant)
      assert Process.alive?(worker)
    after
      assert :ok = NativeCommand.test_release(grant)
      assert_receive {:sub_native_command, ^grant, :released, %{eof: true, exit: 0, port_down: true, disposed: true}}, 5000
      Process.demonitor(monitor, [:flush])
    end
  end

  test "oversize remains the caller result while the original root is retired later" do
    observer = self()
    task = Task.async(fn ->
      NativeCommand.run(Sub.TestFixture.path(), ["native-command-eof-held"],
        System.monotonic_time(:millisecond) + 5000, max_bytes: 1, test_observer: observer)
    end)
    assert_receive {:sub_native_command, grant, :opened, %{worker: worker}}, 5000
    try do
      assert {:error, %{reason: :probe_oversize}} = Task.await(task, 5000)
      assert_receive {:sub_native_command, ^grant, :eof, %{exit: nil}}, 5000
      assert %{worker: ^worker, eof: true, exit: nil, disposed: false} = NativeCommand.test_state(grant)
      assert Process.alive?(worker)
    after
      assert :ok = NativeCommand.test_release(grant)
      assert_receive {:sub_native_command, ^grant, :released, %{eof: true, exit: 0, port_down: true, disposed: true}}, 5000
    end
  end

  defp read_exact(handle, bytes, cursor) do
    read_exact(handle, bytes, cursor, System.monotonic_time(:millisecond) + 5000)
  end
  defp read_exact(handle, bytes, cursor, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    assert remaining > 0
    assert {:ok, item} = Sub.read(handle, :stdout, cursor, timeout: remaining, max_bytes: byte_size(bytes))
    assert item.gap == nil and item.truncation == nil
    assert byte_size(item.data) > 0 and binary_part(bytes, 0, byte_size(item.data)) == item.data
    assert :ok = Sub.ack(handle, :stdout, item.next_cursor)
    if item.data == bytes do
      item.next_cursor
    else
      refute item.eof?
      read_exact(handle, binary_part(bytes, byte_size(item.data), byte_size(bytes) - byte_size(item.data)), item.next_cursor, deadline)
    end
  end
end
