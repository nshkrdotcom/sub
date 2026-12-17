defmodule Sub.NativeCommandRetainedTest do
  use ExUnit.Case, async: true
  alias Sub.NativeCommand
  alias Sub.Test.Fixture, as: F

  @moduletag :conformance

  test "receipt-free collection preserves exact arguments and a bounded full line" do
    payload = String.duplicate("a", 8192)
    assert {:ok, raw} = NativeCommand.run_without_receipt(F.path(), ["args", payload], 5000)
    encoded = JSON.encode!([payload])
    assert raw in [encoded <> "\n", encoded <> "\r\n"]
  end

  test "receipt-free version uses the actual successful exit status" do
    assert {:ok, path} = Sub.Transport.artifact()
    assert {:ok, raw} = NativeCommand.run_without_receipt(path, ["version"], 5000)
    assert String.trim(raw) == "subd 0.1.0 protocol 1.0"

    assert {:error, %{reason: :probe_exit, exit_status: 1}} =
             NativeCommand.run_without_receipt(path, ["vm-identity", "not-a-pid"], 5000)

    assert {:error, %{reason: :probe_exit, exit_status: 23}} =
             NativeCommand.run_without_receipt(F.path(), ["exit", "23"], 5000)
  end

  test "receipt-free collection rejects missing newline and oversized output" do
    assert {:error, %{reason: :probe_incomplete_response, received_bytes: 0}} =
             NativeCommand.run_without_receipt(F.path(), ["exit", "0"], 5000)

    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    lock = Path.join(dir, "partial.lock")
    holder = F.session(["lock-hold", lock])

    try do
      F.read_until(holder, :stdout, "READY")

      # Observe the actual port data before allowing the receipt-free fixture
      # to exit. A fast exit alone cannot guarantee delivery of a pending byte.
      task =
        Task.async(fn ->
          receive do
            :probe -> NativeCommand.run_without_receipt(F.path(), ["partial-line", lock], 20_000)
          end
        end)

      pid = task.pid
      assert 1 == :erlang.trace(pid, true, [:receive, {:tracer, self()}])
      send(pid, :probe)
      assert_receive {:trace, ^pid, :receive, {port, {:data, "o"}}}, 10_000
      assert is_port(port)
      assert 1 == :erlang.trace(pid, false, [:receive])
      assert {:ok, _} = Sub.close_stdin(holder)

      assert {:error, %{reason: :probe_incomplete_response, received_bytes: 1}} =
               Task.await(task, 20_000)
    after
      Sub.close_stdin(holder)
      Sub.wait(holder, timeout: 10_000)
    end

    # This fixture emits two bytes and waits for stdin EOF, so the collector
    # must reject the size limit before any process-exit notification.
    assert {:error, %{reason: :probe_oversize}} =
             NativeCommand.run_without_receipt(F.path(), ["blocked-output"], 5000, max_bytes: 1)
  end

  test "receipt-free collection times out instead of accepting an unterminated response" do
    # The fixture blocks on stdin and terminates on EOF when the port closes.
    assert {:error, %{reason: :probe_timeout}} =
             NativeCommand.run_without_receipt(F.path(), ["blocked-output"], 1000)
  end
end
