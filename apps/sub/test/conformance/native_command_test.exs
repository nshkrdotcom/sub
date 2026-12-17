defmodule Sub.NativeCommandTest do
  use ExUnit.Case, async: true
  alias Sub.NativeCommand
  alias Sub.Test.Fixture, as: F

  @moduletag :conformance

  test "receipt collection preserves exact arguments and a bounded full line" do
    payload = String.duplicate("a", 8192)
    assert {:ok, raw} = NativeCommand.run(F.path(), ["probe-args", payload], 5000)
    encoded = JSON.encode!([payload])
    assert raw in [encoded <> "\n", encoded <> "\r\n"]
  end

  test "receipt version uses the actual successful exit status" do
    assert {:ok, path} = Sub.Transport.artifact()
    assert {:ok, raw} = NativeCommand.run(path, ["version"], 5000)
    assert String.trim(raw) == "subd 0.1.0 protocol 1.0"

    assert {:error, %{reason: :probe_exit, exit_status: 1}} =
             NativeCommand.run(path, ["vm-identity", "not-a-pid"], 5000)

    assert {:error, %{reason: :probe_exit, exit_status: 23}} =
             NativeCommand.run(F.path(), ["exit", "23"], 5000)
  end

  test "receipt collection rejects missing newline and oversized output" do
    assert {:error, %{reason: :probe_incomplete_response, received_bytes: 0}} =
             NativeCommand.run(F.path(), ["exit", "0"], 5000)

    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    lock = Path.join(dir, "partial.lock")
    holder = F.session(["lock-hold", lock])

    try do
      F.read_until(holder, :stdout, "READY")

      # Observe the actual port data before allowing the receipt fixture
      # to exit. A fast exit alone cannot guarantee delivery of a pending byte.
      task =
        Task.async(fn ->
          receive do
            :probe -> NativeCommand.run(F.path(), ["partial-line", lock], 20_000)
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
             NativeCommand.run(F.path(), ["blocked-output"], 5000, max_bytes: 1)
  end

  test "receipt collection times out instead of accepting an unterminated response" do
    # The fixture blocks on stdin and terminates on EOF when the port closes.
    assert {:error, %{reason: :probe_timeout}} =
             NativeCommand.run(F.path(), ["blocked-output"], 1000)
  end
end
