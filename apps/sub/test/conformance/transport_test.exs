defmodule Sub.TransportTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  alias SubCore.NativeCommand
  alias Sub.Transport

  defp peer(fault, fun) do
    Process.flag(:trap_exit, true)
    {:ok, conn} = NativeCommand.open_port(Sub.TestFixture.path(), ["transport", fault], self())
    # The peer is test-only; the actual port owner, framing and request
    # receive loop are production code. Exercise the attached epoch.
    conn = %{conn | epoch: 1, request: 1}

    try do
      fun.(conn)
    after
      Transport.close(conn)
    end
  end

  test "a stop reaches a blocked peer before the first reply, then receipts arrive in order" do
    peer("pending", fn conn ->
      at = System.monotonic_time(:millisecond) + 5000
      send(self(), {:run, 9, {:request, 1, :cancel, %{scope: :containment}}, at})

      assert {:ok, %{}, [%{kind: :pong, request: 2}], first} =
               Transport.request(conn, :ping, String.duplicate("p", 245_758), 5000, {self(), 1})

      {{9, :cancel, :ok, deadline}, next} = Map.pop(first, :stop)

      assert {:ok, %{"control_request" => "cancel"}, [%{request: 3}], _} =
               Transport.stop_response(next, :cancel, :ok, deadline, {self(), 1})
    end)
  end

  test "one exact correlated response" do
    peer("valid", fn conn ->
      assert {:ok, %{}, [%{kind: :pong, request: 2}], _} =
               Transport.request(conn, :ping, %{}, 3000, {self(), 1})
    end)
  end

  for fault <- ~w(wrong_kind wrong_epoch stale malformed bad_error double_event) do
    test "rejects #{fault}" do
      peer(unquote(fault), fn conn ->
        assert {:error, %Error{code: :protocol_mismatch, retry: :reconcile}, _} =
                 Transport.request(conn, :ping, %{}, 3000, {self(), 1})
      end)
    end
  end

  test "silent and truncated response obey absolute deadline" do
    for fault <- ["silent", "partial"] do
      peer(fault, fn conn ->
        started = System.monotonic_time(:millisecond)

        assert {:error, %Error{code: :timeout, stage: :transport}, _} =
                 Transport.request(conn, :ping, %{}, 300, {self(), 1})

        elapsed = System.monotonic_time(:millisecond) - started
        assert elapsed >= 250 and elapsed < 2000
      end)
    end
  end

  test "EOF or port death settles a pending request" do
    peer("exit", fn conn ->
      assert {:error, %Error{code: :guardian_lost}, _} =
               Transport.request(conn, :ping, %{}, 3000, {self(), 1})
    end)
  end

  test "hard-killed port owner cannot leave its port connected" do
    test = self()
    path = Sub.TestFixture.path()

    {owner, owner_ref} =
      spawn_monitor(fn ->
        Process.flag(:trap_exit, true)
        {:ok, conn} = NativeCommand.open_port(path, ["transport", "silent"], test)
        send(test, {:opened, self(), conn.port})

        receive do
          :stop -> Transport.close(conn)
        end
      end)

    try do
      assert_receive {:opened, ^owner, port}, 5000
      port_ref = :erlang.monitor(:port, port)

      try do
        assert {:links, links} = Port.info(port, :links)
        assert owner in links
        Process.exit(owner, :kill)
        assert_receive {:DOWN, ^owner_ref, :process, ^owner, :killed}, 2000
        assert_receive {:DOWN, ^port_ref, :port, ^port, _}, 2000
      after
        :erlang.demonitor(port_ref, [:flush])
      end
    after
      # Only the linked owner controls the port. Port.info followed by a
      # cross-owner Port.close can race asynchronous Windows port teardown.
      Process.exit(owner, :kill)
      Process.demonitor(owner_ref, [:flush])
    end
  end

  test "controller death aborts a stalled request and closes its port" do
    test = self()
    path = Sub.TestFixture.path()

    {controller, controller_ref} =
      spawn_monitor(fn ->
        controller = self()

        spawn_link(fn ->
          Process.flag(:trap_exit, true)
          {:ok, conn} = NativeCommand.open_port(path, ["transport", "silent"], controller)
          send(test, {:opened, self(), conn.port})

          receive do
            :request ->
              send(test, {:request_started, self()})
              result = Transport.request(%{conn | epoch: 1}, :ping, %{}, 5000)
              send(test, {:unexpected_reply, result})

            {:EXIT, ^controller, _} ->
              exit(:shutdown)
          end
        end)

        receive do
          :stop -> :ok
        end
      end)

    try do
      assert_receive {:opened, worker, port}, 5000
      worker_ref = Process.monitor(worker)
      port_ref = :erlang.monitor(:port, port)

      try do
        send(worker, :request)
        assert_receive {:request_started, ^worker}, 1000
        Process.exit(controller, :kill)
        assert_receive {:DOWN, ^controller_ref, :process, ^controller, :killed}, 2000
        assert_receive {:DOWN, ^worker_ref, :process, ^worker, :shutdown}, 2000
        assert_receive {:DOWN, ^port_ref, :port, ^port, _}, 2000
        refute_received {:unexpected_reply, _}
      after
        Process.exit(worker, :kill)
        Process.demonitor(worker_ref, [:flush])
        :erlang.demonitor(port_ref, [:flush])
      end
    after
      Process.exit(controller, :kill)
      Process.demonitor(controller_ref, [:flush])
    end
  end
end
