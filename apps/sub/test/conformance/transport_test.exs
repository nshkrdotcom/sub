defmodule Sub.TransportTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  alias SubCore.NativeCommand
  alias Sub.Transport

  defp peer(fault, fun) do
    Process.flag(:trap_exit, true)
    {:ok, conn} = NativeCommand.open_port(Sub.TestFixture.path(), ["transport", fault], self())
    # The peer is test-only; the actual port owner, framing and request
    # enqueue and correlation code are shared with Session.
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

      assert {:ok, first} =
               Transport.enqueue(conn, :ping, String.duplicate("p", 245_758), at, nil)

      assert {:ok, next} = Transport.enqueue(first, :cancel, %{scope: :containment}, at, nil)
      assert {:ok, %{}, [%{kind: :pong, request: 2}], _} = response(first, :ping, at)

      assert {:ok, %{"control_request" => "cancel"}, [%{request: 3}], _} =
               response(next, :cancel, at)
    end)
  end

  test "expired and invalid proposals leave the next actual request at the original sequence" do
    peer("valid", fn conn ->
      for {kind, at, code} <- [
            {:removed, System.monotonic_time(:millisecond) + 5000, :invalid_spec},
            {:ping, System.monotonic_time(:millisecond) - 1, :timeout}
          ] do
        assert {:error, %Error{code: ^code, retry: :safe, detail: %{effect: :not_applied}}} =
                 Transport.enqueue(conn, kind, %{}, at, nil)
      end

      assert {:ok, %{}, [%{request: 2}], _} = ping(conn, 3000)
    end)
  end

  @tag :tmp_dir
  test "busy port rejects without a skipped ID and later sends exactly once", %{tmp_dir: dir} do
    gate = Path.join(dir, "read")

    peer("busy:" <> gate, fn original ->
      at = System.monotonic_time(:millisecond) + 10_000

      {conn, accepted} =
        Enum.reduce_while(1..16, {original, []}, fn _, {conn, accepted} ->
          case Transport.enqueue(conn, :ping, String.duplicate("p", 245_758), at, nil) do
            {:ok, next} ->
              {:cont, {next, accepted ++ [next]}}

            {:error, %Error{code: :busy, retry: :safe, detail: %{effect: :not_applied}}} ->
              {:halt, {conn, accepted}}
          end
        end)

      assert length(accepted) in 1..15
      File.write!(gate, "1")

      for sent <- accepted do
        assert {:ok, %{}, [%{request: request}], _} = response(sent, :ping, at)
        assert request == sent.request
      end

      assert {:ok, next} = Transport.enqueue(conn, :ping, %{}, at, nil)
      assert next.request == conn.request + 1
      assert {:ok, %{}, [%{request: request}], _} = response(next, :ping, at)
      assert request == next.request
    end)
  end

  test "one exact correlated response" do
    peer("valid", fn conn ->
      assert {:ok, %{}, [%{kind: :pong, request: 2}], _} =
               ping(conn, 3000)
    end)
  end

  for fault <- ~w(wrong_kind wrong_epoch stale malformed bad_error double_event) do
    test "rejects #{fault}" do
      peer(unquote(fault), fn conn ->
        assert {:error, %Error{code: :protocol_mismatch, retry: :reconcile}, _} =
                 ping(conn, 3000)
      end)
    end
  end

  test "silent and truncated response obey absolute deadline" do
    for fault <- ["silent", "partial"] do
      peer(fault, fn conn ->
        started = System.monotonic_time(:millisecond)

        assert {:error, %Error{code: :timeout, stage: :transport}, _} =
                 ping(conn, 300)

        elapsed = System.monotonic_time(:millisecond) - started
        assert elapsed >= 250 and elapsed < 2000
      end)
    end
  end

  test "EOF or port death settles a pending request" do
    peer("exit", fn conn ->
      assert {:error, %Error{code: :guardian_lost}, _} =
               ping(conn, 3000)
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

  defp ping(conn, ms) do
    at = System.monotonic_time(:millisecond) + ms
    {:ok, sent} = Transport.enqueue(conn, :ping, %{}, at, nil)
    response(sent, :ping, at)
  end

  defp response(%{port: port} = conn, kind, at) do
    receive do
      {^port, {:data, bytes}} ->
        case SubCore.Wire.decode(bytes) do
          {:ok, %{kind: :event} = f} ->
            case Transport.event(conn, f) do
              {:ok, _, next} -> response(next, kind, at)
              _ -> SubCore.Wire.response(conn, kind, nil)
            end

          {:ok, f} ->
            SubCore.Wire.response(conn, kind, f)

          _ ->
            SubCore.Wire.response(conn, kind, nil)
        end

      {^port, _} ->
        {:error, Error.new(:guardian_lost, :transport), conn}

      {:EXIT, ^port, _} ->
        {:error, Error.new(:guardian_lost, :transport), conn}
    after
      max(0, at - System.monotonic_time(:millisecond)) ->
        {:error, Error.new(:timeout, :transport, :reconcile), conn}
    end
  end
end
