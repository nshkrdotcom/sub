defmodule Sub.VMLossTest do
  use ExUnit.Case, async: true
  alias Sub.Test.Fixture, as: F
  @moduletag :conformance
  @moduletag timeout: 90_000

  for mode <- [:halt, :kill] do
    @tag loss: mode
    test "#{mode} of a separate BEAM cleans direct workload without recovery storage", %{
      loss: loss
    } do
      dir = F.state_dir()
      on_exit(fn -> File.rm_rf!(dir) end)
      lock = Path.join(dir, "workload.lock")
      unused = Path.join(dir, "unused-state")
      {port, _id} = external_beam(lock, loss, state_dir: unused, cancel_plan: [kill: 0])
      assert lock_status(lock) == "held"
      lose_vm(port, loss)
      await_lock(lock, "free", System.monotonic_time(:millisecond) + 20_000)
      refute File.exists?(unused)
    end

    @tag loss: mode
    test "#{mode} of a separate BEAM preserves opted-in guardian and replays bytes", %{loss: loss} do
      dir = F.state_dir()
      on_exit(fn -> File.rm_rf!(dir) end)
      lock = Path.join(dir, "workload.lock")
      state = Path.join(dir, "state")

      {port, h} =
        external_beam(lock, loss, lifetime: :recover, state_dir: state, owner_death: :detach)

      on_exit(fn -> F.cleanup(h, state_dir: state) end)
      assert lock_status(lock) == "held"

      # This controller belongs to a different BEAM. Listing must authenticate
      # to the guardian without claiming an attachment or fencing that client.
      assert {:ok, entries} = Sub.list(state_dir: state)

      assert %{
               outcome: :running,
               attachment: :attached,
               freshness: :authoritative,
               snapshot: %{"attachment_epoch" => epoch}
             } = Enum.find(entries, &(&1.id == h.id))

      assert {:error, %Sub.Contract.Error{code: :attachment_busy}} =
               Sub.attach(h, state_dir: state, owner: nil)

      assert {:ok, entries} = Sub.list(state_dir: state)

      assert %{outcome: :running, snapshot: %{"attachment_epoch" => ^epoch}} =
               Enum.find(entries, &(&1.id == h.id))

      assert lock_status(lock) == "held"

      lose_vm(port, loss)
      assert lock_status(lock) == "held"
      assert {:ok, _} = Sub.attach(h, state_dir: state, takeover: true, owner: nil)
      assert {_, _} = F.read_until(h, :stdout, "READY")
      assert {:ok, _} = Sub.close_stdin(h)
      assert {:ok, %{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 20_000)
      assert lock_status(lock) == "free"
    end
  end

  test "startup recovery observes a departing external controller without takeover" do
    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    lock = Path.join(dir, "workload.lock")
    state = Path.join(dir, "state")

    {port, h} =
      external_beam(lock, :halt, lifetime: :recover, state_dir: state, owner_death: :detach)

    on_exit(fn -> F.cleanup(h, state_dir: state) end)

    assert {:ok, [%{id: id, attachment: :attached, snapshot: snapshot}]} =
             Sub.list(state_dir: state, read_only: true)

    assert id == h.id
    epoch = Sub.Contract.Cursor.parse(snapshot["attachment_epoch"])
    pid = snapshot["pid"]
    assert lock_status(lock) == "held"

    coordinator = start_supervised!({Sub.Runtime.RecoveryCoordinator, state})
    deadline = System.monotonic_time(:millisecond) + 10_000

    # Wait for the actual completed busy scan, not a fixed delay or a
    # speculative assertion that the external VM has disconnected.
    await_observation(deadline, fn ->
      if :sys.get_state(coordinator).delay > 100, do: {:ok, :busy}, else: :pending
    end)

    current =
      await_observation(deadline, fn ->
        case Sub.list(state_dir: state, read_only: true) do
          {:ok, [%{attachment: :attached, snapshot: current}]} -> {:ok, current}
          _ -> :pending
        end
      end)

    assert current["attachment_epoch"] == snapshot["attachment_epoch"]
    assert current["pid"] == pid
    lose_vm(port, :halt)

    recovered =
      await_observation(System.monotonic_time(:millisecond) + 15_000, fn ->
        # This internal observation cannot create an attachment itself.
        Sub.Runtime.call(h, :recovery_observation, 1000)
      end)

    assert recovered.pid == pid
    assert recovered.incarnation == h.incarnation
    assert recovered.attachment_epoch == epoch + 1
    assert lock_status(lock) == "held"
    assert {_, _} = F.read_until(h, :stdout, "READY")
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, %{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 20_000)
    assert lock_status(lock) == "free"
  end

  defp await_observation(deadline, fun) do
    case fun.() do
      {:ok, observation} ->
        observation

      _ ->
        assert System.monotonic_time(:millisecond) < deadline, "recovery observation deadline"

        receive do
        after
          10 -> :ok
        end

        await_observation(deadline, fun)
    end
  end

  defp external_beam(lock, mode, opts) do
    payload = inspect({F.path(), lock, opts}, limit: :infinity, printable_limit: :infinity)

    stop =
      if mode == :halt do
        "IO.gets(\"\")\nSystem.halt(99)"
      else
        "receive do after 60_000 -> System.halt(98) end"
      end

    script = """
    {:ok, _} = Application.ensure_all_started(:sub)
    {exe, lock, opts} = #{payload}
    {:ok, h} = Sub.spawn(exe, ["lock-hold", lock], opts)
    read = fn read, cursor, acc ->
      {:ok, r} = Sub.read(h, :stdout, cursor, timeout: 15000)
      data = acc <> r.data
      if String.contains?(data, "READY"), do: :ok, else: read.(read, r.next_cursor, data)
    end
    read.(read, 0, "")
    IO.puts("SUB_READY " <> System.pid() <> " " <> Base.encode64(:erlang.term_to_binary(Map.from_struct(h))))
    #{stop}
    """

    erl = System.find_executable("erl") || raise "erl not found"
    paths = Enum.flat_map(:code.get_path(), fn p -> ["-pa", List.to_string(p)] end)

    args = ["-noshell"] ++ paths ++ ["-s", "elixir", "start_cli", "-extra", "-e", script]

    {exe, args} =
      if mode == :kill, do: {F.path(), ["kill-child", erl | args]}, else: {erl, args}

    port =
      Port.open({:spawn_executable, String.to_charlist(exe)}, [
        :binary,
        :use_stdio,
        :exit_status,
        :stderr_to_stdout,
        :hide,
        args: args
      ])

    on_exit(fn -> if Port.info(port), do: Port.close(port) end)
    await_ready(port, "", System.monotonic_time(:millisecond) + 30_000, mode)
  end

  defp await_ready(port, buffer, deadline, mode) do
    ready = Regex.run(~r/SUB_READY ([0-9]+) ([A-Za-z0-9+\/=]+)\r?\n/, buffer)
    child = Regex.run(~r/SUB_CHILD ([0-9]+)\r?\n/, buffer)

    case {ready, child, mode} do
      {[_, pid, data], [_, child_pid], :kill} ->
        assert pid == child_pid, "crash fixture must own the BEAM process itself"
        {port, decode_handle(data)}

      {[_, _, data], _, :halt} ->
        {port, decode_handle(data)}

      _ ->
        receive do
          {^port, {:data, data}} when byte_size(buffer) + byte_size(data) < 65536 ->
            await_ready(port, buffer <> data, deadline, mode)

          {^port, {:exit_status, code}} ->
            flunk("external BEAM exited before readiness: #{code}\n#{buffer}")
        after
          max(deadline - System.monotonic_time(:millisecond), 0) ->
            flunk("external BEAM readiness deadline")
        end
    end
  end

  defp decode_handle(data) do
    struct!(Sub.Contract.Handle, :erlang.binary_to_term(Base.decode64!(data), [:safe]))
  end

  defp lose_vm(port, :halt) do
    assert Port.command(port, "halt\n")
    assert_receive {^port, {:exit_status, 99}}, 15_000
  end

  defp lose_vm(port, :kill) do
    assert Port.command(port, "K")
    assert_receive {^port, {:exit_status, 0}}, 15_000
  end

  defp lock_status(path) do
    assert {text, 0} = System.cmd(F.path(), ["lock-status", path])
    String.trim(text)
  end

  defp await_lock(path, expected, deadline) do
    observed = lock_status(path)

    cond do
      observed == expected ->
        :ok

      System.monotonic_time(:millisecond) >= deadline ->
        flunk("workload lock remains #{observed}")

      true ->
        receive do
        after
          20 -> :ok
        end

        await_lock(path, expected, deadline)
    end
  end
end
