defmodule SubTest.Signals do
  @moduledoc false
  import ExUnit.Assertions

  # Deliver the session's own expiry event only after the target call is
  # admitted and its real native response is held by the caller of this helper.
  def expire_call!(actor, caller) do
    %{client: client} = :sys.get_state(actor)
    call = Enum.find([client.active | client.queue], &match?(%{caller: ^caller}, &1))
    assert %{id: id, abandoned?: false} = call
    send(actor, {:call_expired, id})
    :ok
  end

  # Arm before checking. Trace delivery is just a wakeup, never the assertion.
  # Ignore the :sys.get_state requests made by the check itself.
  def await(pid, check, deadline) do
    trace = :trace.session_create(:observation, self(), [])

    try do
      1 = :trace.process(trace, pid, true, [:receive])
      observe(pid, check, deadline)
    after
      :trace.session_destroy(trace)
    end
  end

  defp observe(pid, check, deadline) do
    case check.() do
      {:ok, value} ->
        value

      false ->
        left = deadline - System.monotonic_time(:millisecond)
        assert left > 0, "observation timed out"

        receive do
          {:trace, ^pid, :receive, message}
          when not (is_tuple(message) and tuple_size(message) == 3 and elem(message, 0) == :system) ->
            observe(pid, check, deadline)
        after
          left -> flunk("no state change before deadline")
        end
    end
  end

  def await_snapshot!(ack, ref, id, check) do
    snapshot(ack, ref, id, check, System.monotonic_time(:millisecond) + 5000)
  end

  defp snapshot(ack, ref, id, check, deadline) do
    receive do
      {:sub, ^ref, ^id, seq, %{snapshot: status}} ->
        :ok = ack.(ref, seq)
        if check.(status), do: status, else: snapshot(ack, ref, id, check, deadline)
    after
      max(0, deadline - System.monotonic_time(:millisecond)) ->
        flunk("missing lifecycle snapshot")
    end
  end

  def restart_child!(runtime, old) do
    ledger = Module.concat(runtime, Ledger)
    namespace = Module.concat(runtime, Namespace)
    sessions = Module.concat(runtime, SessionSupervisor)
    supervisor_name = Module.concat(runtime, Supervisor)
    ledger? = old == Process.whereis(ledger)

    supervisor =
      Process.whereis(if ledger?, do: Module.concat(runtime, Root), else: supervisor_name)

    trace = :trace.session_create(:restart, self(), [])

    try do
      1 = :trace.process(trace, supervisor, true, [:receive])
      monitor = Process.monitor(old)
      Process.exit(old, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^old, :killed}, 5000
      assert_receive {:trace, ^supervisor, :receive, {:EXIT, ^old, :killed}}, 5000
      # This call queues behind the exit that starts the one-for-all restart.
      if ledger? do
        Supervisor.which_children(supervisor)
        assert is_pid(Process.whereis(ledger))
        assert Process.whereis(ledger) != old
      end

      children = Supervisor.which_children(supervisor_name)
      assert {^namespace, pid, _, _} = List.keyfind(children, namespace, 0)
      assert is_pid(pid) and pid != old
      assert is_pid(Process.whereis(sessions))
    after
      :trace.session_destroy(trace)
    end
  end
end
