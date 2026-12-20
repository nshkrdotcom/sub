defmodule Sub.TestSignals do
  @moduledoc false
  import ExUnit.Assertions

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

  def restart_namespace!(old) do
    supervisor = Process.whereis(Sub.Runtime.Supervisor)
    trace = :trace.session_create(:restart, self(), [])

    try do
      1 = :trace.process(trace, supervisor, true, [:receive])
      monitor = Process.monitor(old)
      Process.exit(old, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^old, :killed}, 5000
      assert_receive {:trace, ^supervisor, :receive, {:EXIT, ^old, :killed}}, 5000
      # This call queues behind the exit that starts the one-for-all restart.
      children = Supervisor.which_children(supervisor)
      assert {Sub.Runtime.Namespace, pid, _, _} = List.keyfind(children, Sub.Runtime.Namespace, 0)
      assert is_pid(pid) and pid != old
      assert is_pid(Process.whereis(Sub.Runtime.SessionSupervisor))
    after
      :trace.session_destroy(trace)
    end
  end
end
