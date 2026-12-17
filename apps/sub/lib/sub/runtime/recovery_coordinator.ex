defmodule Sub.Runtime.RecoveryCoordinator do
  @moduledoc false
  use GenServer
  alias Sub.Contract.Error
  alias Sub.Runtime

  def start_link(dir), do: GenServer.start_link(__MODULE__, dir)

  @impl true
  def init(dir) do
    state = %{dir: dir, task: nil, deadline: nil, delay: 100}
    if is_binary(dir), do: {:ok, state, {:continue, :scan}}, else: {:ok, state}
  end

  @impl true
  def handle_continue(:scan, s) do
    start_scan(%{s | deadline: System.monotonic_time(:millisecond) + 30_000})
  end

  @impl true
  def handle_info({ref, result}, %{task: %Task{ref: ref}} = s) do
    Process.demonitor(ref, [:flush])
    retry(%{s | task: nil}, retryable?(result))
  end

  def handle_info({:DOWN, ref, :process, _, _}, %{task: %Task{ref: ref}} = s),
    do: retry(%{s | task: nil}, true)

  def handle_info(:retry, %{task: nil} = s), do: start_scan(s)
  def handle_info(_, s), do: {:noreply, s}

  defp start_scan(s) do
    remaining = s.deadline - System.monotonic_time(:millisecond)

    if remaining > 0 do
      dir = s.dir

      task =
        Task.Supervisor.async_nolink(Sub.Runtime.TaskSupervisor, fn ->
          Runtime.recover(state_dir: dir, timeout: remaining, takeover: false)
        end)

      {:noreply, %{s | task: task}}
    else
      {:noreply, s}
    end
  end

  defp retry(s, true) do
    if System.monotonic_time(:millisecond) + s.delay < s.deadline do
      Process.send_after(self(), :retry, s.delay)
      {:noreply, %{s | delay: min(s.delay * 2, 5000)}}
    else
      {:noreply, s}
    end
  end

  defp retry(s, false), do: {:noreply, s}

  defp retryable?({:error, %Error{code: code}}),
    do: code in [:busy, :namespace_busy, :timeout, :unreachable]

  defp retryable?({:ok, report}) do
    Enum.any?(report.entries, fn entry ->
      # An external controller can still be visible while its VM is shutting
      # down. A bounded rescan observes its eventual detach without requesting
      # takeover. Successful local observations have no busy reason.
      entry.reason == :attachment_busy or
        (entry.attachment != :attached and
           entry.reason in [
             :busy,
             :namespace_busy,
             :timeout,
             :unreachable,
             "inspection_unavailable"
           ])
    end)
  end

  defp retryable?(_), do: false
end
