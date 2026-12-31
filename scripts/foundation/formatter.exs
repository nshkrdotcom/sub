defmodule Sub.Foundation.Formatter do
  @moduledoc false
  use GenServer
  def init(_), do: {:ok, %{tests: [], started: System.monotonic_time(:millisecond)}}
  def handle_cast({:test_finished, test}, state) do
    status = case test.state do
      nil -> "passed"
      {:skipped, _} -> "skipped"
      {:excluded, _} -> "excluded"
      _ -> "failed"
    end
    test = %{"module" => inspect(test.module), "name" => to_string(test.name),
      "file" => Path.expand(test.tags.file), "line" => test.tags.line, "status" => status,
      "async" => test.tags.async}
    {:noreply, %{state | tests: [test | state.tests]}}
  end
  def handle_cast({:suite_finished, _}, state) do
    record = %{"schema" => "sub.foundation.exunit/1", "seed" => ExUnit.configuration()[:seed],
      "tests" => Enum.reverse(state.tests), "started_monotonic_ms" => state.started,
      "finished_monotonic_ms" => System.monotonic_time(:millisecond)}
    File.open!(System.fetch_env!("SUB_FOUNDATION_ASSERTIONS"), [:write, :binary, :exclusive], fn io ->
      :ok = IO.binwrite(io, JSON.encode!(record)); :ok = :file.sync(io)
    end)
    {:noreply, state}
  end
  def handle_cast(_, state), do: {:noreply, state}
end
