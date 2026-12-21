defmodule SubInd.TestMarker do
  @moduledoc false

  # Avoid launching a waiter for an already published marker. The native
  # waiter arms the directory notification before its own second check.
  def wait!(fixture, path, size, timeout) when timeout > 0 do
    case File.stat(path) do
      {:ok, %{type: :regular, size: actual}} when actual >= size ->
        :ok

      _ ->
        port =
          Port.open({:spawn_executable, fixture}, [
            :exit_status,
            :hide,
            args: ["wait-marker", path, to_string(size), to_string(timeout)]
          ])

        try do
          receive do
            {^port, {:exit_status, 0}} -> :ok
            {^port, message} -> raise "marker witness failed for #{path}: #{inspect(message)}"
          after
            timeout -> raise "marker deadline elapsed for #{path}"
          end
        after
          if Port.info(port), do: Port.close(port)
        end
    end
  end

  def expect!(fixture, path, expected, timeout \\ 5000) do
    wait!(fixture, path, byte_size(expected), timeout)
    ^expected = File.read!(path)
    :ok
  end
end
