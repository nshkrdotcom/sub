defmodule SubPortConsumer do
  @moduledoc "Independent port-only consumer and release entrypoint."
  def run(executable, args), do: Sub.run(executable, args)

  def smoke! do
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    {:ok, %{transport: :port}} = Sub.capabilities()
    false = Code.ensure_loaded?(SubNif)

    {executable, args} =
      case :os.type() do
        {:win32, _} ->
          {Path.join(System.fetch_env!("SystemRoot"), "System32/cmd.exe"), ["/d", "/c", "echo consumer"]}

        _ ->
          {"/bin/echo", ["consumer"]}
      end

    {:ok, %{output_complete?: true}, %{stdout: stdout}} = run(executable, args)
    "consumer" = String.trim(stdout)
    :ok
  end
end
