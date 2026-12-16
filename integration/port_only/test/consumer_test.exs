defmodule SubPortConsumerTest do
  use ExUnit.Case, async: true
  test "base dependency installs a native port without a companion" do
    assert {:ok, %{transport: :port}} = Sub.capabilities()
    refute Code.ensure_loaded?(SubNif)
    {exe, args} = case :os.type() do
      {:win32, _} -> {Path.join(System.fetch_env!("SystemRoot"), "System32/cmd.exe"), ["/d", "/c", "echo consumer"]}
      _ -> {"/bin/echo", ["consumer"]}
    end
    assert {:ok, result, %{stdout: stdout}} = SubPortConsumer.run(exe, args)
    assert String.trim(stdout) == "consumer"
    assert result.output_complete?
  end
end
