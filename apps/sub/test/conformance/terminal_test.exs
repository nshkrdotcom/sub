defmodule Sub.TerminalTest do
  use ExUnit.Case, async: true
  alias Sub.Test.Fixture, as: F
  alias Sub.Contract.Error
  @moduletag :conformance

  test "native terminal is a single resized channel with no pipe half-close" do
    h = F.session(["terminal"], io: {:terminal, %{rows: 24, columns: 80, echo: true}})
    {_, cursor} = F.read_until(h, :terminal, "READY")
    assert :ok = Sub.resize(h, 40, 100)
    assert {:error, %Error{code: :unsupported_capability}} = Sub.close_stdin(h)
    assert {:error, %Error{code: :unsupported_capability}} = Sub.read(h, :stdout, 0)
    F.send_bytes(h, "hello\r")
    {_, cursor} = F.read_until(h, :terminal, "INPUT:hello", cursor)
    F.send_bytes(h, "exit\r")
    assert {:ok, result} = Sub.wait(h, timeout: 15_000)
    assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
    assert cursor > 0
  end

  test "Windows preserves unsigned process exit codes; Linux returns native POSIX code" do
    code = if match?({:win32, _}, :os.type()), do: 4_294_967_294, else: 254
    assert {:ok, result, _} = Sub.run(F.path(), ["exit", Integer.to_string(code)])

    assert result.root_exit ==
             if(match?({:win32, _}, :os.type()), do: {:windows_code, code}, else: {:code, code})
  end
end
