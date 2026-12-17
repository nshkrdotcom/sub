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

  test "terminal echo and initial dimensions are applied before the program runs" do
    for echo <- [true, false] do
      opts = [io: {:terminal, %{rows: 25, columns: 90, echo: echo}}]
      opts = if match?({:win32, _}, :os.type()), do: [limits: %{pids: 1}] ++ opts, else: opts
      h = F.session(["terminal-mode"], opts)
      flag = if echo, do: "1", else: "0"
      {mode, cursor} = F.read_until(h, :terminal, " END")
      assert [_, ^flag, "25", "90"] = terminal_mode(mode)
      assert :ok = Sub.resize(h, 30, 100)
      F.send_bytes(h, "report\r")
      {mode, cursor} = F.read_until(h, :terminal, " END", cursor)
      assert [_, ^flag, "30", "100"] = terminal_mode(mode)
      assert cursor > 0
      F.send_bytes(h, "exit\r")
      assert {:ok, result} = Sub.wait(h, timeout: 15_000)
      assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
    end
  end

  test "terminal interruption is delivered without counting control bytes as user input" do
    h = F.session(["terminal"], io: {:terminal, %{rows: 24, columns: 80, echo: true}})
    F.read_until(h, :terminal, "READY")
    assert {:ok, %{accepted_input: 0}} = Sub.status(h)
    assert {:ok, _} = Sub.interrupt(h)
    assert {:ok, result} = Sub.wait(h, timeout: 15_000)
    refute result.root_exit in [{:code, 0}, {:windows_code, 0}]
    assert {:ok, %{accepted_input: 0}} = Sub.status(h)
  end

  defp terminal_mode(data) do
    # Parse what the native program actually observed. Waiting for the expected
    # value would turn a wrong echo flag or size into an opaque read timeout.
    Regex.run(~r/MODE echo=([01]) rows=(\d+) columns=(\d+) END/, data)
  end

  test "Windows preserves unsigned process exit codes; Linux returns native POSIX code" do
    code = if match?({:win32, _}, :os.type()), do: 4_294_967_294, else: 254
    assert {:ok, result, _} = Sub.run(F.path(), ["exit", Integer.to_string(code)])

    assert result.root_exit ==
             if(match?({:win32, _}, :os.type()), do: {:windows_code, code}, else: {:code, code})
  end
end
