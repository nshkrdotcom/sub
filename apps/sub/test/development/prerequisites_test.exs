defmodule Sub.PrerequisitesTest do
  use ExUnit.Case, async: true
  @checker Path.expand("../../scripts/prerequisites.exs", __DIR__)
  Code.require_file(@checker)
  alias Sub.Dev.Prerequisites, as: P
  @base %{os: {:unix, :linux}, arch: "x86_64-unknown-linux-gnu", wordsize: 8, elixir: "1.20.5", otp: "29", compiled_otp: "29"}

  test "old Elixir fails before command execution" do
    assert {:error, message} = P.check(:developer, Map.merge(@base, %{elixir: "1.19.0", run: fn _, _, _ -> flunk("executed an external command") end}))
    assert message =~ "Elixir"
  end
  test "missing Rustup fails closed" do
    assert {:error, message} = P.check(:developer, Map.merge(@base, %{find: fn _ -> nil end, run: fn _, _, _ -> flunk("executed an external command") end}))
    assert message =~ "rustup"
  end
  test "wrong host toolchain never runs a compiler or attempts installation" do
    runner = fn _, args, _ ->
      assert args == ["toolchain", "list"]
      {:ok, "1.98.0-x86_64-pc-windows-msvc\n"}
    end
    assert {:error, message} = P.check(:developer, Map.merge(@base, %{find: fn _ -> "/unused/rustup" end, run: runner}))
    assert message =~ "pinned native toolchain"
  end
  test "linker failure prevents a successful source build check" do
    run = fn _, args, _ ->
      case args do
        ["toolchain", "list"] -> {:ok, "1.98.0-x86_64-unknown-linux-gnu\n"}
        ["run", _, "rustc", "-vV"] -> {:ok, "host: x86_64-unknown-linux-gnu\nrelease: 1.98.0\n"}
        ["run", _, "cargo", "--version"] -> {:ok, "cargo 1.98.0 (test)"}
        ["run", _, "rustc", "--edition=2024" | _] -> {:error, "linker failed"}
        _ -> flunk("unexpected command")
      end
    end
    assert {:error, "linker failed"} = P.check(:source_build, Map.merge(@base, %{find: fn _ -> "/unused/rustup" end, run: run}))
  end
end
