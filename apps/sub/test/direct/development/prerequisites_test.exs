defmodule Sub.PrerequisitesTest do
  use ExUnit.Case, async: true
  alias Mix.Tasks.Compile.SubNative.Prerequisites, as: P

  @base %{
    os: {:unix, :linux},
    arch: "x86_64-unknown-linux-gnu",
    wordsize: 8,
    elixir: "1.18.0",
    otp: "29",
    otp_version: "29.0",
    compiled_otp: "29"
  }

  test "unsupported runtimes fail before executing a tool and report the observed versions" do
    for {overrides, messages} <- [
          {%{elixir: "1.17.9"}, ["Elixir >= 1.18.0", "1.17.9"]},
          {%{otp: "27", otp_version: "27.5.1"},
           ["OTP runtime >= 28", ~s(OTP runtime "27"), "27.5.1", ~s(compiled with OTP "29")]},
          {%{compiled_otp: "27"},
           [~s(OTP runtime "29"), @base.otp_version, ~s(compiled with OTP "27")]},
          {%{compiled_otp: "30"}, ["newer OTP major"]}
        ] do
      context =
        @base
        |> Map.merge(overrides)
        |> Map.put(:run, fn _, _, _ -> flunk("executed an external command") end)

      assert {:error, message} = P.check(context)
      assert Enum.all?(messages, &String.contains?(message, &1))
    end
  end

  test "missing Rustup and a wrong-host toolchain fail without installing anything" do
    assert {:error, message} =
             P.check(
               Map.merge(@base, %{
                 find: fn _ -> nil end,
                 run: fn _, _, _ -> flunk("executed an external command") end
               })
             )

    assert message =~ "rustup"

    runner = fn _, args, _ ->
      assert ["run", _, "rustc", "--print", "host-tuple"] = args
      {:ok, "x86_64-pc-windows-msvc\n"}
    end

    assert {:error, message} =
             P.check(Map.merge(@base, %{find: fn _ -> "/unused/rustup" end, run: runner}))

    assert message =~ "pinned native toolchain"
  end

  defp windows_context do
    run = fn _, args, _ ->
      case args do
        ["run", _, "rustc", "--print", "host-tuple"] ->
          {:ok, "x86_64-pc-windows-msvc\r\n"}

        ["run", _, "cargo", "--version"] ->
          {:ok, ""}

        _ ->
          flunk("unexpected prerequisite command: #{inspect(args)}")
      end
    end

    Map.merge(@base, %{
      os: {:win32, :nt},
      arch: "x86_64-pc-windows-msvc",
      find: fn _ -> "rustup.exe" end,
      run: run
    })
  end

  test "source builds admit Elixir 1.18 on OTP 28" do
    context = windows_context()
    minimum = %{context | elixir: "1.18.0", otp: "28", otp_version: "28.0", compiled_otp: "28"}
    assert {:ok, _} = P.check(minimum)
  end
end
