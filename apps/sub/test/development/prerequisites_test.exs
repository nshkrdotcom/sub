defmodule Sub.PrerequisitesTest do
  use ExUnit.Case, async: true
  @checker Path.expand("../../../../core/sub_core/build/prerequisites.exs", __DIR__)
  Code.require_file(@checker)
  alias SubBuild.Prerequisites, as: P

  @base %{
    os: {:unix, :linux},
    arch: "x86_64-unknown-linux-gnu",
    wordsize: 8,
    elixir: "1.20.5",
    otp: "29",
    otp_version: "29.1.2",
    compiled_otp: "29"
  }

  test "unsupported runtimes fail before executing a tool and report the observed versions" do
    for {overrides, messages} <- [
          {%{elixir: "1.17.9"}, ["Elixir >= 1.18.0", "1.17.9"]},
          {%{otp: "27", otp_version: "27.5.1"},
           ["OTP runtime >= 28", ~s(OTP runtime "27"), "27.5.1", ~s(compiled with OTP "29")]},
          {%{compiled_otp: "27"}, [~s(OTP runtime "29"), "29.1.2", ~s(compiled with OTP "27")]},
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
      assert args == ["toolchain", "list"]
      {:ok, "1.98.0-x86_64-pc-windows-msvc\n"}
    end

    assert {:error, message} =
             P.check(Map.merge(@base, %{find: fn _ -> "/unused/rustup" end, run: runner}))

    assert message =~ "pinned native toolchain"
  end

  defp signed_context(signing, verification) do
    parent = self()

    run = fn _, args, _ ->
      case args do
        ["toolchain", "list"] ->
          {:ok, "1.98.0-x86_64-pc-windows-msvc\n"}

        ["run", _, "rustc", "-vV"] ->
          {:ok, "host: x86_64-pc-windows-msvc\nrelease: 1.98.0\n"}

        ["run", _, "cargo", "--version"] ->
          {:ok, "cargo 1.98.0 (test)"}

        [
          "-NoProfile",
          "-NonInteractive",
          "-File",
          "sign.ps1",
          "-Path",
          "rustc-sign-wrapper.exe",
          "-Thumbprint",
          _,
          "-VerifyOnly"
        ] ->
          send(parent, :wrapper_verified)
          verification

        _ ->
          flunk("unexpected prerequisite command: #{inspect(args)}")
      end
    end

    Map.merge(@base, %{
      os: {:win32, :nt},
      arch: "x86_64-pc-windows-msvc",
      signing: {:ok, signing},
      find: fn _ -> "rustup.exe" end,
      run: run
    })
  end

  @signing %{
    script: "sign.ps1",
    powershell: "powershell.exe",
    wrapper: "rustc-sign-wrapper.exe",
    thumbprint: String.duplicate("A", 40)
  }

  test "source builds admit Elixir 1.18 on OTP 28" do
    context = signed_context(nil, {:error, "unexpected signer"})
    minimum = %{context | elixir: "1.18.0", otp: "28", otp_version: "28.0", compiled_otp: "28"}
    assert {:ok, _} = P.check(minimum)
  end

  test "native build preflight verifies the signed wrapper without a probe build" do
    assert {:ok, %{signing: @signing}} = P.check(signed_context(@signing, {:ok, "verified"}))
    assert_received :wrapper_verified

    assert {:error, message} = P.check(signed_context(@signing, {:error, "signature refused"}))
    assert message =~ "signature refused"
    assert_received :wrapper_verified

    assert {:ok, %{signing: nil}} = P.check(signed_context(nil, {:error, "unexpected signer"}))
    refute_received :wrapper_verified
  end
end
