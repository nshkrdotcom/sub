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

  test "old Elixir fails before command execution" do
    assert {:error, message} =
             P.check(
               :developer,
               Map.merge(@base, %{
                 elixir: "1.19.0",
                 run: fn _, _, _ -> flunk("executed an external command") end
               })
             )

    assert message =~ "Elixir"
  end

  test "old OTP runtime reports the observed runtime and compiled releases" do
    context =
      Map.merge(@base, %{
        otp: "28",
        otp_version: "28.5.1",
        run: fn _, _, _ -> flunk("executed an external command") end
      })

    assert {:error, message} = P.check(:developer, context)
    assert message =~ "OTP runtime >= 29"
    assert message =~ ~s(OTP runtime "28")
    assert message =~ "28.5.1"
    assert message =~ ~s(compiled with OTP "29")
  end

  test "older Elixir build reports its compiled OTP release" do
    context =
      Map.merge(@base, %{
        compiled_otp: "28",
        run: fn _, _, _ -> flunk("executed an external command") end
      })

    assert {:error, message} = P.check(:developer, context)
    assert message =~ ~s(OTP runtime "29")
    assert message =~ "29.1.2"
    assert message =~ ~s(compiled with OTP "28")
  end

  test "newer Elixir build than the runtime fails before tool execution" do
    context =
      Map.merge(@base, %{
        compiled_otp: "30",
        run: fn _, _, _ -> flunk("executed an external command") end
      })

    assert {:error, message} = P.check(:developer, context)
    assert message =~ "newer OTP major"
    assert message =~ ~s(compiled with OTP "30")
  end

  test "missing Rustup fails closed" do
    assert {:error, message} =
             P.check(
               :developer,
               Map.merge(@base, %{
                 find: fn _ -> nil end,
                 run: fn _, _, _ -> flunk("executed an external command") end
               })
             )

    assert message =~ "rustup"
  end

  test "wrong host toolchain never runs a compiler or attempts installation" do
    runner = fn _, args, _ ->
      assert args == ["toolchain", "list"]
      {:ok, "1.98.0-x86_64-pc-windows-msvc\n"}
    end

    assert {:error, message} =
             P.check(
               :developer,
               Map.merge(@base, %{find: fn _ -> "/unused/rustup" end, run: runner})
             )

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

    assert {:error, "linker failed"} =
             P.check(
               :source_build,
               Map.merge(@base, %{find: fn _ -> "/unused/rustup" end, run: run})
             )
  end

  defp signed_context(sign) do
    config = %{
      script: "sign.ps1",
      powershell: "powershell.exe",
      wrapper: "rustc-sign-wrapper.exe",
      thumbprint: String.duplicate("A", 40)
    }

    parent = self()

    run = fn exe, args, _ ->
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
          {:ok, "verified"}

        ["run", _, "rustc", "--edition=2024", _, "-o", path] ->
          send(parent, {:compiled, path})
          {:ok, ""}

        [] ->
          send(parent, {:executed, exe})
          {:ok, "sub-link-ok"}

        _ ->
          flunk("unexpected prerequisite command: #{inspect(args)}")
      end
    end

    Map.merge(@base, %{
      os: {:win32, :nt},
      arch: "x86_64-pc-windows-msvc",
      signing: {:ok, config},
      sign: sign,
      find: fn _ -> "rustup.exe" end,
      run: run
    })
  end

  test "signed Windows probe is signed after linking and before execution" do
    context =
      signed_context(fn config, path ->
        assert config.script == "sign.ps1"
        assert_received :wrapper_verified
        assert_received {:compiled, ^path}
        refute_received {:executed, _}
        send(self(), {:signed, path})
        :ok
      end)

    assert {:ok, %{signing: %{script: "sign.ps1"}}} = P.check(:source_build, context)
    assert_received {:signed, path}
    assert_received {:executed, ^path}
    refute File.exists?(Path.dirname(path))
  end

  test "failed probe signing prevents native execution and cleans scratch directory" do
    context =
      signed_context(fn _, path ->
        assert_received :wrapper_verified
        assert_received {:compiled, ^path}
        send(self(), {:failed, path})
        {:error, "signature refused"}
      end)

    assert {:error, "signature refused"} = P.check(:source_build, context)
    refute_received {:executed, _}
    assert_received {:failed, path}
    refute File.exists?(Path.dirname(path))
  end

  test "ordinary Windows prerequisite probe does not request development signing" do
    context =
      signed_context(fn config, _ ->
        assert is_nil(config)
        :ok
      end)

    context = %{context | signing: {:ok, nil}}
    assert {:ok, %{signing: nil}} = P.check(:source_build, context)
    refute_received :wrapper_verified
    assert_received {:compiled, path}
    assert_received {:executed, ^path}
  end
end
