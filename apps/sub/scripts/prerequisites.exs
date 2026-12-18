defmodule Sub.Dev.Prerequisites do
  @moduledoc false
  @max_output 64 * 1024

  def check!(profile \\ :developer) do
    case check(profile, %{}) do
      {:ok, report} ->
        Mix.shell().info(
          "sub prerequisites: #{report.target}, Elixir #{report.elixir}, #{otp_description(report.otp, report.otp_version, report.compiled_otp)}, Rust #{report.rust}"
        )

        :ok

      {:error, reason} ->
        Mix.raise("sub prerequisites failed: #{reason}")
    end
  end

  def workspace(root \\ Path.expand("..", __DIR__)) do
    checkout = Path.expand("../../native", root)
    package = Path.join(root, "native")

    Enum.find([checkout, package], fn dir ->
      File.regular?(Path.join(dir, "rust-toolchain.toml")) and
        File.regular?(Path.join(dir, "src/bin/subd.rs"))
    end)
  end

  def check(profile, context) when profile in [:developer, :source_build] do
    os = Map.get(context, :os, :os.type())
    arch = Map.get(context, :arch, List.to_string(:erlang.system_info(:system_architecture)))
    wordsize = Map.get(context, :wordsize, :erlang.system_info(:wordsize))
    elixir = Map.get(context, :elixir, System.version())
    otp = Map.get(context, :otp, List.to_string(:erlang.system_info(:otp_release)))
    compiled_otp = Map.get(context, :compiled_otp, System.build_info()[:otp_release])
    otp_version = Map.get_lazy(context, :otp_version, fn -> installed_otp_version(otp) end)
    root = Map.get(context, :workspace, workspace())
    run = Map.get(context, :run, &command/3)
    find = Map.get(context, :find, &System.find_executable/1)
    sign = Map.get(context, :sign, &sign_probe(&1, &2, run))

    with {:ok, target} <- target(os, arch, wordsize),
         true <-
           Version.match?(elixir, ">= 1.20.0") or
             {:error, "Elixir >= 1.20.0 is required; detected #{elixir}"},
         :ok <- check_otp(otp, otp_version, compiled_otp),
         true <- is_binary(root) or {:error, "native workspace not found"},
         {:ok, pin} <- pin(root),
         rustup when is_binary(rustup) <-
           find.("rustup") || {:error, "rustup is missing from PATH"},
         {:ok, list} <- run.(rustup, ["toolchain", "list"], 10_000),
         toolchain = pin <> "-" <> target,
         true <-
           Enum.any?(
             String.split(list, "\n"),
             &String.starts_with?(String.trim(&1) <> " ", toolchain <> " ")
           ) or {:error, "install the pinned native toolchain #{toolchain} outside this checker"},
         {:ok, rustc} <- run.(rustup, ["run", toolchain, "rustc", "-vV"], 10_000),
         true <-
           (String.contains?(rustc, "release: #{pin}\n") and
              String.contains?(rustc, "host: #{target}")) or
             {:error, "rustc version or native host mismatch"},
         {:ok, cargo} <- run.(rustup, ["run", toolchain, "cargo", "--version"], 10_000),
         true <-
           String.starts_with?(cargo, "cargo #{pin} ") or
             {:error, "pinned Cargo version mismatch"},
         :ok <- components(profile, rustup, toolchain, run),
         {:ok, signing} <- Map.get_lazy(context, :signing, fn -> signing_context(os, root) end),
         :ok <- verify_wrapper(signing, run),
         :ok <- probe(rustup, toolchain, run, os, signing, sign) do
      {:ok,
       %{
         target: target,
         elixir: elixir,
         otp: otp,
         otp_version: otp_version,
         compiled_otp: compiled_otp,
         rust: pin,
         toolchain: toolchain,
         rustup: rustup,
         workspace: root,
         signing: signing
       }}
    else
      {:error, reason} -> {:error, reason}
      _ -> {:error, "unable to verify native build environment"}
    end
  rescue
    e -> {:error, "checker could not complete (#{inspect(e.__struct__)})"}
  end

  defp installed_otp_version(otp) do
    path = Path.join([to_string(:code.root_dir()), "releases", to_string(otp), "OTP_VERSION"])

    case File.read(path) do
      {:ok, contents} ->
        version = String.trim(contents)
        if version == "", do: nil, else: version

      {:error, _} ->
        nil
    end
  end

  defp otp_description(otp, version, compiled_otp) do
    "OTP runtime #{inspect(otp)} (installed version #{version || "unavailable"}); Elixir compiled with OTP #{inspect(compiled_otp)}"
  end

  defp check_otp(otp, version, compiled_otp) do
    observed = otp_description(otp, version, compiled_otp)

    cond do
      otp_major(otp) < 29 ->
        {:error, "OTP runtime >= 29 is required; #{observed}"}

      otp_major(compiled_otp) < 29 ->
        {:error, "Elixir build OTP >= 29 is required by this checker; #{observed}"}

      otp_major(compiled_otp) > otp_major(otp) ->
        {:error, "Elixir was compiled with a newer OTP major than the running VM; #{observed}"}

      true ->
        :ok
    end
  end

  defp otp_major(v) do
    case Integer.parse(to_string(v || "")) do
      {major, _} -> major
      _ -> 0
    end
  end

  defp target({:win32, _}, arch, 8),
    do:
      if(String.contains?(arch, ["x86_64", "amd64"]),
        do: {:ok, "x86_64-pc-windows-msvc"},
        else: {:error, "unsupported Windows architecture"}
      )

  defp target({:unix, :linux}, arch, 8),
    do:
      if(String.starts_with?(arch, "x86_64") and not String.contains?(arch, "musl"),
        do: {:ok, "x86_64-unknown-linux-gnu"},
        else: {:error, "unsupported Linux architecture or ABI"}
      )

  defp target(_, _, _),
    do: {:error, "native source build supports x86-64 Linux GNU and Windows MSVC"}

  defp pin(root) do
    with {:ok, text} <- File.read(Path.join(root, "rust-toolchain.toml")),
         [_, pin] <- Regex.run(~r/^channel\s*=\s*"(\d+\.\d+\.\d+)"\s*$/m, text) do
      {:ok, pin}
    else
      _ -> {:error, "invalid rust-toolchain.toml"}
    end
  end

  defp components(:source_build, _, _, _), do: :ok

  defp components(:developer, rustup, toolchain, run) do
    with {:ok, _} <- run.(rustup, ["run", toolchain, "rustfmt", "--version"], 10_000),
         {:ok, _} <- run.(rustup, ["run", toolchain, "cargo", "clippy", "--version"], 10_000),
         do: :ok
  end

  # This configuration exists only during an explicitly enabled Windows checkout
  # build. Packaged/precompiled runtime consumers do not invoke the signer.
  defp signing_context({:win32, _}, root) do
    case System.get_env("SUB_DEV_SIGNING") do
      nil ->
        {:ok, nil}

      "required" ->
        script = Path.expand("../scripts/sign.ps1", root)
        signed_root = System.get_env("SUB_DEV_CACHE_ROOT") || Path.join(root, "target/dev-signed")
        target = System.get_env("CARGO_TARGET_DIR")
        wrapper = System.get_env("RUSTC_WRAPPER")
        thumb = System.get_env("SUB_DEV_SIGN_THUMBPRINT")

        powershell =
          Path.join(
            System.get_env("SystemRoot", ""),
            "System32/WindowsPowerShell/v1.0/powershell.exe"
          )

        if File.regular?(Path.join(root, "examples/startup_fixture.rs")) and
             File.regular?(script) and Path.type(powershell) == :absolute and
             File.regular?(powershell) and
             same_path?(System.get_env("SUB_DEV_SIGN_SCRIPT"), script) and
             is_binary(target) and Path.type(target) == :absolute and
             same_path?(Path.dirname(target), signed_root) and
             Regex.match?(~r/^[a-f0-9]{32}$/, Path.basename(target)) and
             same_path?(System.get_env("CARGO_BUILD_TARGET_DIR"), target) and
             same_path?(System.get_env("CARGO_BUILD_BUILD_DIR"), target) and
             same_path?(wrapper, Path.join(target, "rustc-sign-wrapper.exe")) and
             File.regular?(wrapper) and is_binary(thumb) and
             Regex.match?(~r/^[0-9A-F]{40}$/, thumb) do
          {:ok,
           %{
             script: script,
             powershell: powershell,
             target_dir: Path.expand(target),
             wrapper: wrapper,
             thumbprint: thumb
           }}
        else
          {:error,
           "invalid signed development session; run scripts/dev.ps1 from a Windows checkout"}
        end

      _ ->
        {:error, "SUB_DEV_SIGNING must be unset or required"}
    end
  end

  defp signing_context(_, _), do: {:ok, nil}

  defp same_path?(a, b) when is_binary(a) and is_binary(b),
    do: String.downcase(Path.expand(a)) == String.downcase(Path.expand(b))

  defp same_path?(_, _), do: false

  defp verify_wrapper(nil, _), do: :ok
  defp verify_wrapper(config, run), do: signing_command(config, config.wrapper, true, run)

  defp sign_probe(nil, _, _), do: :ok
  defp sign_probe(config, path, run), do: signing_command(config, path, false, run)

  def verify_artifact(nil, _), do: :ok
  def verify_artifact(config, path), do: signing_command(config, path, true, &command/3)

  defp signing_command(config, path, verify?, run) do
    args = [
      "-NoProfile",
      "-NonInteractive",
      "-File",
      config.script,
      "-Path",
      path,
      "-Thumbprint",
      config.thumbprint
    ]

    args = if verify?, do: args ++ ["-VerifyOnly"], else: args

    case run.(config.powershell, args, 60_000) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, "development artifact signing/verification failed: #{reason}"}
    end
  end

  defp probe(rustup, toolchain, run, os, signing, sign) do
    path =
      Path.join(
        System.tmp_dir!(),
        "sub-link-" <> Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
      )

    File.mkdir!(path)

    try do
      source = Path.join(path, "probe.rs")
      exe = Path.join(path, if(match?({:win32, _}, os), do: "probe.exe", else: "probe"))
      File.write!(source, "fn main() { println!(\"sub-link-ok\"); }\n")

      with {:ok, _} <-
             run.(
               rustup,
               ["run", toolchain, "rustc", "--edition=2024", source, "-o", exe],
               60_000
             ),
           :ok <- sign.(signing, exe),
           {:ok, output} <- run.(exe, [], 5000),
           true <-
             String.trim(output) == "sub-link-ok" or
               {:error, "native executable returned unexpected output"},
           do: :ok
    after
      File.rm_rf(path)
    end
  end

  def command(exe, args, timeout) do
    port =
      Port.open({:spawn_executable, String.to_charlist(exe)}, [
        :binary,
        :exit_status,
        :use_stdio,
        :stderr_to_stdout,
        :hide,
        args: args,
        env: [{~c"RUSTUP_AUTO_INSTALL", ~c"0"}]
      ])

    try do
      collect(port, <<>>, System.monotonic_time(:millisecond) + timeout, Path.basename(exe))
    after
      if Port.info(port), do: Port.close(port)
    end
  rescue
    _ -> {:error, "could not execute #{Path.basename(exe)}"}
  end

  defp collect(port, acc, deadline, exe) do
    receive do
      {^port, {:data, bytes}} when byte_size(acc) + byte_size(bytes) <= @max_output ->
        collect(port, acc <> bytes, deadline, exe)

      {^port, {:exit_status, 0}} ->
        {:ok, String.replace(acc, "\r\n", "\n")}

      {^port, {:exit_status, code}} ->
        {:error, "#{exe} exited #{code}: #{String.slice(acc, 0, 4000)}"}

      {^port, _} ->
        {:error, "#{exe} produced an invalid or excessive response"}
    after
      max(deadline - System.monotonic_time(:millisecond), 0) -> {:error, "#{exe} timed out"}
    end
  end
end
