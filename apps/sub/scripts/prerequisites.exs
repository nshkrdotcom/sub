defmodule Sub.Dev.Prerequisites do
  @moduledoc false
  @max_output 64 * 1024

  def check!(profile \\ :developer) do
    case check(profile, %{}) do
      {:ok, report} ->
        Mix.shell().info("sub prerequisites: #{report.target}, Elixir #{report.elixir}, OTP #{report.otp}, Rust #{report.rust}")
        :ok
      {:error, reason} -> Mix.raise("sub prerequisites failed: #{reason}")
    end
  end

  def workspace(root \\ Path.expand("..", __DIR__)) do
    checkout = Path.expand("../../native", root)
    package = Path.join(root, "native")
    Enum.find([checkout, package], fn dir -> File.regular?(Path.join(dir, "rust-toolchain.toml")) and File.regular?(Path.join(dir, "crates/subd/Cargo.toml")) end)
  end

  def check(profile, context) when profile in [:developer, :source_build] do
    os = Map.get(context, :os, :os.type())
    arch = Map.get(context, :arch, List.to_string(:erlang.system_info(:system_architecture)))
    wordsize = Map.get(context, :wordsize, :erlang.system_info(:wordsize))
    elixir = Map.get(context, :elixir, System.version())
    otp = Map.get(context, :otp, List.to_string(:erlang.system_info(:otp_release)))
    compiled_otp = Map.get(context, :compiled_otp, System.build_info()[:otp_release])
    root = Map.get(context, :workspace, workspace())
    run = Map.get(context, :run, &command/3)
    find = Map.get(context, :find, &System.find_executable/1)
    with {:ok, target} <- target(os, arch, wordsize),
         true <- Version.match?(elixir, ">= 1.20.0") or {:error, "Elixir >= 1.20.0 is required"},
         true <- otp_major(otp) >= 29 and otp_major(compiled_otp) >= 29 and otp_major(compiled_otp) <= otp_major(otp) or {:error, "OTP >= 29 and compatible Elixir build required"},
         true <- is_binary(root) or {:error, "native workspace not found"},
         {:ok, pin} <- pin(root),
         rustup when is_binary(rustup) <- find.("rustup") || {:error, "rustup is missing from PATH"},
         {:ok, list} <- run.(rustup, ["toolchain", "list"], 10_000),
         toolchain = pin <> "-" <> target,
         true <- Enum.any?(String.split(list, "\n"), &String.starts_with?(String.trim(&1) <> " ", toolchain <> " ")) or {:error, "install the pinned native toolchain #{toolchain} outside this checker"},
         {:ok, rustc} <- run.(rustup, ["run", toolchain, "rustc", "-vV"], 10_000),
         true <- String.contains?(rustc, "release: #{pin}\n") and String.contains?(rustc, "host: #{target}") or {:error, "rustc version or native host mismatch"},
         {:ok, cargo} <- run.(rustup, ["run", toolchain, "cargo", "--version"], 10_000),
         true <- String.starts_with?(cargo, "cargo #{pin} ") or {:error, "pinned Cargo version mismatch"},
         :ok <- components(profile, rustup, toolchain, run),
         :ok <- probe(rustup, toolchain, run, os) do
      {:ok, %{target: target, elixir: elixir, otp: otp, rust: pin, toolchain: toolchain, rustup: rustup, workspace: root}}
    else
      {:error, reason} -> {:error, reason}
      _ -> {:error, "unable to verify native build environment"}
    end
  rescue
    e -> {:error, "checker could not complete (#{inspect(e.__struct__)})"}
  end

  defp otp_major(v) do
    case Integer.parse(to_string(v || "")) do
      {major, _} -> major
      _ -> 0
    end
  end
  defp target({:win32, _}, arch, 8), do: if(String.contains?(arch, ["x86_64", "amd64"]), do: {:ok, "x86_64-pc-windows-msvc"}, else: {:error, "unsupported Windows architecture"})
  defp target({:unix, :linux}, arch, 8), do: if(String.starts_with?(arch, "x86_64") and not String.contains?(arch, "musl"), do: {:ok, "x86_64-unknown-linux-gnu"}, else: {:error, "unsupported Linux architecture or ABI"})
  defp target(_, _, _), do: {:error, "native source build supports x86-64 Linux GNU and Windows MSVC"}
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
         {:ok, _} <- run.(rustup, ["run", toolchain, "cargo", "clippy", "--version"], 10_000), do: :ok
  end
  defp probe(rustup, toolchain, run, os) do
    path = Path.join(System.tmp_dir!(), "sub-link-" <> Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false))
    File.mkdir!(path)
    try do
      source = Path.join(path, "probe.rs")
      exe = Path.join(path, if(match?({:win32, _}, os), do: "probe.exe", else: "probe"))
      File.write!(source, "fn main() { println!(\"sub-link-ok\"); }\n")
      with {:ok, _} <- run.(rustup, ["run", toolchain, "rustc", "--edition=2024", source, "-o", exe], 60_000),
           {:ok, output} <- run.(exe, [], 5000),
           true <- String.trim(output) == "sub-link-ok" or {:error, "native executable returned unexpected output"}, do: :ok
    after
      File.rm_rf(path)
    end
  end
  def command(exe, args, timeout) do
    port = Port.open({:spawn_executable, String.to_charlist(exe)}, [:binary, :exit_status, :use_stdio, :stderr_to_stdout, :hide, args: args, env: [{~c"RUSTUP_AUTO_INSTALL", ~c"0"}]])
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
      {^port, {:data, bytes}} when byte_size(acc) + byte_size(bytes) <= @max_output -> collect(port, acc <> bytes, deadline, exe)
      {^port, {:exit_status, 0}} -> {:ok, String.replace(acc, "\r\n", "\n")}
      {^port, {:exit_status, code}} -> {:error, "#{exe} exited #{code}: #{String.slice(acc, 0, 4000)}"}
      {^port, _} -> {:error, "#{exe} produced an invalid or excessive response"}
    after
      max(deadline - System.monotonic_time(:millisecond), 0) -> {:error, "#{exe} timed out"}
    end
  end
end
