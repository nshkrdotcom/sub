quote do
  @moduledoc false
  @max_output 64 * 1024

  defp workspace do
    root = Path.join(Keyword.fetch!(Mix.Project.config(), :sub_source_root), "native")

    if Enum.all?(
         ~w(rust-toolchain Cargo.toml Cargo.lock),
         &File.regular?(Path.join(root, &1))
       ),
       do: root
  end

  def check(context) do
    os = Map.get(context, :os, :os.type())
    arch = Map.get(context, :arch, List.to_string(:erlang.system_info(:system_architecture)))
    wordsize = Map.get(context, :wordsize, :erlang.system_info(:wordsize))
    elixir = Map.get(context, :elixir, System.version())
    otp = Map.get(context, :otp, List.to_string(:erlang.system_info(:otp_release)))
    compiled_otp = Map.get(context, :compiled_otp, System.build_info()[:otp_release])
    otp_version = Map.get_lazy(context, :otp_version, fn -> installed_otp_version(otp) end)
    root = Map.get_lazy(context, :workspace, &workspace/0)
    run = Map.get(context, :run, &command/3)
    find = Map.get(context, :find, &System.find_executable/1)

    with {:ok, target} <- SubCore.Host.Artifact.target(os, arch, wordsize),
         true <-
           Version.match?(elixir, ">= 1.18.0") or
             {:error, "Elixir >= 1.18.0 is required; detected #{elixir}"},
         :ok <- check_otp(otp, otp_version, compiled_otp),
         true <- is_binary(root) or {:error, "native workspace not found"},
         {:ok, pin} <- pin(root),
         rustup when is_binary(rustup) <-
           find.("rustup") || {:error, "rustup is missing from PATH"},
         toolchain = pin <> "-" <> target,
         {:ok, host} <- run.(rustup, ["run", toolchain, "rustc", "--print", "host-tuple"], 10_000),
         true <-
           String.trim(host) == target or
             {:error, "wrong host for pinned native toolchain #{toolchain}"},
         {:ok, _} <- run.(rustup, ["run", toolchain, "cargo", "--version"], 10_000) do
      {:ok,
       %{
         target: target,
         toolchain: toolchain,
         rustup: rustup,
         workspace: root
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
      otp_major(otp) < 28 ->
        {:error, "OTP runtime >= 28 is required; #{observed}"}

      otp_major(compiled_otp) < 28 ->
        {:error, "Elixir build OTP >= 28 is required by this checker; #{observed}"}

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

  defp pin(root) do
    with {:ok, text} <- File.read(Path.join(root, "rust-toolchain")),
         pin = String.trim(text),
         {:ok, %Version{pre: [], build: nil}} <- Version.parse(pin) do
      {:ok, pin}
    else
      _ -> {:error, "invalid rust-toolchain"}
    end
  end

  def command(exe, args, timeout) do
    result =
      @command.scope!(exe, args,
        cd: File.cwd!(),
        timeout: timeout,
        max_output: @max_output,
        env: [{"RUSTUP_AUTO_INSTALL", "0"}]
      )

    {:ok, String.replace(result.output, "\r\n", "\n")}
  rescue
    _ -> {:error, "could not execute #{Path.basename(exe)}"}
  end
end
