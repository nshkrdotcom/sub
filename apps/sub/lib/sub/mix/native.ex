defmodule Sub.Mix.Native do
  @moduledoc false
  @max_bytes 64 * 1024 * 1024
  @targets ~w(x86_64-unknown-linux-gnu x86_64-pc-windows-msvc)
  def targets, do: @targets
  def root, do: Mix.Project.project_file() |> Path.expand() |> Path.dirname()
  def priv, do: Path.join(Mix.Project.app_path(), "priv") |> Path.expand()
  def version, do: Mix.Project.config()[:version]

  def mode do
    if System.get_env("SUB_NATIVE_MODE") not in [nil, "source"],
      do: Mix.raise("this foundation is source-build only")

    "source"
  end

  def target! do
    arch = List.to_string(:erlang.system_info(:system_architecture))

    target =
      case {:os.type(), :erlang.system_info(:wordsize)} do
        {{:win32, _}, 8} ->
          if String.contains?(arch, ["x86_64", "amd64"]), do: "x86_64-pc-windows-msvc"

        {{:unix, :linux}, 8} ->
          if String.starts_with?(arch, "x86_64") and not String.contains?(arch, "musl"),
            do: "x86_64-unknown-linux-gnu"

        _ ->
          nil
      end

    target || Mix.raise("unsupported native target: #{arch}")
  end

  def source! do
    Code.require_file("scripts/prerequisites.exs", root())

    case apply(Sub.Dev.Prerequisites, :check, [:source_build, %{}]) do
      {:ok, report} ->
        target = target!()

        if report.target != target or System.get_env("SUB_TARGET", target) != target,
          do: Mix.raise("source target does not match running BEAM")

        workspace = report.workspace
        lock = Path.join(workspace, "Cargo.lock")
        cargo = fn args -> cargo!(report, args) end

        unless File.regular?(lock), do: Mix.raise("source build requires Cargo.lock")
        build_fixture? = Mix.env() == :test
        signing = report.signing

        target_dir =
          if signing,
            do: signing.target_dir,
            else: Path.expand(System.get_env("CARGO_TARGET_DIR", "target"), workspace)

        build = ["build", "--release", "--locked", "--target-dir", target_dir, "--bin", "subd"]
        cargo.(build ++ if(build_fixture?, do: ["--example", "startup_fixture"], else: []))
        base = Path.join(target_dir, "release")
        suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
        guardian = Path.join(base, "subd" <> suffix)
        fixture_source = Path.join([base, "examples", "startup_fixture" <> suffix])
        verify_development_artifact!(signing, guardian)
        if build_fixture?, do: verify_development_artifact!(signing, fixture_source)
        provenance = if signing, do: "source-development-signed", else: "source"
        install!(File.read!(guardian), target, provenance, signing)

        if build_fixture? do
          fixture = Path.join([priv(), "test-fixtures", "startup_fixture" <> suffix])
          File.mkdir_p!(Path.dirname(fixture))
          File.cp!(fixture_source, fixture)

          if File.read!(fixture) != File.read!(fixture_source),
            do: Mix.raise("native fixture copy mismatch")

          verify_development_artifact!(signing, fixture)
          executable!(fixture)
        end

      {:error, reason} ->
        Mix.raise("sub source prerequisites: #{reason}")
    end
  end

  defp verify_development_artifact!(nil, _), do: :ok

  defp verify_development_artifact!(signing, path) do
    case apply(Sub.Dev.Prerequisites, :verify_artifact, [signing, path]) do
      :ok -> :ok
      {:error, reason} -> Mix.raise(reason)
    end
  end

  def cargo!(report, args) do
    offline =
      if System.get_env("SUB_OFFLINE") in ["1", "true"] and "--offline" not in args,
        do: ["--offline"],
        else: []

    [command | rest] = args

    {_, code} =
      System.cmd(report.rustup, ["run", report.toolchain, "cargo", command] ++ offline ++ rest,
        cd: report.workspace,
        into: IO.stream(:stdio, :line),
        stderr_to_stdout: true,
        env: [{"RUSTUP_AUTO_INSTALL", "0"}]
      )

    if code != 0, do: Mix.raise("Cargo #{command} failed with exit status #{code}")
  end

  def verify!(path, %{"size" => size, "sha256" => hash}) do
    with {:ok, %File.Stat{type: :regular, size: ^size}} <- File.lstat(path),
         {:ok, binary} <- File.read(path),
         true <- digest(binary) == hash do
      binary
    else
      _ -> Mix.raise("native artifact integrity failure: #{Path.basename(path)}")
    end
  end

  def install!(binary, target, provenance, signing \\ nil)
      when byte_size(binary) in 1..@max_bytes do
    hash = digest(binary)
    suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
    name = "subd-#{version()}-#{target}-#{hash}#{suffix}"
    dir = Path.join(priv(), "native")
    File.mkdir_p!(dir)
    path = Path.join(dir, name)
    asset = %{"sha256" => hash, "size" => byte_size(binary)}
    unless File.exists?(path), do: atomic!(path, binary)
    verify!(path, asset)
    verify_development_artifact!(signing, path)
    executable!(path)

    case Sub.NativeCommand.run(path, ["version"], 5000) do
      {:ok, output} ->
        unless String.trim(output) == "subd #{version()} protocol 1.0",
          do: Mix.raise("native executable version mismatch")

      {:error, detail} ->
        Mix.raise("native executable version probe failed: #{inspect(detail)}")
    end

    manifest =
      Map.merge(asset, %{
        "name" => name,
        "target" => target,
        "protocol_major" => 1,
        "provenance" => provenance,
        "package_version" => version()
      })

    current = Path.join(priv(), "installed-native.json")
    windows = String.contains?(target, "windows")

    if (windows and signing != nil and provenance == "source-development-signed") or
         (not windows and provenance == "source") do
      retain_previous!(current, dir, target, provenance, hash, signing)
      retain_verified!(dir, manifest)
    end

    atomic!(current, JSON.encode!(manifest))
  end

  # Migrate the previous selected helper before changing the current pointer.
  # An absent/invalid legacy manifest is not an authority to execute a file.
  defp retain_previous!(current, dir, target, provenance, hash, signing) do
    with {:ok, %File.Stat{type: :regular, size: size}} <- File.lstat(current),
         true <- size in 1..8192,
         {:ok, raw} <- File.read(current),
         {:ok, %{"target" => ^target, "provenance" => ^provenance} = manifest} <-
           JSON.decode(raw),
         true <- manifest["sha256"] != hash do
      retain!(dir, manifest, signing)
    else
      _ -> :ok
    end
  end

  defp retain!(dir, manifest, signing) do
    with %{
           "target" => target,
           "name" => name,
           "size" => size,
           "sha256" => hash,
           "protocol_major" => 1,
           "package_version" => version,
           "provenance" => provenance
         } <- manifest,
         true <- target in @targets,
         true <- is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash),
         true <- is_binary(version) and Regex.match?(~r/\A[0-9A-Za-z.+-]{1,64}\z/, version),
         windows = String.contains?(target, "windows"),
         expected = if(windows, do: "source-development-signed", else: "source"),
         true <- provenance == expected,
         true <- not windows or not is_nil(signing),
         suffix = if(windows, do: ".exe", else: ""),
         true <- name == "subd-#{version}-#{target}-#{hash}#{suffix}",
         true <- is_integer(size) and size in 1..@max_bytes,
         path = Path.join(dir, name),
         {:ok, %File.Stat{type: :regular, size: ^size}} <- File.lstat(path),
         {:ok, binary} <- File.read(path),
         true <- byte_size(binary) == size and digest(binary) == hash do
      verify_development_artifact!(signing, path)
      retain_verified!(dir, manifest)
    else
      _ -> :ok
    end
  end

  defp retain_verified!(dir, %{"sha256" => hash} = manifest) do
    receipt = Path.join(dir, "verified-#{hash}.json")
    encoded = JSON.encode!(manifest)
    size = byte_size(encoded)

    with {:ok, %File.Stat{type: :regular, size: ^size}} <- File.lstat(receipt),
         {:ok, ^encoded} <- File.read(receipt) do
      :ok
    else
      _ -> atomic!(receipt, encoded)
    end
  end

  def digest(binary), do: Base.encode16(:crypto.hash(:sha256, binary), case: :lower)

  def executable!(path),
    do: if(not match?({:win32, _}, :os.type()), do: File.chmod!(path, 0o700), else: :ok)

  defp atomic!(path, data) do
    tmp = path <> "." <> Base.url_encode64(:crypto.strong_rand_bytes(12), padding: false)
    File.write!(tmp, data, [:binary, :exclusive])

    try do
      File.rename!(tmp, path)
    after
      File.rm(tmp)
    end
  end
end
