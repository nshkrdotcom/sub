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

        for path <- [
              lock,
              Path.join(workspace, "core/Cargo.toml"),
              Path.join(workspace, "core/src/lib.rs")
            ] do
          unless File.regular?(path),
            do: Mix.raise("source build requires #{Path.relative_to(path, workspace)}")
        end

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

          if System.get_env("SUB_TEST_PEER_BUILD") == "1" do
            # Only the debug binary depends on the fixture package version.
            # Share the native library, dependency cache and signing session.
            for {dir, label} <- [{"sub-peer", nil}, {"sub-peer-alt", version() <> "-fixture"}] do
              cargo!(
                report,
                ["build", "--locked", "--target-dir", target_dir, "--bin", "subd"],
                label
              )

              peer = Path.join([target_dir, "debug", "subd" <> suffix])
              verify_development_artifact!(signing, peer)

              install!(
                File.read!(peer),
                target,
                provenance,
                signing,
                Path.join(Mix.Project.build_path(), dir),
                label || version()
              )
            end
          end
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

  def cargo!(report, args, label \\ nil) do
    offline =
      if System.get_env("SUB_OFFLINE") in ["1", "true"] and "--offline" not in args,
        do: ["--offline"],
        else: []

    [command | rest] = args
    rest = if Mix.env() == :test and command == "build", do: ["--quiet" | rest], else: rest

    {_, code} =
      System.cmd(report.rustup, ["run", report.toolchain, "cargo", command] ++ offline ++ rest,
        cd: report.workspace,
        into: IO.stream(:stdio, :line),
        stderr_to_stdout: true,
        env: [{"RUSTUP_AUTO_INSTALL", "0"}, {"SUB_TEST_PEER_VERSION", label}]
      )

    if code != 0, do: Mix.raise("Cargo #{command} failed with exit status #{code}")
  end

  def verify!(path, %{"size" => size, "sha256" => hash}) do
    with {:ok, %File.Stat{type: :regular, size: ^size}} <- File.lstat(path),
         true <- size in 1..@max_bytes,
         {:ok, binary} <- File.open(path, [:read, :binary], &IO.binread(&1, size + 1)),
         true <- is_binary(binary) and byte_size(binary) == size and digest(binary) == hash do
      binary
    else
      _ -> Mix.raise("native artifact integrity failure: #{Path.basename(path)}")
    end
  end

  def install!(
        binary,
        target,
        provenance,
        signing \\ nil,
        destination \\ priv(),
        label \\ version()
      )
      when byte_size(binary) in 1..@max_bytes do
    hash = digest(binary)
    suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
    name = "subd-#{label}-#{target}-#{hash}#{suffix}"
    dir = Path.join(destination, "native")
    File.mkdir_p!(dir)
    path = Path.join(dir, name)
    asset = %{"sha256" => hash, "size" => byte_size(binary)}
    unless File.exists?(path), do: atomic!(path, binary)
    verify!(path, asset)
    verify_development_artifact!(signing, path)
    executable!(path)

    case Sub.NativeCommand.run(path, ["version"], 5000) do
      {:ok, output} ->
        unless String.trim(output) == "subd #{label} protocol 1.0",
          do: Mix.raise("native executable version mismatch")

      {:error, detail} ->
        Mix.raise("native executable version probe failed: #{inspect(detail)}")
    end

    manifest =
      Map.merge(asset, %{
        "schema" => 1,
        "name" => name,
        "target" => target,
        "protocol_major" => 1,
        "provenance" => provenance,
        "package_version" => label
      })

    atomic!(Path.join(destination, "installed-native.json"), JSON.encode!(manifest))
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
