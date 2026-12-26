Code.require_file("prerequisites.exs", __DIR__)

defmodule SubBuild.Native do
  @moduledoc false
  @max_bytes 64 * 1024 * 1024
  @targets ~w(x86_64-unknown-linux-gnu x86_64-pc-windows-msvc)
  def targets, do: @targets
  def root, do: Mix.Project.project_file() |> Path.expand() |> Path.dirname()
  def priv, do: Path.join(Mix.Project.app_path(), "priv") |> Path.expand()
  def version, do: Mix.Project.config()[:version]

  def compile, do: {source!(), []}
  def manifests, do: [Path.join(priv(), "installed-native.json")]

  def clean do
    File.rm(hd(manifests()))
    :ok
  end

  def mode do
    if System.get_env(if(product() == :sub, do: "SUB_NATIVE_MODE", else: "SUB_IND_NATIVE_MODE")) not in [
         nil,
         "source"
       ],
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

  defp product, do: Mix.Project.config()[:app]
  defp binary_name, do: if(product() == :sub, do: "subd", else: "subd_ind")

  def source! do
    mode()

    case SubBuild.Prerequisites.check(%{}) do
      {:ok, report} ->
        target = source_target!(report)

        workspace =
          Path.join(report.workspace, if(product() == :sub, do: "direct", else: "independent"))

        report = %{report | workspace: workspace}
        lock = Path.expand("../Cargo.lock", workspace)

        require_inputs!(workspace, lock)

        build_fixture? =
          Mix.env() == :test and
            File.regular?(Path.join(report.workspace, "../examples/startup_fixture.rs"))

        signing = report.signing

        {target_dir, suffix, guardian, fixture_source} = build!(report, target, build_fixture?)
        provenance = if signing, do: "source-development-signed", else: "source"
        installed = install!(File.read!(guardian), target, provenance, signing)

        fixture_status =
          if build_fixture? do
            install_fixture(
              report,
              fixture_source,
              target_dir,
              suffix,
              target,
              provenance,
              signing
            )
          else
            :noop
          end

        status([installed, fixture_status])

      {:error, reason} ->
        Mix.raise("sub source prerequisites: #{reason}")
    end
  end

  defp build!(report, target, build_fixture?) do
    workspace = report.workspace
    signing = report.signing
    cargo = fn args -> cargo!(report, args) end

    target_dir =
      if signing,
        do: signing.target_dir,
        else: Path.expand(System.get_env("CARGO_TARGET_DIR", "target"), Path.dirname(workspace))

    build = [
      "build",
      "--release",
      "--locked",
      "-p",
      if(product() == :sub, do: "sub-native", else: "sub-independent"),
      "--target-dir",
      target_dir
    ]

    fixture_name = if product() == :sub, do: "startup_fixture", else: "startup_fixture_ind"
    # The witness can enable Cargo dev features. Keep them out of the
    # production helper even when building the test installation.
    # Cargo is the linker and freshness authority; no disposable probe build.
    cargo.(build ++ ["--bin", binary_name()])
    if build_fixture?, do: cargo.(build ++ ["--example", fixture_name])
    base = Path.join(target_dir, "release")
    suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
    guardian = Path.join(base, binary_name() <> suffix)
    fixture_source = Path.join([base, "examples", fixture_name <> suffix])
    verify_development_artifact!(signing, guardian)
    if build_fixture?, do: verify_development_artifact!(signing, fixture_source)
    {target_dir, suffix, guardian, fixture_source}
  end

  defp install_fixture(report, fixture_source, target_dir, suffix, target, provenance, signing) do
    fixture = Path.join([priv(), "test-fixtures", "startup_fixture" <> suffix])
    File.mkdir_p!(Path.dirname(fixture))
    bytes = File.read!(fixture_source)
    copied = write_if_changed!(fixture, bytes)

    unless same_file?(fixture, bytes), do: Mix.raise("native fixture copy mismatch")
    verify_development_artifact!(signing, fixture)
    mode = executable!(fixture)

    peers =
      install_peers(report, target_dir, suffix, target, provenance, signing)

    status([copied, mode | peers])
  end

  defp install_peers(report, target_dir, suffix, target, provenance, signing) do
    if product() == :sub_ind and System.get_env("SUB_TEST_PEER_BUILD") == "1" do
      # Only the debug binary depends on the fixture package version.
      # Share the native library, dependency cache and signing session.
      for {dir, label} <- [{"sub-peer", nil}, {"sub-peer-alt", version() <> "-fixture"}] do
        cargo!(
          report,
          ["build", "--locked", "--target-dir", target_dir, "--bin", binary_name()],
          label
        )

        peer = Path.join([target_dir, "debug", binary_name() <> suffix])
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
    else
      []
    end
  end

  defp source_target!(report) do
    target = target!()

    if report.target != target or
         System.get_env(
           if(product() == :sub, do: "SUB_TARGET", else: "SUB_IND_TARGET"),
           target
         ) != target,
       do: Mix.raise("source target does not match running BEAM")

    target
  end

  defp require_inputs!(workspace, lock) do
    for path <- [
          lock,
          Path.join(workspace, "../core/Cargo.toml"),
          Path.join(workspace, "../core/src/lib.rs")
        ] do
      unless File.regular?(path),
        do: Mix.raise("source build requires #{Path.relative_to(path, workspace)}")
    end
  end

  defp verify_development_artifact!(nil, _), do: :ok

  defp verify_development_artifact!(signing, path) do
    case SubBuild.Prerequisites.verify_artifact(signing, path) do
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
    name = "#{binary_name()}-#{label}-#{target}-#{hash}#{suffix}"
    dir = Path.join(destination, "native")
    File.mkdir_p!(dir)
    path = Path.join(dir, name)
    asset = %{"sha256" => hash, "size" => byte_size(binary)}

    copied =
      case File.lstat(path) do
        {:error, :enoent} -> atomic!(path, binary)
        _ -> :noop
      end

    verify!(path, asset)
    verify_development_artifact!(signing, path)
    mode = executable!(path)

    deadline = System.monotonic_time(:millisecond) + 5000

    case SubCore.NativeCommand.run(path, ["version"], deadline) do
      {:ok, output} ->
        unless String.trim(output) == "#{binary_name()} #{label} protocol 2.0",
          do: Mix.raise("native executable version mismatch")

      {:error, detail} ->
        Mix.raise("native executable version probe failed: #{inspect(detail)}")
    end

    manifest =
      Map.merge(asset, %{
        "schema" => 1,
        "product" => binary_name(),
        "name" => name,
        "target" => target,
        "protocol_major" => 2,
        "provenance" => provenance,
        "package_version" => label
      })

    recorded =
      write_if_changed!(Path.join(destination, "installed-native.json"), JSON.encode!(manifest))

    status([copied, mode, recorded])
  end

  def digest(binary), do: Base.encode16(:crypto.hash(:sha256, binary), case: :lower)

  def executable!(path) do
    %File.Stat{type: :regular, mode: mode} = File.lstat!(path)

    if match?({:win32, _}, :os.type()) or :erlang.band(mode, 0o7777) == 0o700,
      do: :noop,
      else: File.chmod!(path, 0o700)
  end

  defp status(results), do: if(Enum.all?(results, &(&1 == :noop)), do: :noop, else: :ok)

  defp same_file?(path, data) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: :regular, size: size}} when size == byte_size(data) ->
        File.read(path) == {:ok, data}

      _ ->
        false
    end
  end

  defp write_if_changed!(path, data) do
    if same_file?(path, data), do: :noop, else: atomic!(path, data)
  end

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
