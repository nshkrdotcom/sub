quote do
  @moduledoc false
  @max_bytes 64 * 1024 * 1024
  @products [
    %{binary: "subd", member: "direct", package: "sub-native", fixture: "startup_fixture"},
    %{
      binary: "subd_ind",
      member: "independent",
      package: "sub-independent",
      fixture: "startup_fixture_ind"
    }
  ]

  def priv do
    project = project!()
    destination = Path.join(Mix.Project.app_path(), "priv") |> Path.expand()
    source = Path.join(Keyword.fetch!(project, :sub_source_root), "priv") |> Path.expand()

    if destination == source,
      do: Mix.raise("native assets require a separate build-owned priv projection")

    case File.lstat(destination) do
      {:ok, %File.Stat{type: :symlink}} ->
        # Mix may project a dependency's priv using a symlink. Detach only the
        # verified source projection before installing or removing build assets.
        {:ok, link} = File.read_link(destination)

        unless Path.expand(link, Path.dirname(destination)) == source,
          do: Mix.raise("unexpected priv projection at #{destination}")

        temporary =
          destination <>
            ".sub-projection-" <> Integer.to_string(System.unique_integer([:positive]))

        try do
          copy_projection!(source, temporary)
          :ok = File.rm(destination)
          :ok = File.rename(temporary, destination)
        after
          File.rm_rf!(temporary)
        end

      {:ok, %File.Stat{type: :directory}} ->
        :ok

      {:error, :enoent} ->
        copy_projection!(source, destination)

      _ ->
        Mix.raise("expected a build-owned priv directory at #{destination}")
    end

    destination
  end

  defp copy_projection!(source, destination) do
    case File.lstat(source) do
      {:ok, %File.Stat{type: :directory}} ->
        File.mkdir_p!(destination)

        for name <- File.ls!(source),
            do: copy_projection!(Path.join(source, name), Path.join(destination, name))

      {:ok, %File.Stat{type: :regular, mode: mode}} ->
        File.cp!(source, destination)
        File.chmod!(destination, Bitwise.band(mode, 0o777))

      {:error, :enoent} ->
        File.mkdir_p!(destination)

      _ ->
        Mix.raise("native priv projection contains a non-regular source: #{source}")
    end
  end

  def version, do: Keyword.fetch!(project!(), :version)

  defp project! do
    project = Mix.Project.config()

    unless project[:app] == :sub,
      do: Mix.raise("native compiler :sub cannot own #{inspect(project[:app])}")

    project
  end

  def mode do
    selected =
      case Application.fetch_env(:sub, :native) do
        {:ok, value} ->
          value

        :error ->
          case System.get_env("SUB_NATIVE_MODE") do
            nil ->
              :prebuilt

            "prebuilt" ->
              :prebuilt

            "source" ->
              :source

            "none" ->
              :none

            value ->
              Mix.raise("SUB_NATIVE_MODE must be prebuilt, source or none; got #{inspect(value)}")
          end
      end

    if selected in [:prebuilt, :source, :none],
      do: selected,
      else:
        Mix.raise(
          "config :sub, :native must be :prebuilt, :source or :none; got #{inspect(selected)}"
        )
  end

  def native_enabled?, do: mode() != :none

  def variant do
    case Application.get_env(:sub, :native_variant, :full) do
      value when value in [:full, :lean] -> Atom.to_string(value)
      _ -> Mix.raise("config :sub, :native_variant must be :full or :lean")
    end
  end

  def compile do
    case mode() do
      :source ->
        {source!(), []}

      :prebuilt ->
        {prebuilt!(), []}

      :none ->
        clean()
        {:noop, []}
    end
  end

  def manifests do
    if native_enabled?(),
      do: Enum.map(@products, &Path.join(priv(), "installed-#{&1.binary}.json")),
      else: []
  end

  def clean, do: clean(priv())

  def clean(dir) do
    # This directory is a mutable consumer stage, never the operational
    # installation store. Original helper bytes and receipts remain pinned in
    # that separate store while none removes all staged local capabilities.
    case File.lstat(dir) do
      {:ok, %File.Stat{type: :directory}} ->
        for p <- @products, do: File.rm(Path.join(dir, "installed-#{p.binary}.json"))

        for name <- ["native", "manifests", "test-fixtures"],
            do: File.rm_rf!(Path.join(dir, name))

      {:error, :enoent} ->
        :ok

      _ ->
        Mix.raise("expected a private build directory at #{dir}")
    end

    :ok
  end

  def prebuilt! do
    root = Keyword.fetch!(project!(), :sub_source_root)

    bundle =
      Application.get_env(:sub, :native_bundle, %{
        directory: Path.join(root, "priv/bundle"),
        manifest: "native-manifest.json",
        trust: :package
      })

    %{directory: dir, manifest: name} = bundle

    unless Path.type(dir) == :absolute and name == "native-manifest.json",
      do: Mix.raise("native bundle must select an absolute directory and native-manifest.json")

    %File.Stat{type: :directory} = File.lstat!(dir)
    %File.Stat{type: :regular, size: size} = File.lstat!(Path.join(dir, name))
    unless size in 1..65_536, do: Mix.raise("native manifest size")
    raw = File.read!(Path.join(dir, name))
    pin = digest(raw)
    package_directory = Path.join(root, "priv/bundle")

    case bundle do
      %{trust: :package, directory: ^package_directory} -> :ok
      %{sha256: ^pin} -> :ok
      _ -> Mix.raise("standalone native bundle requires its separately approved manifest SHA-256")
    end

    {:ok, target} = SubCore.Host.Artifact.target()

    results =
      for defn <- @products do
        case SubCore.Host.Artifact.verify_bundle(
               dir,
               raw,
               pin,
               version(),
               defn.binary,
               target,
               variant()
             ) do
          {:ok, verified} ->
            stage_entry!(File.read!(verified.path), raw, verified.entry, priv(), version())

          {:error, reason} ->
            Mix.raise("prebuilt #{defn.binary} verification failed: #{inspect(reason)}")
        end
      end

    status(results)
  end

  def source! do
    project!()

    if mode() != :source do
      Mix.raise("source build requires explicit native :source selection")
    else
      case @prerequisites.check(%{}) do
        {:ok, report} ->
          target = source_target!(report)
          signing = report.signing
          provenance = if signing, do: "source-development-signed", else: "source"

          results =
            for defn <- @products do
              workspace = Path.join(report.workspace, defn.member)
              prod_report = %{report | workspace: workspace}
              lock = Path.expand("../Cargo.lock", workspace)
              require_inputs!(workspace, lock)

              build_fixture? =
                Mix.env() == :test and
                  File.regular?(Path.join(workspace, "../examples/startup_fixture.rs"))

              {target_dir, suffix, guardian, fixture_source} =
                build!(prod_report, defn, target, build_fixture?)

              installed =
                install!(
                  File.read!(guardian),
                  target,
                  provenance,
                  signing,
                  priv(),
                  version(),
                  defn.binary
                )

              fixture_status =
                if build_fixture? do
                  install_fixture(
                    prod_report,
                    defn,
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
            end

          status(results)

        {:error, reason} ->
          Mix.raise("sub source prerequisites: #{reason}")
      end
    end
  end

  defp build!(report, defn, target, build_fixture?) do
    workspace = report.workspace
    signing = report.signing
    cargo = fn args -> cargo!(report, args) end

    source_root = Keyword.fetch!(project!(), :sub_source_root) |> Path.expand()

    cache_root =
      if match?({:win32, _}, :os.type()),
        do: Path.join(System.get_env("LOCALAPPDATA") || System.user_home!(), "Sub/build"),
        else: Path.join(System.user_home!(), ".cache/sub/build")

    requested_target = System.get_env("CARGO_TARGET_DIR")

    target_dir =
      cond do
        signing && requested_target &&
            Path.expand(requested_target) != Path.expand(signing.target_dir) ->
          Mix.raise("CARGO_TARGET_DIR must equal the approved signing target directory")

        signing ->
          Path.expand(signing.target_dir)

        requested_target ->
          Path.expand(requested_target)

        true ->
          Path.join(cache_root, digest(source_root))
      end

    relative = Path.relative_to(target_dir, source_root)

    if relative != target_dir and relative != ".." and not String.starts_with?(relative, "../"),
      do: Mix.raise("native Cargo outputs must be outside the immutable package source tree")

    build = [
      "build",
      "--release",
      "--target",
      target,
      "--locked",
      "-p",
      defn.package,
      "--target-dir",
      target_dir
    ]

    build = build ++ if(variant() == "lean", do: ["--no-default-features"], else: [])
    # Cargo is the linker and freshness authority; keep dev features out of production helpers.
    cargo.(build ++ ["--bin", defn.binary])
    if build_fixture?, do: cargo.(build ++ ["--example", defn.fixture])
    base = Path.join([target_dir, target, "release"])
    suffix = if String.contains?(target, "windows"), do: ".exe", else: ""
    guardian = Path.join(base, defn.binary <> suffix)
    fixture_source = Path.join([base, "examples", defn.fixture <> suffix])
    verify_development_artifact!(signing, guardian)
    if build_fixture?, do: verify_development_artifact!(signing, fixture_source)
    {target_dir, suffix, guardian, fixture_source}
  end

  defp install_fixture(
         report,
         defn,
         fixture_source,
         target_dir,
         suffix,
         target,
         provenance,
         signing
       ) do
    fixture = Path.join([priv(), "test-fixtures", defn.fixture <> suffix])
    File.mkdir_p!(Path.dirname(fixture))
    bytes = File.read!(fixture_source)
    copied = write_if_changed!(fixture, bytes)

    unless same_file?(fixture, bytes), do: Mix.raise("native fixture copy mismatch")
    verify_development_artifact!(signing, fixture)
    mode = executable!(fixture)

    peers =
      install_peers(report, defn, target_dir, suffix, target, provenance, signing)

    status([copied, mode | peers])
  end

  defp install_peers(report, defn, target_dir, suffix, target, provenance, signing) do
    if defn.binary == "subd_ind" and System.get_env("SUB_TEST_PEER_BUILD") == "1" do
      for {dir, label} <- [{"sub-peer", nil}, {"sub-peer-alt", version() <> "-fixture"}] do
        cargo!(
          report,
          [
            "build",
            "--locked",
            "--target",
            target,
            "--target-dir",
            target_dir,
            "--bin",
            defn.binary
          ],
          label
        )

        peer = Path.join([target_dir, target, "debug", defn.binary <> suffix])
        verify_development_artifact!(signing, peer)

        install!(
          File.read!(peer),
          target,
          provenance,
          signing,
          Path.join(Mix.Project.build_path(), dir),
          label || version(),
          defn.binary
        )
      end
    else
      []
    end
  end

  defp source_target!(report) do
    target = report.target

    if System.get_env("SUB_TARGET", target) != target,
      do: Mix.raise("source target does not match running BEAM")

    target
  end

  defp require_inputs!(workspace, lock) do
    for path <- [
          lock,
          Path.join(workspace, "../core/Cargo.toml"),
          Path.join(workspace, "../core/src/lib.rs"),
          Path.join(workspace, "../custody/Cargo.toml"),
          Path.join(workspace, "../interaction/Cargo.toml"),
          Path.join(workspace, "../wire/Cargo.toml"),
          Path.join(workspace, "../guardian/Cargo.toml")
        ] do
      unless File.regular?(path),
        do: Mix.raise("source build requires #{Path.relative_to(path, workspace)}")
    end
  end

  defp verify_development_artifact!(nil, _), do: :ok

  defp verify_development_artifact!(signing, path) do
    case @prerequisites.verify_artifact(signing, path) do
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

    result =
      @command.scope!(
        report.rustup,
        ["run", report.toolchain, "cargo", command] ++ offline ++ rest,
        cd: report.workspace,
        timeout: 1_800_000,
        max_output: 8_388_608,
        env: [{"RUSTUP_AUTO_INSTALL", "0"}, {"SUB_TEST_PEER_VERSION", label}]
      )

    IO.binwrite(result.output)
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
        label \\ version(),
        binary_name \\ "subd",
        installation_root \\ nil
      )
      when byte_size(binary) in 1..@max_bytes and binary_name in ["subd", "subd_ind"] do
    hash = digest(binary)
    selected_variant = variant()

    signature =
      if String.ends_with?(target, "-windows-msvc") do
        unless signing,
          do:
            Mix.raise(
              "Windows source installation requires the approved development signing wrapper"
            )

        %{
          "policy_id" => "sub-development",
          "trust" => "development",
          "publisher_thumbprint" => signing.thumbprint,
          "timestamp_required" => false
        }
      end

    entry = %{
      "product" => binary_name,
      "target" => target,
      "variant" => selected_variant,
      "name" =>
        SubCore.Host.NativeManifest.asset_name(binary_name, target, selected_variant, hash),
      "features" => if(selected_variant == "full", do: ["managed"], else: []),
      "capabilities" =>
        if(selected_variant == "full", do: ["bootstrap", "managed_data"], else: ["bootstrap"]),
      "size" => byte_size(binary),
      "sha256" => hash,
      "provenance" => source_provenance!(provenance),
      "signature_policy" => signature
    }

    manifest = %{
      "schema" => "sub.native/2",
      "family_version" => label,
      "protocol" => %{"major" => 3, "minor" => 0},
      "products" => [entry]
    }

    :ok = SubCore.Host.NativeManifest.validate(manifest)
    raw = JSON.encode!(manifest)
    unless byte_size(raw) <= 65_536, do: Mix.raise("native manifest exceeds limit")

    stage_entry!(
      binary,
      raw,
      entry,
      destination,
      label,
      fn installed ->
        verify_development_artifact!(signing, installed)
        deadline = System.monotonic_time(:millisecond) + 5000

        case SubCore.Host.NativeCommand.run(installed, ["version"], deadline) do
          {:ok, output} ->
            unless String.trim(output) == "#{binary_name} #{label} protocol 3.0",
              do: Mix.raise("native executable version mismatch")

          {:error, detail} ->
            Mix.raise("native executable version probe failed: #{inspect(detail)}")
        end
      end,
      installation_root
    )
  end

  def development_signing! do
    case @prerequisites.check(%{}) do
      {:ok, report} -> report.signing
      {:error, reason} -> Mix.raise("native signing prerequisites: #{reason}")
    end
  end

  defp stage_entry!(
         binary,
         raw,
         entry,
         destination,
         label,
         validate \\ fn _ -> :ok end,
         installation_root \\ nil
       ) do
    unless byte_size(binary) == entry["size"] and digest(binary) == entry["sha256"],
      do: Mix.raise("native final bytes differ from sealed manifest")

    dir = Path.join([destination, "native", label, entry["target"], entry["sha256"]])
    immutable_directory!(dir)
    path = Path.join(dir, entry["name"])
    copied = immutable_file!(path, binary)
    verify!(path, entry)
    mode = executable!(path)
    validate.(path)
    pin = digest(raw)
    manifests = Path.join(destination, "manifests")
    immutable_directory!(manifests)
    immutable_file!(Path.join(manifests, pin <> ".json"), raw)
    # Identical binaries may belong to different immutable provenance manifests.
    store = Path.join(operational_store!(installation_root), pin)
    operational = Path.join([store, label, entry["target"], entry["sha256"]])
    immutable_directory!(operational)
    operational_copy = immutable_file!(Path.join(operational, entry["name"]), binary)
    operational_mode = executable!(Path.join(operational, entry["name"]))
    immutable_directory!(Path.join(operational, "manifests"))
    immutable_file!(Path.join([operational, "manifests", pin <> ".json"]), raw)

    receipt = %{
      "schema" => "sub.native-installed/2",
      "family_version" => label,
      "target" => entry["target"],
      "product" => entry["product"],
      "variant" => entry["variant"],
      "manifest_sha256" => pin,
      "sha256" => entry["sha256"],
      "store_kind" => "absolute",
      "store_root" => store
    }

    encoded = JSON.encode!(receipt)

    retained =
      receipt |> Map.put("store_kind", "self") |> Map.put("store_root", ".") |> JSON.encode!()

    immutable_file!(Path.join(operational, "installed-#{entry["product"]}.json"), retained)

    recorded =
      write_if_changed!(Path.join(destination, "installed-#{entry["product"]}.json"), encoded)

    status([copied, mode, operational_copy, operational_mode, recorded])
  end

  defp operational_store!(selected) do
    default =
      if match?({:win32, _}, :os.type()),
        do: Path.join(System.get_env("LOCALAPPDATA") || System.user_home!(), "Sub/native"),
        else: Path.join(System.user_home!(), ".cache/sub/native")

    root =
      selected || Application.get_env(:sub, :native_install_root) ||
        System.get_env("SUB_NATIVE_INSTALL_ROOT") || default

    unless is_binary(root) and Path.type(root) == :absolute and byte_size(root) <= 4096 and
             not String.contains?(root, <<0>>),
           do: Mix.raise("native installation root must be an absolute private path")

    root = Path.expand(root)

    if match?({:win32, _}, :os.type()) do
      script = Path.join(Keyword.fetch!(project!(), :sub_source_root), "scripts/installation.ps1")

      powershell =
        Path.join(
          System.fetch_env!("SystemRoot"),
          "System32/WindowsPowerShell/v1.0/powershell.exe"
        )

      case SubCore.Host.NativeCommand.run_external(
             powershell,
             ["-NoProfile", "-NonInteractive", "-File", script, "-Root", root],
             System.monotonic_time(:millisecond) + 10_000,
             max_bytes: 4096
           ) do
        {:ok, output} ->
          unless String.trim(output) == "verified", do: Mix.raise("native store ACL validation")

        _ ->
          Mix.raise("native store ACL creation/validation failed")
      end
    else
      case File.lstat(root) do
        {:error, :enoent} ->
          immutable_directory!(Path.dirname(root))
          File.mkdir!(root)
          File.chmod!(root, 0o700)

        _ ->
          :ok
      end

      %File.Stat{type: :directory, mode: mode} = File.lstat!(root)

      unless Bitwise.band(mode, 0o077) == 0,
        do: Mix.raise("native store must be private to the current user")
    end

    root
  end

  defp immutable_directory!(dir) do
    case File.lstat(dir) do
      {:ok, %File.Stat{type: :directory}} ->
        :ok

      {:error, :enoent} ->
        immutable_directory!(Path.dirname(dir))

        case File.mkdir(dir) do
          :ok -> :ok
          {:error, :eexist} -> immutable_directory!(dir)
          {:error, reason} -> Mix.raise("native installation directory: #{inspect(reason)}")
        end

      _ ->
        Mix.raise("native installation path is not a plain directory")
    end
  end

  defp immutable_file!(path, bytes) do
    case File.lstat(path) do
      {:error, :enoent} ->
        # Parallel consumers publish only complete, synced bytes, without replacement.
        tmp = path <> "." <> Base.url_encode64(:crypto.strong_rand_bytes(12), padding: false)

        try do
          File.write!(tmp, bytes, [:binary, :exclusive, :sync])

          case File.ln(tmp, path) do
            :ok -> :ok
            {:error, :eexist} -> immutable_file!(path, bytes)
            {:error, reason} -> Mix.raise("native asset publication: #{inspect(reason)}")
          end
        after
          File.rm(tmp)
        end

      {:ok, %File.Stat{type: :regular}} ->
        if File.read!(path) == bytes, do: :noop, else: Mix.raise("immutable native asset changed")

      _ ->
        Mix.raise("native asset is not a regular file")
    end
  end

  def source_provenance!(kind) do
    unless kind in ["source", "source-development-signed"], do: Mix.raise("source provenance")
    root = Path.join(Keyword.fetch!(project!(), :sub_source_root), "native")
    files = source_files!(root, "") |> Enum.sort()

    digest =
      Enum.reduce(files, :crypto.hash_init(:sha256), fn relative, context ->
        bytes = File.read!(Path.join(root, relative))

        :crypto.hash_update(context, [
          relative,
          <<0>>,
          Integer.to_string(byte_size(bytes)),
          <<0>>,
          bytes
        ])
      end)
      |> :crypto.hash_final()
      |> Base.encode16(case: :lower)

    %{
      "kind" => "source",
      "source_sha256" => digest,
      "toolchain" => File.read!(Path.join(root, "rust-toolchain")) |> String.trim(),
      "build_id" => "cargo-release"
    }
  end

  defp source_files!(root, relative) do
    dir = Path.join(root, relative)

    Enum.flat_map(File.ls!(dir), fn name ->
      path = Path.join(relative, name)

      case {name, File.lstat!(Path.join(root, path))} do
        {name, %File.Stat{type: :directory}} when name in ["target", ".git"] -> []
        {_, %File.Stat{type: :directory}} -> source_files!(root, path)
        {_, %File.Stat{type: :regular}} -> [String.replace(path, "\\", "/")]
        _ -> Mix.raise("source provenance refuses nonregular native input")
      end
    end)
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
    File.write!(tmp, data, [:binary, :exclusive, :sync])

    try do
      File.rename!(tmp, path)
    after
      File.rm(tmp)
    end
  end
end
