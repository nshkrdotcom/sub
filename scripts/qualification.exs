# Workspace and detached-source qualification for Sub (apps/sub + core/*).
defmodule SubBuild.Qualification do
  @moduledoc false
  @root Path.expand("..", __DIR__)
  @workspace_projects ~w(
    core/sub_core
    core/sub_host
    core/sub_agent
    core/sub_ind_core
    apps/sub
    integration/combined
  )
  @package_paths ~w(
    core/sub_core
    core/sub_host
    core/sub_agent
    core/sub_ind_core
    apps/sub
    assets
    build_support
    native
    scripts/sign.ps1
    scripts/dev.ps1
    scripts/rustc-sign-wrapper.rs
    LICENSE
    CHANGELOG.md
    README.md
  )

  def run(scope) when scope in [:routine, :full] do
    native = Path.join(@root, "native")
    target = Path.expand(System.get_env("CARGO_TARGET_DIR", "target"), native)
    System.put_env("CARGO_TARGET_DIR", target)
    System.put_env("RUSTUP_AUTO_INSTALL", "0")
    bin = fn name -> Path.join([target, "release", name <> suffix()]) end
    fixture = bin.("examples/startup_fixture")
    verify_products!(native)

    for {mode, excluded} <- [{"direct", "sub-independent "}, {"independent", "sub-native "}] do
      args = ~w(--locked -p sub-agent --no-default-features --features) ++ [mode]
      tree = cmd!("cargo", ["tree" | args], native, [])
      if tree =~ excluded, do: raise("unexpected #{excluded} in #{mode} agent")
      run!("cargo", ["check" | args], native)
    end

    for args <- [
          ~w(fmt --all --check),
          ~w(clippy --workspace --locked --all-targets -- -D warnings),
          ~w(test --workspace --locked)
        ] do
      run!("cargo", args, native)
    end

    if scope == :full do
      full!(native, bin, fixture)
    else
      run!("mix", ~w(deps.get --check-locked), @root, [{"MIX_ENV", "test"}])
      run!("mix", ~w(ci), @root, [{"MIX_ENV", "test"}])

      run!("mix", ~w(run --no-start ../../examples/all_four.exs), Path.join(@root, "apps/sub"), [
        {"MIX_ENV", "test"}
      ])
    end
  end

  defp full!(native, bin, fixture) do
    for args <- [
          ~w(build --locked --release -p sub-native --bin subd --example startup_fixture),
          ~w(build --locked --release -p sub-independent --bin subd_ind),
          ~w(build --locked --release -p sub-agent --bin sub-agent)
        ] do
      run!("cargo", args, native)
    end

    for binary <- [bin.("subd"), bin.("subd_ind"), bin.("sub-agent"), fixture],
        do: verify_development!(binary)

    run!(
      "cargo",
      ~w(test --locked -p sub-independent -- --ignored --test-threads=1),
      native
    )

    run!(
      "cargo",
      ~w(test --locked -p sub-native --features qualification --test custody),
      native
    )

    run!("mix", ~w(deps.get --check-locked), @root, [{"MIX_ENV", "test"}])
    run!("mix", ~w(format --check-formatted), @root, [{"MIX_ENV", "test"}])

    for project <- @workspace_projects do
      dir = Path.join(@root, project)
      run!("mix", ~w(deps.get --check-locked), dir, [{"MIX_ENV", "test"}])
      run!("mix", ~w(format --check-formatted), dir, [{"MIX_ENV", "test"}])
      env = [{"MIX_ENV", "test"}, {"SUB_TEST_PEER_BUILD", "1"}]

      run!(
        "mix",
        ~w(test --warnings-as-errors --include slow --include measurement --include network),
        dir,
        env
      )
    end

    run!("mix", ~w(run --no-start ../../examples/all_four.exs), Path.join(@root, "apps/sub"), [
      {"MIX_ENV", "test"}
    ])

    core_dir = Path.join(@root, "core/sub_core")

    run!(
      "mix",
      ~w(run --no-start ../../native/tests/wire.exs) ++ [bin.("subd")],
      core_dir,
      [{"MIX_ENV", "test"}]
    )

    run!(
      "mix",
      ~w(run --no-start ../../native/tests/startup.exs) ++
        [bin.("subd"), fixture, bin.("subd_ind"), bin.("sub-agent")],
      core_dir,
      [{"MIX_ENV", "test"}]
    )

    releases(fixture)
    sources(fixture)

    IO.puts(
      "Sub workspace qualification passed (apps/sub + core/*, no-Rust remote_only release, and detached sources)."
    )
  end

  def verify_products!(native) do
    metadata = metadata!(native, ~w(--locked))
    packages = metadata["packages"]
    names = Map.new(packages, &{&1["id"], &1["name"]})
    [%{"dependencies" => []}] = Enum.filter(packages, &(&1["name"] == "sub-core"))
    local = for package <- packages, is_nil(package["source"]), do: package["name"]

    expected =
      ~w(sub-core sub-custody sub-interaction sub-wire sub-guardian sub-native sub-independent sub-agent)

    unless Enum.sort(local) == Enum.sort(expected),
      do: raise("unexpected native workspace: #{inspect(local)}")

    for {product, binary, sibling, watch} <- [
          {"sub-native", "subd", "sub-independent", ["direct-watch"]},
          {"sub-independent", "subd_ind", "sub-native", []}
        ] do
      args =
        ~w(build --locked --offline --release --message-format=json-render-diagnostics -p) ++
          [product, "--bin", binary]

      artifacts =
        for line <- String.split(cmd!("cargo", args, native), "\n", trim: true),
            %{"reason" => "compiler-artifact", "package_id" => id, "features" => features} <- [
              JSON.decode!(line)
            ],
            do: {Map.fetch!(names, id), features}

      forbidden = [sibling | ~w(sub-agent tokio-rustls rustls ring)]
      unexpected = for {name, _} <- artifacts, name in forbidden, do: name
      custody = for {"sub-custody", features} <- artifacts, do: Enum.sort(features)

      test_features =
        for {name, features} <- artifacts,
            Enum.any?(features, &(&1 in ["test-probes", "qualification"])),
            do: name

      unless List.keymember?(artifacts, product, 0) and custody == [watch] and
               unexpected == [] and test_features == [] do
        raise "#{product} production graph rejected: forbidden=#{inspect(unexpected)} custody=#{inspect(custody)} test_features=#{inspect(test_features)}"
      end

      IO.puts("#{product} production feature closure passed")
    end
  end

  def releases(fixture \\ nil) do
    fixture = fixture || qualification_fixture!()
    verify_local_release!(Path.join(@root, "integration/local_consumer"), fixture)
    verify_remote_only_release!(Path.join(@root, "integration/remote_only"))
  end

  def assemble(destination) do
    destination = Path.expand(destination)
    File.mkdir_p!(Path.dirname(destination))
    File.mkdir!(destination)
    pkg = Path.join(destination, "sub")
    copy_sources!(@root, pkg, existing(@root, @package_paths))
    archive!(pkg, pkg <> ".tar.gz")
    IO.puts("Assembled portable Sub source archive (apps/sub + core/*) at #{pkg}.tar.gz")
  end

  def sources(fixture \\ nil) do
    fixture = fixture || qualification_fixture!()

    scratch(fn dir ->
      staged = Path.join(dir, "staged")
      assemble(staged)
      unpacked = Path.join(dir, "unpacked")
      File.mkdir!(unpacked)

      :ok =
        :erl_tar.extract(String.to_charlist(Path.join(staged, "sub.tar.gz")), [
          :compressed,
          {:cwd, String.to_charlist(unpacked)}
        ])

      assert_same_tree!(Path.join(staged, "sub"), unpacked)

      unpacked_app = Path.join(unpacked, "apps/sub")

      # Detached local_consumer against unpacked apps/sub + core/*
      local_dir = Path.join(dir, "local_consumer")
      copy_sources!(@root, local_dir, ["integration/local_consumer", "scripts/release.exs"])
      consumer = Path.join(local_dir, "integration/local_consumer")
      mix_path = Path.join(consumer, "mix.exs")

      mix_txt =
        File.read!(mix_path)
        |> String.replace("path: \"../../apps/sub\"", "path: #{inspect(unpacked_app)}")

      File.write!(mix_path, mix_txt)
      verify_local_release!(consumer, fixture)

      # Detached remote_only with Cargo/rustc/rustup OFF PATH against unpacked apps/sub + core/*
      remote_dir = Path.join(dir, "remote_only")
      copy_sources!(@root, remote_dir, ["integration/remote_only", "scripts/release.exs"])
      rconsumer = Path.join(remote_dir, "integration/remote_only")
      rmix_path = Path.join(rconsumer, "mix.exs")

      rmix_txt =
        File.read!(rmix_path)
        |> String.replace("path: \"../../apps/sub\"", "path: #{inspect(unpacked_app)}")

      File.write!(rmix_path, rmix_txt)
      verify_remote_only_release!(rconsumer)
    end)
  end

  def remote(consumer) do
    verify_remote_only_release!(Path.expand(consumer))
  end

  defp verify_local_release!(dir, fixture) do
    remove_build!(dir)

    extra_env =
      if windows?() and System.get_env("SUB_DEV_SIGNING") == "required" and
           is_nil(System.get_env("SUB_DEV_CACHE_ROOT")) do
        [{"SUB_DEV_CACHE_ROOT", Path.dirname(System.fetch_env!("CARGO_TARGET_DIR"))}]
      else
        []
      end

    env = [{"MIX_ENV", "prod"}, {"HEX_OFFLINE", "1"} | extra_env]
    run!("mix", ~w(deps.get --check-locked), dir, env)
    run!("mix", ~w(release --overwrite), dir, env)

    rel_bin =
      Path.join([
        dir,
        "_build/prod/rel/local_consumer/bin/local_consumer" <>
          if(windows?(), do: ".bat", else: "")
      ])

    base = if windows?(), do: Path.expand(System.tmp_dir!()), else: "/tmp"
    ns_hex = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    ns_dir = Path.join(base, ns_hex)
    audit_dir = Path.join(base, "sub-audit-" <> ns_hex)

    try do
      for p <- [ns_dir, audit_dir] do
        run!(fixture, ["private-dir", p], dir)
      end

      eval = "LocalConsumer.ReleaseCheck.run(#{inspect(ns_dir)}, #{inspect(audit_dir)})"
      out = cmd!(rel_bin, ["eval", eval], dir, release_environment())
      unless out =~ "LOCAL_CONSUMER_RELEASE_OK", do: raise("local release check failed: #{out}")
    after
      System.cmd(fixture, ["wait-retired", ns_dir], cd: dir, stderr_to_stdout: true)
      File.rm_rf!(ns_dir)
      File.rm_rf!(audit_dir)
    end

    IO.puts("PASS: local_consumer release verified (subd + subd_ind)")
  end

  defp verify_remote_only_release!(dir) do
    remove_build!(dir)
    no_rust_path = strip_rust_from_path()
    env = [{"MIX_ENV", "prod"}, {"HEX_OFFLINE", "1"}, {"PATH", no_rust_path}]
    run!("mix", ~w(deps.get --check-locked), dir, env)
    run!("mix", ~w(release --overwrite), dir, env)

    rel_bin =
      Path.join([
        dir,
        "_build/prod/rel/remote_consumer/bin/remote_consumer" <>
          if(windows?(), do: ".bat", else: "")
      ])

    out =
      cmd!(rel_bin, ["eval", "RemoteConsumer.ReleaseCheck.run()"], dir, [
        {"PATH", no_rust_path} | release_environment()
      ])

    unless out =~ "REMOTE_ONLY_RELEASE_OK", do: raise("remote_only release check failed: #{out}")

    IO.puts(
      "PASS: remote_only release verified with Cargo/rustc/rustup OFF PATH (zero native binaries)"
    )
  end

  defp strip_rust_from_path do
    sep = if windows?(), do: ";", else: ":"
    tools = if windows?(), do: ~w(cargo.exe rustc.exe rustup.exe), else: ~w(cargo rustc rustup)

    System.get_env("PATH", "")
    |> String.split(sep, trim: true)
    |> Enum.reject(fn entry -> Enum.any?(tools, &File.regular?(Path.join(entry, &1))) end)
    |> Enum.join(sep)
  end

  defp qualification_fixture! do
    native = Path.join(@root, "native")
    target = Path.expand(System.get_env("CARGO_TARGET_DIR", "target"), native)
    path = Path.join([target, "release/examples/startup_fixture" <> suffix()])

    unless File.regular?(path) do
      run!("cargo", ~w(build --locked --release -p sub-native --example startup_fixture), native)
    end

    path
  end

  defp verify_development!(path) do
    if windows?() and System.get_env("SUB_DEV_SIGNING") == "required" do
      script = System.fetch_env!("SUB_DEV_SIGN_SCRIPT")
      thumb = System.fetch_env!("SUB_DEV_SIGN_THUMBPRINT")

      ps =
        Path.join(
          System.get_env("SystemRoot", ""),
          "System32/WindowsPowerShell/v1.0/powershell.exe"
        )

      run!(
        ps,
        [
          "-NoProfile",
          "-NonInteractive",
          "-File",
          script,
          "-Path",
          path,
          "-Thumbprint",
          thumb,
          "-VerifyOnly"
        ],
        @root
      )
    else
      :ok
    end
  end

  def validate_lock_projection!(seed, projected, seed_lock, projected_lock) do
    identities = fn metadata ->
      for p <- metadata["packages"],
          not is_nil(p["source"]),
          into: MapSet.new(),
          do: {p["name"], p["version"], p["source"]}
    end

    unless MapSet.subset?(identities.(projected), identities.(seed)),
      do: raise("staged resolution introduced or replaced an external package")

    checksums = registry_checksums!(seed_lock)
    staged = registry_checksums!(projected_lock)

    for {_, _, source} = identity <- identities.(projected),
        String.starts_with?(source, "registry+") do
      with {:ok, checksum} <- Map.fetch(staged, identity),
           {:ok, ^checksum} <- Map.fetch(checksums, identity) do
        :ok
      else
        _ -> raise("staged checksum differs from the root seed: #{inspect(identity)}")
      end
    end

    for {identity, checksum} <- staged do
      unless Map.fetch(checksums, identity) == {:ok, checksum},
        do: raise("staged checksum differs from the root seed: #{inspect(identity)}")
    end

    :ok
  end

  defp registry_checksums!(lock) do
    for [_, block] <- Regex.scan(~r/\[\[package\]\]\n(.*?)(?=\n\[\[package\]\]|\z)/s, lock),
        String.contains?(block, "\nsource = \"registry+"),
        into: %{} do
      get = fn key ->
        [_, value] = Regex.run(Regex.compile!("^" <> key <> " = (\\\"[^\\\"]*\\\")$", "m"), block)
        JSON.decode!(value)
      end

      {{get.("name"), get.("version"), get.("source")}, get.("checksum")}
    end
  end

  def copy_sources!(root, destination, paths) do
    for path <- source_files!(root, paths), do: copy_file!(root, path, destination, path)
    :ok
  end

  defp source_files!(root, paths) do
    paths = Enum.uniq(paths)

    files =
      if File.dir?(Path.join(root, ".git")) do
        cmd!(
          "git",
          ["ls-files", "--cached", "--others", "--exclude-standard", "-z", "--" | paths],
          root,
          [{"GIT_OPTIONAL_LOCKS", "0"}]
        )
        |> String.split(<<0>>, trim: true)
      else
        Enum.flat_map(paths, fn path -> walk!(root, path) end)
      end

    files
    |> Enum.uniq()
    |> Enum.sort()
    |> Enum.filter(fn path ->
      case File.lstat(Path.join(root, path)) do
        {:ok, %File.Stat{type: :regular}} -> true
        {:error, reason} when reason in [:enoent, :enotdir] -> false
        _ -> raise "source projection requires a regular file: #{path}"
      end
    end)
  end

  defp walk!(root, relative) do
    case File.lstat(Path.join(root, relative)) do
      {:ok, %File.Stat{type: :directory}} ->
        for name <- File.ls!(Path.join(root, relative)),
            file <- walk!(root, Path.join(relative, name)),
            do: file

      {:ok, %File.Stat{type: :regular}} ->
        [relative]

      {:error, :enoent} ->
        []

      _ ->
        raise "source projection requires a regular file: #{relative}"
    end
  end

  defp copy_file!(root, source, destination, relative) do
    target = Path.join(destination, relative)
    File.mkdir_p!(Path.dirname(target))
    File.cp!(Path.join(root, source), target)

    unless windows?(),
      do: File.chmod!(target, Bitwise.band(File.stat!(Path.join(root, source)).mode, 0o777))
  end

  defp archive!(source, destination) do
    entries =
      for path <- walk!(source, "."),
          do:
            {String.to_charlist(Path.relative_to(path, ".")),
             String.to_charlist(Path.join(source, path))}

    :ok = :erl_tar.create(String.to_charlist(destination), entries, [:compressed])
  end

  defp assert_same_tree!(left, right) do
    unless tree_snapshot!(left) == tree_snapshot!(right),
      do: raise("independent source unpack differs")
  end

  defp tree_snapshot!(root) do
    for path <- walk!(root, ".") |> Enum.sort() do
      full = Path.join(root, path)
      {Path.relative_to(path, "."), :crypto.hash(:sha256, File.read!(full))}
    end
  end

  defp metadata!(native, flags) do
    cmd!("cargo", ["metadata", "--format-version", "1" | flags], native) |> JSON.decode!()
  end

  defp existing(root, paths), do: Enum.filter(paths, &File.exists?(Path.join(root, &1)))
  defp windows?, do: match?({:win32, _}, :os.type())
  defp suffix, do: if(windows?(), do: ".exe", else: "")
  defp remove_build!(root), do: File.rm_rf!(Path.join(root, "_build"))
  defp release_environment, do: [{"RELEASE_DISTRIBUTION", "none"}]

  defp scratch(fun) do
    base =
      Path.join(
        System.tmp_dir!(),
        "sub-qual-" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
      )

    File.mkdir_p!(base)

    try do
      fun.(base)
    after
      File.rm_rf!(base)
    end
  end

  defp run!(command, args, cwd, env \\ []) do
    {exe, resolved_args} = resolve_command(command, args)

    {_, code} =
      System.cmd(exe, resolved_args,
        cd: cwd,
        env: env,
        into: IO.stream(:stdio, :line),
        stderr_to_stdout: true
      )

    if code != 0, do: raise("#{command} #{Enum.join(args, " ")} failed with status #{code}")
  end

  defp cmd!(command, args, cwd, env \\ []) do
    {exe, resolved_args} = resolve_command(command, args)
    {out, code} = System.cmd(exe, resolved_args, cd: cwd, env: env)

    if code != 0,
      do: raise("#{command} #{Enum.join(args, " ")} failed with status #{code}:\n#{out}")

    out
  end

  defp resolve_command(command, args) do
    if windows?() and command in ["mix", "elixir"] do
      {System.find_executable(command <> ".bat") || command <> ".bat", args}
    else
      {command, args}
    end
  end
end
