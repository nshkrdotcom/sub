# Workspace and detached-source qualification for Sub (apps/sub + core/*).
defmodule SubBuild.Qualification do
  @moduledoc false
  @root Path.expand("..", __DIR__)
  @capture Path.join(@root, "build_support/capture_command.py")
  @external_resource @capture

  defmodule Command do
    @moduledoc false
    @source Path.expand("../build_support/command.exs", __DIR__)
    @external_resource @source
    {body, _binding} = Code.eval_file(@source)
    Code.eval_quoted(body, [], __ENV__)
  end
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
    scripts/release.exs
    scripts/sign.ps1
    scripts/dev.ps1
    scripts/installation.ps1
    scripts/release-sign.ps1
    scripts/signature-fixtures.ps1
    scripts/native_bundle.exs
    scripts/native_bundle_merge.exs
    scripts/package_witness.exs
    scripts/rustc-sign-wrapper.rs
    LICENSE
    CHANGELOG.md
    README.md
  )

  def run(scope, opts \\ []) when scope in [:routine, :full] do
    System.put_env("SUB_DEPENDENCIES", "checkout")
    System.put_env("SUB_NATIVE_MODE", "source")
    native = Path.join(@root, "native")
    target = System.fetch_env!("CARGO_TARGET_DIR") |> Path.expand()
    System.put_env("CARGO_TARGET_DIR", target)
    System.put_env("RUSTUP_AUTO_INSTALL", "0")
    triple = qualification_target!(native)
    bin = fn name -> Path.join([target, triple, "release", name <> suffix()]) end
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
          ~w(test --workspace --locked),
      ~w(test --locked -p sub-native --no-default-features --lib),
      ~w(test --locked -p sub-independent --no-default-features --lib)
        ] do
      run!("cargo", args, native)
    end

    if scope == :full do
      full!(native, bin, fixture, opts)
    else
      run!("mix", ~w(deps.get --check-locked), @root, [{"MIX_ENV", "test"}])
      run!("mix", ~w(ci), @root, [{"MIX_ENV", "test"}])

      run!("mix", ~w(run --no-start ../../examples/all_four.exs), Path.join(@root, "apps/sub"), [
        {"MIX_ENV", "test"}
      ])
    end
  end

  defp full!(native, bin, fixture, opts) do
    for args <- [
          ~w(build --locked --release -p sub-native --bin subd --example startup_fixture --example beam),
          ~w(build --locked --release -p sub-independent --bin subd_ind),
          ~w(build --locked --release -p sub-agent --bin sub-agent)
        ] do
      run!("cargo", args, native)
    end

    for binary <- [
          bin.("subd"),
          bin.("subd_ind"),
          bin.("sub-agent"),
          fixture,
          bin.("examples/beam")
        ],
        do: verify_development!(binary)

    run!(
      "cargo",
      ~w(test --locked -p sub-independent -- --ignored),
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

    run!("elixir", ["examples/beam.exs", bin.("examples/beam")], native)
    releases(fixture)
    sources(fixture)
    packages!(Keyword.fetch!(opts, :package_artifacts), Keyword.fetch!(opts, :package_results))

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
        ], variant <- [:full, :lean] do
      args =
        ~w(build --locked --offline --release --message-format=json-render-diagnostics -p) ++
          [product, "--bin", binary] ++ if(variant == :lean, do: ["--no-default-features"], else: [])

      artifacts =
        for line <- String.split(cmd!("cargo", args, native), "\n", trim: true),
            %{"reason" => "compiler-artifact", "package_id" => id, "features" => features} <- [
              JSON.decode!(line)
            ],
            do: {Map.fetch!(names, id), features}

      forbidden = [sibling | ~w(sub-agent tokio-rustls rustls ring)] ++
        if(variant == :lean, do: ["sub-interaction"], else: [])
      unexpected = for {name, _} <- artifacts, name in forbidden, do: name
      custody = for {"sub-custody", features} <- artifacts, do: Enum.sort(features)

      test_features =
        for {name, features} <- artifacts,
            Enum.any?(features, &(&1 in ["test-probes", "qualification"])),
            do: name

      managed = List.keymember?(artifacts, "sub-interaction", 0)
      unless List.keymember?(artifacts, product, 0) and custody == [watch] and
               managed == (variant == :full) and unexpected == [] and test_features == [] do
        raise "#{product} production graph rejected: forbidden=#{inspect(unexpected)} custody=#{inspect(custody)} test_features=#{inspect(test_features)}"
      end

      IO.puts("#{product} #{variant} production compiler-artifact closure passed")
      %{product: product, variant: to_string(variant), binary: binary,
        compiled: Enum.map(artifacts, fn {name, features} -> %{package: name, features: Enum.sort(features)} end),
        forbidden: forbidden, custody_features: custody, interaction_present: managed}
    end
  end

  @doc false
  def evidence_command!(command, args, cwd, env \\ []), do: cmd!(command, args, cwd, env)

  # DIST-C05 has one cross-repository owner. A portable source tar and a
  # successful package-create command are distinct evidence, never this gate.
  def packages_prepare(inputs, output, capsule) do
    repositories = Path.dirname(@root)
    coordinator = Path.join([repositories, "snakepit", "integration", "contracts"])
    unless File.regular?(inputs), do: raise("missing reviewed package input: #{inputs}")
    unless Enum.all?([inputs, output, capsule], &(Path.type(&1) == :absolute)),
      do: raise("package input, preparation and capsule paths must be absolute")
    env = [{"SUB_DEPENDENCIES", "packages"}]
    run!("mix", ["snakepit.packages", "prepare", "--repositories", repositories,
      "--inputs", Path.expand(inputs), "--output", output], coordinator, env)
    run!("mix", ["snakepit.packages", "export", "--artifacts", Path.join(output, "artifacts.json"),
      "--output", capsule], coordinator, env)
    IO.puts("Package capsule exported. Run its coordinator on a source-inaccessible artifact worker; preparation is not qualification.")
  end

  defp packages!(artifacts, results) do
    repositories = Path.dirname(@root)
    coordinator = Path.join([repositories, "snakepit", "integration", "contracts"])
    unless Enum.all?([artifacts, results], &(Path.type(&1) == :absolute and File.regular?(&1))),
      do: raise("full qualification requires actual artifact-worker artifacts.json and results.json")
    run!("mix", ["snakepit.packages", "check-result", "--artifacts", artifacts,
      "--results", results, "--repositories", repositories], coordinator, [{"SUB_DEPENDENCIES", "packages"}])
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

      copy_sources!(@root, unpacked, ~w(integration/local_consumer integration/remote_only))
      verify_local_release!(Path.join(unpacked, "integration/local_consumer"), fixture)
      verify_remote_only_release!(Path.join(unpacked, "integration/remote_only"))

      unless File.read!(Path.join(unpacked, "native/Cargo.lock")) ==
               File.read!(Path.join(@root, "native/Cargo.lock")),
             do: raise("detached build changed the workspace lock")
    end)
  end

  def remote(consumer) do
    verify_remote_only_release!(Path.expand(consumer))
  end

  defp verify_local_release!(dir, fixture) do
    build = fresh_output!("local-release-build")

    extra_env =
      if windows?() and System.get_env("SUB_DEV_SIGNING") == "required" and
           is_nil(System.get_env("SUB_DEV_CACHE_ROOT")) do
        [{"SUB_DEV_CACHE_ROOT", Path.dirname(System.fetch_env!("CARGO_TARGET_DIR"))}]
      else
        []
      end

    env = [{"MIX_ENV", "prod"}, {"HEX_OFFLINE", "1"}, {"MIX_BUILD_PATH", build} | extra_env]
    run!("mix", ~w(deps.get --check-locked), dir, env)
    run!("mix", ~w(release --overwrite), dir, env)

    rel_bin =
      Path.join([
        build,
        "rel/local_consumer/bin/local_consumer" <>
          if(windows?(), do: ".bat", else: "")
      ])

    base = if windows?(), do: Path.expand(System.tmp_dir!()), else: "/tmp"
    ns_hex = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    ns_dir = Path.join(base, ns_hex)
    audit_dir = Path.join(base, "sub-audit-" <> ns_hex)

    placement = release_placement!(fixture, dir)

    try do
      for p <- [ns_dir, audit_dir], do: run!(fixture, ["private-dir", p], dir)

      eval =
        "LocalConsumer.ReleaseCheck.run(#{inspect(ns_dir)}, #{inspect(audit_dir)}, #{inspect(placement)})"

      eval_path = Path.join(build, "release-check.exs")
      File.write!(eval_path, eval <> "\n", [:exclusive, :sync])
      out = cmd!(rel_bin, ["eval", "Code.eval_file(System.get_env(~s(SUB_QUAL_SCRIPT)))"], dir,
        [{"SUB_QUAL_SCRIPT", eval_path} | release_environment()])
      unless out =~ "LOCAL_CONSUMER_RELEASE_OK", do: raise("local release check failed: #{out}")

      if placement == :supported do
        run!(fixture, ["wait-retired", ns_dir], dir)
        File.rm_rf!(ns_dir)
        File.rm_rf!(audit_dir)
      else
        IO.puts(
          "Restricted placement refusal verified. Retained reservation at #{ns_dir} and #{audit_dir}"
        )
      end
    rescue
      e ->
        IO.puts(:stderr, "Check retained qualification state at #{ns_dir} and #{audit_dir}")
        reraise e, __STACKTRACE__
    end

    IO.puts("PASS: local_consumer release verified (#{placement})")

    # Transition the same compiled dependency to remote mode without a clean build.
    run!("mix", ~w(deps.compile sub --force), dir, [
      {"SUB_NATIVE_MODE", "none"},
      {"PATH", strip_rust_from_path()} | env
    ])

    priv = Path.join(build, "lib/sub/priv")

    for name <- ~w(native manifests test-fixtures installed-subd.json installed-subd_ind.json),
        File.exists?(Path.join(priv, name)),
        do: raise("native opt-out left #{name}")
  end

  defp release_placement!(fixture, dir) do
    observation = cmd!(fixture, ["independent-placement"], dir) |> JSON.decode!()
    policy = System.get_env("SUB_TEST_PLACEMENT_POLICY", "require-independent")

    unless policy in ~w(require-independent allow-restricted),
      do: raise("invalid placement policy")

    case {windows?(), policy, observation} do
      {false, _,
       %{"schema" => 1, "placement" => "supported", "reason" => "linux_reference"} = row}
      when map_size(row) == 3 ->
        :supported

      {true, _, %{"schema" => 1, "placement" => "supported", "reason" => "outside_jobs"} = row}
      when map_size(row) == 3 ->
        :supported

      {true, "allow-restricted",
       %{
         "schema" => 1,
         "placement" => "restricted",
         "reason" => "breakaway_denied",
         "os_code" => 5
       } = row}
      when map_size(row) == 4 ->
        :restricted

      {true, "allow-restricted",
       %{"schema" => 1, "placement" => "restricted", "reason" => "residual_job"} = row}
      when map_size(row) == 3 ->
        :restricted

      _ ->
        raise("unexpected release placement: #{inspect(observation)}")
    end
  end

  defp verify_remote_only_release!(dir) do
    build = fresh_output!("remote-release-build")
    no_rust_path = strip_rust_from_path()
    env = [{"MIX_ENV", "prod"}, {"HEX_OFFLINE", "1"}, {"PATH", no_rust_path}, {"MIX_BUILD_PATH", build}]
    run!("mix", ~w(deps.get --check-locked), dir, env)
    run!("mix", ~w(release --overwrite), dir, env)

    rel_bin =
      Path.join([
        build,
        "rel/remote_consumer/bin/remote_consumer" <>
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
    target = System.fetch_env!("CARGO_TARGET_DIR") |> Path.expand()
    System.put_env("CARGO_TARGET_DIR", target)
    triple = qualification_target!(native)
    expected = Path.join([target, triple, "release/examples/startup_fixture" <> suffix()])
    # Always ask the selected Cargo to establish this source's current artifact;
    # an old executable in a default or alternate-target directory is not input.
    output = cmd!("cargo", ~w(build --locked --offline --release --message-format=json-render-diagnostics -p sub-native --example startup_fixture), native)
    [actual] = for line <- String.split(output, "\n", trim: true),
      %{"reason" => "compiler-artifact", "target" => %{"name" => "startup_fixture", "kind" => kinds}, "executable" => path} <- [JSON.decode!(line)],
      "example" in kinds and is_binary(path), do: Path.expand(path)
    unless actual == expected and File.regular?(actual), do: raise("startup fixture compiler-artifact route differs from selected native target")
    actual
  end

  defp qualification_target!(native) do
    version = cmd!("rustc", ["--version", "--verbose"], native)
    unless Regex.match?(~r/\Arustc 1\.98\.0(?:\s|\z)/, version), do: raise("qualification requires actual Rust1.98.0")
    [_, host] = Regex.run(~r/^host: ([^\s]+)$/m, version)
    unless host in ~w(x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-pc-windows-msvc aarch64-pc-windows-msvc),
      do: raise("unsupported qualification native target")
    selected = System.get_env("CARGO_BUILD_TARGET", host)
    unless selected == host, do: raise("qualification cannot substitute a cross target for its actual Rust host")
    System.put_env("CARGO_BUILD_TARGET", selected)
    selected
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

  def copy_sources!(root, destination, paths) do
    for path <- source_files!(root, paths), do: copy_file!(root, path, destination, path)
    :ok
  end

  defp source_files!(root, paths) do
    paths = Enum.uniq(paths)

    files =
      if File.exists?(Path.join(root, ".git")) do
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
  defp release_environment, do: [{"RELEASE_DISTRIBUTION", "none"}]

  defp scratch(fun) do
    # Keep both successful and failed observations. A logical tool failure is
    # not authority to remove a tree that may still own native work or debt.
    fun.(fresh_output!("source-consumer"))
  end

  defp run!(command, args, cwd, env \\ []) do
    {exe, resolved_args} = resolve_command(command, args)
    output = if command == "cargo" do
      cargo_output!(exe, resolved_args, cwd, env)
    else
      Command.run!(exe, resolved_args, cd: cwd, env: env,
        audit: Path.join(output_root!(), "commands"), timeout: 1_800_000, max_output: 8_388_608).output
    end
    IO.binwrite(output)
    :ok
  end

  defp cmd!(command, args, cwd, env \\ []) do
    {exe, resolved_args} = resolve_command(command, args)
    if command == "cargo" do
      cargo_output!(exe, resolved_args, cwd, env)
    else
      Command.run!(exe, resolved_args, cd: cwd, env: env,
        audit: Path.join(output_root!(), "commands"), timeout: 1_800_000, max_output: 8_388_608).output
    end
  end

  defp resolve_command(command, args) do
    command = case command do
      "cargo" -> System.get_env("SUB_QUALIFICATION_CARGO") || command
      "rustc" -> System.get_env("RUSTC") || command
      name -> name
    end
    executable = System.find_executable(command) ||
      (if windows?(), do: System.find_executable(command <> ".bat")) ||
      raise("required qualification tool unavailable: #{command}")
    if windows?() and String.downcase(Path.extname(executable)) in [".bat", ".cmd"] do
      for argument <- [executable | args] do
        if String.contains?(argument, ["\"", "%", "!", "^", "&", "|", "<", ">", "\r", "\n"]),
          do: raise("Windows command arguments require metacharacter-free paths and file inputs")
      end
      script = "\"" <> Enum.map_join([executable | args], " ", &("\"" <> &1 <> "\"")) <> "\""
      if byte_size(script) > 8191, do: raise("Windows command-script input exceeds its bound")
      {System.find_executable("cmd.exe") || raise("Windows command processor unavailable"), ["/D", "/S", "/C", script]}
    else
      {executable, args}
    end
  end

  defp cargo_output!(executable, args, cwd, env) do
    ending = System.monotonic_time(:millisecond) + 1_800_000
    :ok = Command.Lane.ensure_admission!(ending)
    audit = Path.join(output_root!(), "commands")
    File.mkdir_p!(audit)
    id = "cargo-" <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    path = fn suffix -> Path.join(audit, id <> suffix) end
    python = System.fetch_env!("SUB_QUALIFICATION_PYTHON")
    unless Path.type(python) == :absolute, do: raise("select the actual Python 3.13 executable")
    helper = bounded_regular!(@capture, 1_048_576)
    input = %{schema: "snake.packages.command/1", executable: executable, args: args,
      cwd: cwd, environment: Map.new(env), timeout_ms: 1_800_000, limit: 8_388_608,
      stdout: path.(".stdout"), stderr: path.(".stderr"), receipt: path.(".result.json")}
    encoded = JSON.encode!(input)
    if byte_size(encoded) > 65_536, do: raise("Cargo machine command input exceeds bound")
    File.write!(path.(".input.json"), encoded, [:exclusive, :sync])
    retirement_key = {__MODULE__, :machine_child_retired}
    Process.put(retirement_key, false)
    try do
      outer = Command.run!(python, ["-I", "-B", @capture, path.(".input.json")], cd: cwd,
        audit: audit, timeout: 1_800_000, deadline: ending, max_output: 8_388_608,
        retirement_check: fn owner ->
          child = path.(".result.json") |> bounded_regular!(65_536) |> command_json!()
          true = Enum.sort(Map.keys(child)) == ~w(acquisition_intent attempt channels descendant_cessation elapsed_ms executable_sha256 exit failure input_sha256 original_timeout_ms os_pid owner_pid root_exit_observed schema state)
          true = child["schema"] == "snake.packages.command-result/1" and child["input_sha256"] == sha(encoded)
          true = bounded_regular!(path.(".input.json"), 65_536) == encoded
          true = child["owner_pid"] == owner.os_pid and child["root_exit_observed"] == true
          true = is_integer(child["exit"]) and is_integer(child["os_pid"]) and child["os_pid"] > 0
          true = child["acquisition_intent"] == path.(".result.json.acquisition-intent.json")
          true = child["original_timeout_ms"] == 1_800_000 and bounded_regular!(@capture, 1_048_576) == helper
          :ok
        end)
      result_bytes = bounded_regular!(path.(".result.json"), 65_536)
      result = command_json!(result_bytes)
      unless result["schema"] == "snake.packages.command-result/1" and
        result["input_sha256"] == sha(encoded) and bounded_regular!(@capture, 1_048_576) == helper,
        do: raise("Cargo command helper/input identity changed")
      if result["root_exit_observed"] == true and is_integer(result["exit"]),
        do: Process.put(retirement_key, true)
      unless result["state"] == "exited" and result["exit"] == 0 and result["root_exit_observed"] == true,
        do: raise("Cargo machine command failed; retain #{path.(".result.json")}")
      channels = Map.new(~w(stdout stderr), fn channel ->
        body = bounded_regular!(path.("." <> channel), 8_388_608)
        pin = result["channels"][channel]
        unless pin["path"] == path.("." <> channel) and pin["sha256"] == sha(body) and pin["bytes"] == byte_size(body),
          do: raise("Cargo #{channel} commitment mismatch")
        {channel, body}
      end)
      File.write!(path.(".join.json"), JSON.encode!(%{helper_sha256: sha(helper),
        input_sha256: sha(encoded), result_sha256: sha(result_bytes), helper_command_id: outer.command_id,
        helper_owner_down_observed: outer.owner_down_observed}), [:exclusive, :sync])
      IO.binwrite(:stderr, channels["stderr"])
      channels["stdout"]
    catch
      kind, reason ->
        unless Process.get(retirement_key), do: Process.put({Command, :unresolved}, id)
        :erlang.raise(kind, reason, __STACKTRACE__)
    after
      Process.delete(retirement_key)
    end
  end

  defp command_json!(bytes) do
    {value, _, rest} = :json.decode(bytes, nil, %{null: nil, object_start: fn _ -> %{} end,
      object_push: fn key, value, acc -> false = Map.has_key?(acc, key); Map.put(acc, key, value) end,
      object_finish: fn object, acc -> {object, acc} end})
    true = String.trim(rest) == ""
    value
  end

  defp bounded_regular!(path, limit) do
    %File.Stat{type: :regular, size: size} = File.lstat!(path)
    unless size <= limit, do: raise("qualification evidence exceeds bound")
    File.open!(path, [:read, :binary], fn io ->
      body = case IO.binread(io, limit + 1) do :eof -> ""; bytes -> bytes end
      unless is_binary(body) and byte_size(body) == size, do: raise("qualification evidence changed during bounded read")
      body
    end)
  end
  defp sha(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
  defp fresh_output!(label) do
    path = Path.join(output_root!(), label <> "-" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower))
    File.mkdir!(path)
    path
  end
  defp output_root! do
    case Process.get({__MODULE__, :output}) do
      nil ->
        path = System.get_env("SUB_QUALIFICATION_OUTPUT") ||
          Path.join(System.tmp_dir!(), "sub-qual-" <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
        unless Path.type(path) == :absolute, do: raise("qualification output must be a fresh absolute directory")
        if path == @root or String.starts_with?(Path.expand(path), @root <> "/"),
          do: raise("qualification evidence must be outside governed source")
        File.mkdir_p!(Path.dirname(path))
        File.mkdir!(path)
        Process.put({__MODULE__, :output}, path)
        IO.puts("Retaining Sub qualification evidence at #{path}")
        path
      path -> path
    end
  end
end
