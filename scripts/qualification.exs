# Detached source assembly and installed-consumer witnesses. Routine tests stay
# in their owning checkouts. Cargo owns native resolution and compilation.
defmodule SubBuild.Qualification do
  @moduledoc false
  @root Path.expand("..", __DIR__)
  @projects %{
    sub_host: "core/sub_host",
    sub_agent: "core/sub_agent",
    sub_remote: "apps/sub_remote",
    sub_core: "core/sub_core",
    sub: "apps/sub",
    sub_ind_remote: "apps/sub_ind_remote",
    sub_ind_core: "core/sub_ind_core",
    sub_ind: "apps/sub_ind"
  }
  @closures %{
    sub_host: [:sub_core, :sub_host],
    sub_agent: [:sub_core, :sub_agent],
    sub_remote: [:sub_core, :sub_agent, :sub_remote],
    sub_core: [:sub_core],
    sub: [:sub_core, :sub_host, :sub],
    sub_ind_core: [:sub_core, :sub_ind_core],
    sub_ind_remote: [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote],
    sub_ind: [:sub_core, :sub_host, :sub_ind_core, :sub_ind]
  }
  @native %{sub: "direct", sub_ind: "independent"}
  @shared ~w(core custody interaction wire guardian)
  @package_paths ~w(lib assets guides mix.exs mix.lock .formatter.exs README.md CHANGELOG.md LICENSE NOTICE)
  @signing ~w(scripts/sign.ps1 scripts/dev.ps1 scripts/rustc-sign-wrapper.rs)
  @consumers [
    {"core_only", "Core", :core_consumer, [:sub_core]},
    {"port_only", "SubPort", :sub_port_consumer, [:sub_core, :sub_host, :sub]},
    {"direct_remote", "DirectRemote", :direct_remote_consumer,
     [:sub_core, :sub_agent, :sub_remote]},
    {"remote_only", "Remote", :remote_consumer,
     [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote]},
    {"ind_only", "Independent", :independent_consumer,
     [:sub_core, :sub_host, :sub_ind_core, :sub_ind]},
    {"combined", "Combined", :combined_consumer,
     [
       :sub_core,
       :sub_host,
       :sub_agent,
       :sub_ind_core,
       :sub,
       :sub_ind,
       :sub_remote,
       :sub_ind_remote
     ]}
  ]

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
      workspace!([], [{"MIX_ENV", "test"}])
    end
  end

  defp workspace!(selectors, env) do
    test = [{"SUB_TEST_EVIDENCE", "1"} | env]
    run!("mix", ~w(deps.get --check-locked), @root, test)
    run!("mix", ["ci" | selectors], @root, test)
  end

  defp full!(native, bin, fixture) do
    for args <- [
          ~w(test --locked -p sub-independent -- --ignored),
          ~w(test --locked -p sub-native --features qualification --test custody),
          ~w(build --locked --release -p sub-native --example beam --example startup_fixture),
          ~w(build --locked --release -p sub-agent)
        ] do
      run!("cargo", args, native)
    end

    for name <- ~w(subd subd_ind sub-agent examples/beam examples/startup_fixture),
        do: verify_development!(bin.(name))

    run!("elixir", ["examples/beam.exs", bin.("examples/beam")], native)
    test = [{"MIX_ENV", "test"}, {"SUB_TEST_PEER_BUILD", "1"}]

    workspace!(~w(--include slow --include measurement --include network), test)

    for {script, args} <- [
          {"wire", [bin.("subd")]},
          {"startup", [bin.("subd"), fixture, bin.("subd_ind"), bin.("sub-agent")]}
        ] do
      run!(
        "mix",
        ["run", "--no-start", "../../native/tests/#{script}.exs" | args],
        Path.join(@root, @projects.sub_core),
        test
      )
    end

    releases(fixture)
    sources(fixture)

    IO.puts(
      "Local qualification passed. No-Rust remote installation and two-host authenticated operation remain separate gates."
    )
  end

  # Metadata identifies packages; each separate build supplies its real feature closure.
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

  # One declared source inventory feeds production packages and detached test roots.
  # The owning Mix files carry versions. Only checkout paths are projected away.
  def assemble(destination) do
    destination = Path.expand(destination)
    File.mkdir_p!(Path.dirname(destination))
    File.mkdir!(destination)
    seed = seed!()

    for app <- [
          :sub_core,
          :sub_host,
          :sub_agent,
          :sub_ind_core,
          :sub,
          :sub_ind,
          :sub_remote,
          :sub_ind_remote
        ] do
      package = Path.join(destination, Atom.to_string(app))
      stage_package!(app, package, seed)
      archive!(package, package <> ".tar.gz")
    end

    for consumer <- @consumers, do: stage_consumer!(destination, consumer)
    client = Path.join(destination, "remote-client")
    File.mkdir!(client)

    for app <- [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote] do
      name = Atom.to_string(app)
      File.cp_r!(Path.join(destination, name), Path.join(client, name))
    end

    stage_consumer!(client, Enum.find(@consumers, &(elem(&1, 0) == "remote_only")))

    for name <- ~w(qualification.exs qualify.exs) do
      copy_file!(@root, "scripts/" <> name, client, "scripts/" <> name)
    end

    archive!(client, client <> ".tar.gz")

    IO.puts(
      "Assembled portable source roots, explicit staged consumers and isolated remote-client.tar.gz at #{destination}"
    )
  end

  def sources(fixture \\ nil) do
    fixture = fixture || qualification_fixture!()

    scratch(fn dir ->
      packages = Path.join(dir, "packages")
      assemble(packages)
      unpacked = Path.join(dir, "unpacked")
      File.mkdir!(unpacked)

      for app <- [
            :sub_core,
            :sub_host,
            :sub_agent,
            :sub_ind_core,
            :sub,
            :sub_ind,
            :sub_remote,
            :sub_ind_remote
          ] do
        archive = Path.join(packages, Atom.to_string(app) <> ".tar.gz")
        target = Path.join(unpacked, Atom.to_string(app))
        File.mkdir!(target)

        :ok =
          :erl_tar.extract(String.to_charlist(archive), [
            :compressed,
            {:cwd, String.to_charlist(target)}
          ])

        assert_same_tree!(Path.join(packages, Atom.to_string(app)), target)
      end

      locks =
        for app <- [:sub, :sub_ind], into: %{} do
          path = Path.join([unpacked, Atom.to_string(app), "native/Cargo.lock"])
          {path, File.read!(path)}
        end

      for consumer <- @consumers do
        stage_consumer!(unpacked, consumer)
        {name, module, app, products} = consumer
        root = Path.join([unpacked, "consumers", name])
        compile_consumer!(root)
        if name == "combined", do: clean_products!(root)
        release_consumer!(root, module, app, products, fixture: fixture)
        remove_build!(root)

        for {path, expected} <- locks do
          unless File.read!(path) == expected, do: raise("consumer changed frozen Cargo.lock")
        end
      end

      incompatible_version!(packages)

      for app <- [
            :sub_core,
            :sub_host,
            :sub_agent,
            :sub_ind_core,
            :sub,
            :sub_ind,
            :sub_remote,
            :sub_ind_remote
          ] do
        detached_test!(app, Path.join(dir, "tests-#{app}"))
      end
    end)
  end

  defp seed! do
    native = Path.join(@root, "native")
    lock = File.read!(Path.join(native, "Cargo.lock"))
    metadata = metadata!(native, ~w(--locked --offline))

    unless File.read!(Path.join(native, "Cargo.lock")) == lock,
      do: raise("root Cargo.lock changed")

    %{lock: lock, metadata: metadata}
  end

  defp stage_package!(app, destination, seed) do
    File.mkdir!(destination)
    project = Map.fetch!(@projects, app)
    paths = existing(@root, Enum.map(@package_paths, &Path.join(project, &1)))

    for path <- source_files!(@root, paths) do
      copy_file!(@root, path, destination, Path.relative_to(path, project))
    end

    mix = Path.join(destination, "mix.exs")
    File.write!(mix, portable_mix!(File.read!(mix)))

    if member = @native[app] do
      copy_sources!(
        @root,
        destination,
        native_paths(member, false) ++ ["build_support" | @signing]
      )

      project_native!(Path.join(destination, "native"), member, false, seed)

      scratch(fn repeat ->
        copy_sources!(@root, repeat, native_paths(member, false))
        project_native!(Path.join(repeat, "native"), member, false, seed)

        unless File.read!(Path.join(repeat, "native/Cargo.lock")) ==
                 File.read!(Path.join(destination, "native/Cargo.lock")),
               do: raise("nondeterministic staged Cargo.lock for #{app}")
      end)
    end
  end

  defp native_paths(member, tests?) do
    paths =
      ~w(native/Cargo.lock native/rust-toolchain) ++
        Enum.flat_map(@shared ++ List.wrap(member), fn name ->
          ["native/#{name}/Cargo.toml", "native/#{name}/src"]
        end)

    paths ++ if(tests?, do: ~w(native/tests native/examples), else: [])
  end

  defp project_native!(native, member, tests?, seed) do
    members = @shared ++ List.wrap(member)
    encoded = Enum.map_join(members, ", ", &inspect/1)

    File.write!(
      Path.join(native, "Cargo.toml"),
      "[workspace]\nresolver = \"3\"\nmembers = [#{encoded}]\ndefault-members = [#{encoded}]\n"
    )

    unless tests? do
      for name <- members do
        path = Path.join([native, name, "Cargo.toml"])
        text = File.read!(path)
        # Remove explicit nonproduction targets and dev dependencies. Feature
        # names remain declared for Rust's cfg checking, but cannot be enabled
        # by a removed dev dependency in a production build.
        text = Regex.replace(~r/^\[\[(?:test|example|bench)\]\][^\n]*\n.*?(?=^\[|\z)/ms, text, "")

        text =
          Regex.replace(
            ~r/^\[(?:dev-dependencies|[^\n]*\.dev-dependencies)\][^\n]*\n.*?(?=^\[|\z)/ms,
            text,
            ""
          )

        File.write!(path, text)
      end
    end

    lock_path = Path.join(native, "Cargo.lock")
    File.write!(lock_path, seed.lock)
    root_lock = Path.join(@root, "native/Cargo.lock")

    try do
      # The sole unlocked operation is in a fresh scratch native root. It is
      # offline and may only prune the reviewed seed, never resolve new input.
      projected = metadata!(native, ~w(--offline))
      projected_lock = File.read!(lock_path)
      validate_lock_projection!(seed.metadata, projected, seed.lock, projected_lock)
      expected = Enum.map(members, &if(&1 == "direct", do: "sub-native", else: "sub-" <> &1))
      actual = for p <- projected["packages"], is_nil(p["source"]), do: p["name"]
      unless Enum.sort(actual) == Enum.sort(expected), do: raise("incomplete native projection")
      metadata!(native, ~w(--locked --offline))

      unless File.read!(lock_path) == projected_lock,
        do: raise("frozen staged Cargo.lock changed")
    after
      unless File.read!(root_lock) == seed.lock,
        do: raise("root Cargo.lock changed during projection")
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

  # This reads Cargo's emitted identity/checksum evidence; Cargo above remains
  # the TOML reader and resolver. No dependency graph is inferred from this text.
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

  defp portable_mix!(source) do
    source
    |> Code.string_to_quoted!()
    |> Macro.prewalk(fn
      {:sub_source_root, _} ->
        {:sub_source_root, quote(do: __DIR__)}

      {:{}, meta, [app, requirement, opts]}
      when app in [:sub_core, :sub_host, :sub_agent, :sub_ind_core, :sub_ind] and
             is_binary(requirement) and
             is_list(opts) ->
        unless Keyword.has_key?(opts, :path),
          do: raise("missing explicit development path for #{app}")

        opts = Keyword.drop(opts, [:path, :env])
        if opts == [], do: {app, requirement}, else: {:{}, meta, [app, requirement, opts]}

      other ->
        other
    end)
    |> Macro.to_string()
    |> Kernel.<>("\n")
  end

  defp stage_consumer!(packages, {name, module, app, products}) do
    destination = Path.join([packages, "consumers", name])
    File.mkdir_p!(destination)
    source = "integration/#{name}"

    for path <-
          source_files!(
            @root,
            existing(@root, [source <> "/lib", source <> "/mix.lock", source <> "/README.md"])
          ) do
      copy_file!(@root, path, destination, Path.relative_to(path, source))
    end

    if module in ["Independent", "Combined"] do
      copy_file!(
        @root,
        "integration/support/independent_release.ex",
        destination,
        "lib/sub_consumer_independent.ex"
      )
    end

    File.cp!(Path.join(@root, "scripts/release.exs"), Path.join(destination, "release.exs"))

    dependencies =
      Enum.map(products, fn product ->
        {product, "~> 0.1.0", [path: "../../#{product}", override: true]}
      end)

    File.write!(Path.join(destination, "mix.exs"), """
    Code.require_file("release.exs", __DIR__)
    defmodule #{module}Consumer.MixProject do
      use Mix.Project
      def project do
        [app: #{inspect(app)}, version: "0.1.0", elixir: ">= 1.18.0",
         deps: #{inspect(dependencies)},
         releases: [#{app}: [sub_products: #{inspect(products)},
           steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]]]]
      end
      def application, do: [extra_applications: [:logger]]
    end
    """)
  end

  defp compile_consumer!(root) do
    env = build_environment(root, "prod")
    run!("mix", ~w(deps.get --only prod --check-locked), root, env)
    run!("mix", ~w(compile --warnings-as-errors), root, env)
    run!("mix", ~w(compile --warnings-as-errors), root, env)
  end

  defp incompatible_version!(packages) do
    reviewed =
      for app <- [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote],
          name <- ["mix.exs", "mix.lock"],
          into: %{} do
        path = Path.join([packages, Atom.to_string(app), name])
        {path, File.read!(path)}
      end

    scratch(fn dir ->
      for app <- [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote] do
        name = Atom.to_string(app)
        target = Path.join(dir, name)
        File.mkdir!(target)

        :ok =
          :erl_tar.extract(
            String.to_charlist(Path.join(packages, name <> ".tar.gz")),
            [:compressed, {:cwd, String.to_charlist(target)}]
          )
      end

      project = Path.join(dir, "sub_core/mix.exs")

      {changed, 1} =
        project
        |> File.read!()
        |> Code.string_to_quoted!()
        |> Macro.prewalk(0, fn
          {:version, "0.1.0"}, count -> {{:version, "0.2.0"}, count + 1}
          form, count -> {form, count}
        end)

      File.write!(project, Macro.to_string(changed) <> "\n")
      stage_consumer!(dir, Enum.find(@consumers, &(elem(&1, 0) == "remote_only")))
      consumer = Path.join(dir, "consumers/remote_only")
      env = build_environment(consumer, "prod")
      # Give Mix real .app version evidence in this consumer's isolated build
      # path; an absent app file must not masquerade as a version refusal.
      core = Path.join(dir, "sub_core")
      run!("mix", ~w(deps.get --only prod --check-locked), core, env)
      run!("mix", ~w(compile --warnings-as-errors), core, env)

      # Pass a file path through the Windows batch launcher, never source text.
      check = Path.join(dir, "check_version.exs")

      File.write!(check, """
      Mix.start()
      Mix.Project.in_project(:remote_consumer, ".", fn _ ->
        %{status: {:nomatchvsn, "0.2.0"}, requirement: "~> 0.1.0"} =
          Enum.find(Mix.Dep.cached(), &(&1.app == :sub_core))
      end)
      """)

      run!("elixir", [check], consumer, env)

      # The preceding status comes from Mix's own dependency loader. Exercise
      # ordinary compilation too: it must enforce that status before runtime.
      mix = System.find_executable("mix") || raise "missing executable mix"
      {output, status} = System.cmd(mix, ~w(compile --warnings-as-errors), cd: consumer, env: env)
      IO.write(output)

      if status == 0,
        do: raise("ordinary Mix compilation accepted an incompatible SubCore version")

      IO.puts(
        "SUB_PACKAGE_VERSION_REFUSAL sub_core=0.2.0 required=~>0.1.0 compile_exit=#{status}"
      )

      remove_build!(consumer)
    end)

    for {path, bytes} <- reviewed do
      unless File.read!(path) == bytes, do: raise("version witness changed the reviewed assembly")
    end
  end

  defp clean_products!(root) do
    env = build_environment(root, "prod")

    for {removed, retained} <- [{:sub, :sub_ind}, {:sub_ind, :sub}] do
      priv = Path.join([root, "_build/prod/lib", Atom.to_string(retained), "priv"])
      before = tree_snapshot!(priv)
      run!("mix", ["deps.clean", Atom.to_string(removed), "--build"], root, env)
      after_clean = tree_snapshot!(priv)
      unless before == after_clean, do: raise("cleaning #{removed} changed #{retained}")
      run!("mix", ~w(compile --warnings-as-errors), root, env)
    end
  end

  defp detached_test!(app, destination) do
    File.mkdir!(destination)
    closure = Map.fetch!(@closures, app)

    paths =
      Enum.flat_map(closure, fn product ->
        project = Map.fetch!(@projects, product)

        existing(
          @root,
          Enum.map(
            @package_paths ++ ~w(config test test_fixtures test_support),
            &Path.join(project, &1)
          )
        )
      end) ++ ~w(core/sub_core/test_support scripts/qualification.exs)

    copy_sources!(@root, destination, paths)

    if member = @native[app] do
      copy_sources!(
        @root,
        destination,
        native_paths(member, true) ++ ["build_support" | @signing]
      )

      project_native!(Path.join(destination, "native"), member, true, seed!())
    end

    # Shared codec tests consume the one real corpus, without a native compiler.
    if app == :sub_core,
      do: copy_sources!(@root, destination, ["native/tests/contracts/frames.json"])

    root = Path.join(destination, Map.fetch!(@projects, app))
    env = build_environment(root, "test")
    env = if @native[app], do: env, else: [{"RUSTUP_TOOLCHAIN", "absent"} | env]
    run!("mix", ~w(deps.get --check-locked), root, env)
    run!("mix", ~w(test --warnings-as-errors), root, env)
    remove_build!(root)
  end

  def releases(fixture \\ nil) do
    fixture = fixture || qualification_fixture!()

    for {name, module, app, products} <- @consumers do
      root = Path.join([@root, "integration", name])

      if app == :sub_port_consumer do
        # The external VM-death witness also verifies the checkout release.
        run!("elixir", ["qualify.exs", fixture], root)
      else
        run!("mix", ~w(deps.get --only prod --check-locked), root, [{"MIX_ENV", "prod"}])
        release_consumer!(root, module, app, products, fixture: fixture)
      end
    end
  end

  defp release_consumer!(root, module, app, products, opts) do
    remote? = Keyword.get(opts, :remote?, false)

    scratch(fn dir ->
      release = Path.join(dir, "release")
      run!("mix", ["release", "--path", release], root, build_environment(root, "prod"))
      verify_release!(release, products)

      launcher =
        Path.join([release, "bin", Atom.to_string(app) <> if(windows?(), do: ".bat", else: "")])

      operation =
        cond do
          remote? -> "RemoteConsumer.remote!()"
          module == "SubPort" -> "SubPortConsumer.release_smoke()"
          true -> module <> "Consumer.verify()"
        end

      runtime_env = release_environment()

      runtime_env =
        if remote? do
          names =
            ~w(SUB_AGENT_HOST SUB_AGENT_ADDRESS SUB_AGENT_PORT SUB_AGENT_CERTFILE SUB_AGENT_KEYFILE SUB_AGENT_CACERTFILE SUB_AGENT_PROFILE SUB_AGENT_PROFILE_DIGEST SUB_AGENT_NAMESPACE SUB_AGENT_ANCHOR_FILE SUB_AGENT_STDIN SUB_AGENT_CONTAINMENT SUB_AGENT_ARGS_JSON)

          Map.merge(Map.new(runtime_env), Map.new(names, &{&1, System.get_env(&1)}))
          |> Map.to_list()
        else
          runtime_env
        end

      local =
        if module in ["Independent", "Combined"] do
          fixture = Keyword.fetch!(opts, :fixture)
          local_release_environment!(fixture, dir) |> Map.new()
        else
          %{}
        end

      runtime_env = Map.merge(Map.new(runtime_env), local) |> Map.to_list()
      run!(launcher, ["eval", operation], dir, runtime_env)
      IO.puts("#{module} assembled release and canonical module ownership passed")

      case local["SUB_CONSUMER_EXPECT_PLACEMENT"] do
        "restricted" ->
          # Reservation uncertainty is original authority, even when target
          # creation was refused. Keep its records and this verified release.
          {:retain, "restricted Independent reservation requires reconciliation"}

        "live" ->
          fixture = Keyword.fetch!(opts, :fixture)
          run!(fixture, ["wait-retired", Map.fetch!(local, "SUB_CONSUMER_NAMESPACE_DIR")], dir)

        nil ->
          :ok
      end
    end)
  end

  defp qualification_fixture! do
    native = Path.join(@root, "native")
    target = Path.expand(System.get_env("CARGO_TARGET_DIR", "target"), native)

    run!(
      "cargo",
      ~w(build --release --locked --offline -p sub-native --example startup_fixture --target-dir) ++
        [target],
      native,
      [{"RUSTUP_AUTO_INSTALL", "0"}]
    )

    fixture = Path.join([target, "release", "examples", "startup_fixture" <> suffix()])
    verify_development!(fixture)
    fixture
  end

  defp verify_development!(path) do
    if windows?() and System.get_env("SUB_DEV_SIGNING") == "required" do
      script = System.fetch_env!("SUB_DEV_SIGN_SCRIPT")
      expected = Path.join(@root, "scripts/sign.ps1")

      unless Path.type(script) == :absolute and File.read!(script) == File.read!(expected),
        do: raise("qualification signer differs from approved development input")

      thumbprint = System.fetch_env!("SUB_DEV_SIGN_THUMBPRINT")

      unless Regex.match?(~r/^[0-9A-F]{40}$/, thumbprint),
        do: raise("invalid development signer identity")

      powershell =
        Path.join(
          System.fetch_env!("SystemRoot"),
          "System32/WindowsPowerShell/v1.0/powershell.exe"
        )

      cmd!(
        powershell,
        [
          "-NoProfile",
          "-NonInteractive",
          "-File",
          script,
          "-Path",
          path,
          "-Thumbprint",
          thumbprint,
          "-VerifyOnly"
        ],
        @root
      )
    end

    :ok
  end

  defp local_release_environment!(fixture, root) do
    verify_development!(fixture)

    observation =
      cmd!(fixture, ["independent-placement"], root) |> String.trim() |> JSON.decode!()

    policy = System.get_env("SUB_TEST_PLACEMENT_POLICY", "require-independent")

    unless policy in ["require-independent", "allow-restricted"],
      do: raise("invalid placement policy")

    placement =
      case {windows?(), observation} do
        {false, %{"schema" => 1, "placement" => "supported", "reason" => "linux_reference"} = row}
        when map_size(row) == 3 ->
          "live"

        {true, %{"schema" => 1, "placement" => "supported", "reason" => "outside_jobs"} = row}
        when map_size(row) == 3 ->
          "live"

        {true,
         %{
           "schema" => 1,
           "placement" => "restricted",
           "reason" => "breakaway_denied",
           "os_code" => 5
         } = row}
        when map_size(row) == 4 ->
          "restricted"

        {true, %{"schema" => 1, "placement" => "restricted", "reason" => "residual_job"} = row}
        when map_size(row) == 3 ->
          "restricted"

        _ ->
          raise("invalid Independent placement observation")
      end

    if placement == "restricted" and policy != "allow-restricted",
      do: raise("live Independent release placement unavailable under strict policy")

    namespace = Path.join(root, Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
    endpoint = Path.join([namespace, String.duplicate("0", 32), "socket"])

    unless windows?() or byte_size(endpoint) < 108,
      do: raise("qualification namespace exceeds the Linux socket path bound")

    audit = Path.join(root, "audit")
    records = Path.join(root, "records")
    for path <- [namespace, audit, records], do: run!(fixture, ["private-dir", path], root)

    IO.puts(
      "SUB_RELEASE_PLACEMENT expected=#{placement} policy=#{policy} observation=#{JSON.encode!(observation)}"
    )

    [
      {"SUB_CONSUMER_NAMESPACE_DIR", namespace},
      {"SUB_CONSUMER_AUDIT_DIR", audit},
      {"SUB_CONSUMER_RECORD_DIR", records},
      {"SUB_CONSUMER_EXPECT_PLACEMENT", placement}
    ]
  end

  # Run on the separate client host, with preprovisioned Hex cache and permitted
  # TLS endpoint settings. The service installation is never copied here.
  def remote(root) do
    root = Path.expand(root)

    for tool <- ~w(cargo rustc rustup),
        System.find_executable(tool),
        do: raise("remote-only gate requires #{tool} absent from PATH")

    packages = Path.expand("../..", root)

    for path <- ~w(sub sub_host sub_ind native build_support),
        File.exists?(Path.join(packages, path)),
        do: raise("remote-only client contains forbidden local input #{path}")

    compile_consumer!(root)

    release_consumer!(
      root,
      "Remote",
      :remote_consumer,
      [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote],
      remote?: true
    )
  end

  def verify_release!(release, products) do
    apps = File.ls!(Path.join(release, "lib"))

    for product <- [
          :sub_core,
          :sub_host,
          :sub_agent,
          :sub_ind_core,
          :sub,
          :sub_ind,
          :sub_remote,
          :sub_ind_remote
        ] do
      count = if product in products, do: 1, else: 0
      ^count = Enum.count(apps, &String.starts_with?(&1, "#{product}-"))
    end

    modules = Path.wildcard(Path.join([release, "lib", "*", "ebin", "*.beam"]))

    duplicates =
      modules
      |> Enum.group_by(&Path.basename/1)
      |> Enum.filter(fn {_, paths} -> length(paths) != 1 end)

    unless duplicates == [], do: raise("duplicate compiled module owners: #{inspect(duplicates)}")
  end

  defp build_environment(root, mix_env) do
    env = [
      {"MIX_ENV", mix_env},
      {"MIX_BUILD_PATH", Path.join([root, "_build", mix_env])},
      {"MIX_DEPS_PATH", Path.join(root, "deps")},
      {"CARGO_NET_OFFLINE", "true"},
      {"HEX_OFFLINE", "1"},
      {"SUB_OFFLINE", "1"},
      {"RUSTUP_AUTO_INSTALL", "0"},
      {"SUB_TEST_PEER_BUILD", if(mix_env == "test", do: "1")},
      {"CARGO_TARGET_DIR",
       System.get_env("CARGO_TARGET_DIR") || Path.join(@root, "native/target")}
    ]

    if System.get_env("SUB_DEV_SIGNING") == "required" do
      [
        {"SUB_DEV_CACHE_ROOT",
         System.get_env("SUB_DEV_CACHE_ROOT", Path.join(@root, "native/target/dev-signed"))}
        | env
      ]
    else
      env
    end
  end

  def release_environment do
    System.get_env()
    |> Enum.filter(fn {key, _} ->
      String.starts_with?(
        String.upcase(key),
        ~w(SUB_ MIX_ HEX_ CARGO_ RUST ERL_ ELIXIR_ RELEASE_ BINDIR)
      )
    end)
    |> Enum.map(fn {key, _} -> {key, nil} end)
    |> Map.new()
    |> Map.merge(%{"PATH" => runtime_path(), "RELEASE_DISTRIBUTION" => "none"})
    |> Map.to_list()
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
    for path <- walk!(root, "."), into: %{} do
      full = Path.join(root, path)
      stat = File.lstat!(full)
      mode = if windows?(), do: :windows, else: Bitwise.band(stat.mode, 0o777)
      {path, {stat.type, mode, File.read!(full)}}
    end
  end

  defp metadata!(native, flags) do
    args = ~w(metadata --format-version 1) ++ flags
    cmd!("cargo", args, native, [{"RUSTUP_AUTO_INSTALL", "0"}]) |> JSON.decode!()
  end

  defp existing(root, paths), do: Enum.filter(paths, &File.exists?(Path.join(root, &1)))
  defp windows?, do: match?({:win32, _}, :os.type())
  defp suffix, do: if(windows?(), do: ".exe", else: "")

  defp runtime_path do
    if windows?(),
      do:
        Path.join(System.fetch_env!("SystemRoot"), "System32") <>
          ";" <> System.fetch_env!("SystemRoot"),
      else: "/usr/bin:/bin"
  end

  # Remove build links while their dependency sources still exist. Windows
  # cannot reliably classify a dangling directory link during recursive removal.
  defp remove_build!(root), do: File.rm_rf!(Path.join(root, "_build"))

  defp scratch(fun) do
    base = if windows?(), do: System.tmp_dir!(), else: "/tmp"
    path = Path.join(base, "sq-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower))
    File.mkdir!(path)
    unless windows?(), do: File.chmod!(path, 0o700)

    try do
      case fun.(path) do
        {:retain, reason} = result ->
          IO.warn("Retained qualification authority at #{path}: #{reason}")
          result

        result ->
          File.rm_rf!(path)
          result
      end
    rescue
      error ->
        IO.warn("Preserved failed qualification tree #{path}")
        reraise error, __STACKTRACE__
    catch
      kind, reason ->
        IO.warn("Preserved failed qualification tree #{path}")
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  defp run!(command, args, cwd, env \\ []) do
    IO.puts("==> #{Path.relative_to(cwd, @root)} #{command} #{Enum.join(args, " ")}")
    IO.write(cmd!(command, args, cwd, env))
  end

  defp cmd!(command, args, cwd, env \\ []) do
    exe = if Path.type(command) == :absolute, do: command, else: System.find_executable(command)
    exe = exe || raise "missing executable #{command}"

    if windows?() do
      for value <- [exe, cwd | args],
          Regex.match?(~r/[%!&|<>^"\r\n]/, value),
          do: raise("unsupported Windows qualification path/argument")
    end

    # Structured Cargo/Git stdout never includes diagnostics from stderr.
    case System.cmd(exe, args, cd: cwd, env: env) do
      {output, 0} -> output
      {output, status} -> raise "#{command} exited #{status}:\n#{output}"
    end
  end
end
