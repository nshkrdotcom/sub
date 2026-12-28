# Special-case source isolation and assembled release witnesses. Normal tests
# run in the owning checkouts; these are never part of the default suite.
defmodule SubBuild.Qualification do
  @moduledoc false
  @root Path.expand("..", __DIR__)
  @core "core/sub_core"
  @native ~w(native/Cargo.toml native/Cargo.lock native/rust-toolchain native/core native/platform native/examples native/direct/Cargo.toml native/independent/Cargo.toml native/agent/Cargo.toml)

  def all do
    native = Path.join(@root, "native")
    target = Path.expand(System.get_env("CARGO_TARGET_DIR", "target"), native)
    System.put_env("CARGO_TARGET_DIR", target)

    bin = fn name ->
      Path.join([target, "release", name <> if(windows?(), do: ".exe", else: "")])
    end

    fixture = bin.("examples/startup_fixture")

    verify_products!(native)

    for args <- [
          ~w(fmt --all --check),
          ~w(clippy --workspace --locked --all-targets -- -D warnings),
          ~w(test --workspace --locked -- --include-ignored),
          ~w(test --locked -p sub-native --features qualification --test custody),
          ~w(build --locked --release -p sub-native --example beam --example startup_fixture),
          ~w(build --locked --release -p sub-agent)
        ] do
      run!("cargo", args, native)
    end

    run!("elixir", ["examples/beam.exs", bin.("examples/beam")], native)
    test = [{"MIX_ENV", "test"}, {"SUB_TEST_PEER_BUILD", "1"}, {"SUB_TEST_EVIDENCE", "1"}]
    run!("mix", ~w(deps.get --check-locked), @root, test)
    run!("mix", ~w(ci --include slow --include measurement --include network), @root, test)

    for {script, args} <- [
          {"wire", [bin.("subd")]},
          {"startup", [bin.("subd"), fixture, bin.("subd_ind")]}
        ] do
      run!(
        "mix",
        ["run", "--no-start", "../../native/tests/#{script}.exs" | args],
        Path.join(@root, @core),
        test
      )
    end

    run!(
      "mix",
      ~w(deps.get --only prod --check-locked),
      Path.join(@root, "integration/ind_only"),
      [{"MIX_ENV", "prod"}]
    )

    releases()
    run!("elixir", ["qualify.exs", fixture], Path.join(@root, "integration/port_only"))
    sources()
    IO.puts("Local qualification passed. Two-host agent networking is a separate exercise.")
  end

  # Metadata identifies packages. Only individual builds report production features.
  def verify_products!(native) do
    host = cmd!("rustc", ~w(--print host-tuple), native) |> String.trim()

    packages =
      cmd!("cargo", ~w(metadata --locked --format-version 1 --filter-platform) ++ [host], native)
      |> JSON.decode!()
      |> Map.fetch!("packages")

    names = Map.new(packages, &{&1["id"], &1["name"]})

    [%{"dependencies" => deps}] =
      Enum.filter(packages, &(&1["name"] == "sub-core" and is_nil(&1["source"])))

    if deps != [], do: raise("sub-core must be dependency-free: #{inspect(deps)}")

    for {product, bin, sibling, expected} <- [
          {"sub-native", "subd", "sub-independent", ["direct-watch"]},
          {"sub-independent", "subd_ind", "sub-native", []}
        ] do
      args =
        ~w(build --locked --release --message-format=json-render-diagnostics -p) ++
          [product, "--bin", bin]

      lines = cmd!("cargo", args, native) |> String.split("\n", trim: true)

      artifacts =
        for line <- lines,
            %{"reason" => "compiler-artifact", "package_id" => id, "features" => features} <- [
              JSON.decode!(line)
            ],
            do: {Map.fetch!(names, id), features}

      forbidden = [sibling | ~w(sub-agent tokio-rustls rustls ring)]
      unexpected = for {name, _} <- artifacts, name in forbidden, do: name
      platform = for {"sub-platform", features} <- artifacts, do: features

      unless List.keymember?(artifacts, product, 0) and platform == [expected] and
               unexpected == [] do
        raise "#{product} production graph rejected: forbidden=#{inspect(unexpected)} platform=#{inspect(platform)}"
      end

      IO.puts("#{product} production graph passed, sub-platform features #{inspect(expected)}")
    end
  end

  defp run!(command, args, cwd, env \\ []) do
    IO.puts("==> #{Path.relative_to(cwd, @root)} #{command} #{Enum.join(args, " ")}")
    IO.write(cmd!(command, args, cwd, env))
  end

  def sources do
    for {project, member, paths} <- [
          {@core, nil, ~w(native/tests/contracts/frames.json)},
          {"apps/sub", "direct", ~w(native/direct native/tests)},
          {"apps/sub_ind", "independent",
           ~w(native/independent native/tests/contracts.rs native/tests/contracts native/tests/retention.rs)}
        ] do
      scratch(fn dir ->
        compile_source(project, member, paths, dir)
      end)
    end
  end

  defp compile_source(project, member, paths, dir) do
    paths =
      [project, @core | paths] ++ if(member, do: ["scripts/sign.ps1" | @native], else: [])

    copy_sources!(@root, dir, paths)

    if member do
      for excluded <- ["agent", "direct", "independent"] -- [member] do
        false = File.exists?(Path.join([dir, "native", excluded, "src"]))
      end
    end

    env = [
      {"MIX_ENV", "prod"},
      {"MIX_BUILD_PATH", nil},
      {"MIX_DEPS_PATH", System.get_env("MIX_DEPS_PATH") || Path.join([@root, project, "deps"])},
      {"CARGO_TARGET_DIR",
       System.get_env("CARGO_TARGET_DIR") || Path.join(@root, "native/target")},
      {"CARGO_NET_OFFLINE", "true"},
      {"HEX_OFFLINE", "1"}
    ]

    # A projection lives outside the checkout. Preserve the signed cache root
    # against which the normal build validates its compiler wrapper.
    env =
      if System.get_env("SUB_DEV_SIGNING") == "required" do
        [
          {"SUB_DEV_CACHE_ROOT",
           System.get_env("SUB_DEV_CACHE_ROOT", Path.join(@root, "native/target/dev-signed"))}
          | env
        ]
      else
        env
      end

    env = if member, do: env, else: [{"RUSTUP_TOOLCHAIN", "absent"} | env]
    IO.write(cmd!("mix", ["compile", "--warnings-as-errors"], Path.join(dir, project), env))

    if member do
      for file <- ~w(native/Cargo.toml native/Cargo.lock) do
        true = File.read!(Path.join(dir, file)) == File.read!(Path.join(@root, file))
      end
    end

    IO.puts("Isolated #{project} source closure passed")
  end

  def copy_sources!(root, destination, paths) do
    # Git supplies the current source set; the working tree supplies bytes.
    # Deleted paths and ignored build products do not enter the projection.
    cmd!(
      "git",
      ["ls-files", "--cached", "--others", "--exclude-standard", "-z", "--" | paths],
      root,
      [{"GIT_OPTIONAL_LOCKS", "0"}]
    )
    |> String.split(<<0>>, trim: true)
    |> Enum.uniq()
    |> Enum.each(fn path ->
      source = Path.join(root, path)

      case File.lstat(source) do
        {:ok, %File.Stat{type: :regular}} ->
          target = Path.join(destination, path)
          File.mkdir_p!(Path.dirname(target))
          File.cp!(source, target)

        {:error, reason} when reason in [:enoent, :enotdir] ->
          :ok

        _ ->
          raise "source projection requires a regular file: #{path}"
      end
    end)
  end

  def releases do
    for {consumer, module, products} <- [
          {"ind_only", "Independent", ["sub_ind"]},
          {"combined", "Combined", ["sub", "sub_ind"]}
        ] do
      scratch(fn dir ->
        release = Path.join(dir, "release")

        env = [
          {"MIX_ENV", "prod"},
          {"MIX_BUILD_PATH", nil},
          {"CARGO_NET_OFFLINE", "true"},
          {"HEX_OFFLINE", "1"}
        ]

        IO.write(
          cmd!(
            "mix",
            ["release", "--path", release],
            Path.join([@root, "integration", consumer]),
            env
          )
        )

        apps = File.ls!(Path.join(release, "lib"))
        [_] = Enum.filter(apps, &String.starts_with?(&1, "sub_core-"))

        verify_providers(apps, products)

        # The existing release assembly hook verifies exact priv contents and
        # digests. The bundled consumer verifies its own runtime closure.
        launcher =
          Path.join([
            release,
            "bin",
            String.downcase(module) <> "_consumer" <> if(windows?(), do: ".bat", else: "")
          ])

        runtime_env =
          release_environment()

        IO.write(cmd!(launcher, ["eval", module <> "Consumer.verify()"], dir, runtime_env))
        IO.puts("#{module} bundled ERTS and product closure passed")
      end)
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

  defp verify_providers(apps, products) do
    for product <- ["sub", "sub_ind"] do
      count = if product in products, do: 1, else: 0
      ^count = Enum.count(apps, &String.starts_with?(&1, product <> "-"))
    end
  end

  defp windows?, do: match?({:win32, _}, :os.type())

  defp runtime_path,
    do:
      if(windows?(),
        do:
          Path.join(System.fetch_env!("SystemRoot"), "System32") <>
            ";" <> System.fetch_env!("SystemRoot"),
        else: "/usr/bin:/bin"
      )

  defp scratch(fun) do
    path =
      Path.join(
        System.tmp_dir!(),
        "sub-qualify-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
      )

    File.mkdir!(path)

    try do
      fun.(path)
    after
      File.rm_rf!(path)
    end
  end

  defp cmd!(command, args, cwd, env \\ []) do
    exe = if Path.type(command) == :absolute, do: command, else: System.find_executable(command)
    exe = exe || raise "missing executable #{command}"

    if windows?() do
      for value <- [exe, cwd | args], Regex.match?(~r/[%!&|<>^"\r\n]/, value) do
        raise "unsupported Windows qualification path/argument"
      end
    end

    # Cargo and Git return data on stdout. Keep progress and warnings on stderr.
    case System.cmd(exe, args, cd: cwd, env: env) do
      {output, 0} -> output
      {output, status} -> raise "#{command} exited #{status}:\n#{output}"
    end
  end
end
