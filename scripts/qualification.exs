# Special-case source isolation and assembled release witnesses. Normal tests
# run in the owning checkouts; these are never part of the default suite.
defmodule SubBuild.Qualification do
  @moduledoc false
  @root Path.expand("..", __DIR__)
  @core "core/sub_core"
  @native ~w(native/Cargo.toml native/Cargo.lock native/rust-toolchain.toml native/core native/platform native/examples)

  def all do
    native = Path.join(@root, "native")
    target = Path.expand(System.get_env("CARGO_TARGET_DIR", "target"), native)
    System.put_env("CARGO_TARGET_DIR", target)

    bin = fn name ->
      Path.join([target, "release", name <> if(windows?(), do: ".exe", else: "")])
    end

    fixture = bin.("examples/startup_fixture")

    # Preserve the production dependency boundaries before unifying test features.
    for {crate, excluded} <- [
          {"sub-core", []},
          {"sub-native", ["sub-independent"]},
          {"sub-independent", ["sub-native"]}
        ] do
      graph =
        cmd!(
          "cargo",
          ~w(tree --locked -p) ++ [crate] ++ ~w(--edges normal,build,dev --prefix none),
          native
        )

      names = for row <- String.split(graph, "\n", trim: true), do: hd(String.split(row))

      if (crate == "sub-core" and names != [crate]) or
           Enum.any?(names, &(&1 in (excluded ++ ~w(sub-agent tokio-rustls rustls ring)))) do
        raise "unexpected dependency in #{crate}: #{graph}"
      end
    end

    for args <- [
          ~w(fmt --all --check),
          ~w(clippy --workspace --locked --all-targets -- -D warnings),
          ~w(test --workspace --locked -- --include-ignored),
          ~w(test --locked -p sub-native --features qualification --test custody),
          ~w(build --locked --release -p sub-native --lib --bin subd --example beam --example startup_fixture),
          ~w(build --locked --release -p sub-independent --bin subd_ind),
          ~w(build --locked --release -p sub-agent)
        ] do
      run!("cargo", args, native)
    end

    run!("elixir", ["examples/beam.exs", bin.("examples/beam")], native)
    test = [{"MIX_ENV", "test"}, {"SUB_TEST_PEER_BUILD", "1"}]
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

    if member, do: project_lock!(Path.join(dir, "native"), member)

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

  defp project_lock!(native, member) do
    manifest = Path.join(native, "Cargo.toml")
    lock = Path.join(native, "Cargo.lock")
    pinned = pins(lock)

    File.write!(
      manifest,
      "[workspace]\nresolver = \"3\"\nmembers = [\"#{member}\"]\n"
    )

    # Cargo includes local path dependencies and prunes the workspace. Preserve every
    # selected package identity/checksum on both supported platforms.
    target = if windows?(), do: "x86_64-pc-windows-msvc", else: "x86_64-unknown-linux-gnu"

    cmd!(
      "cargo",
      ["metadata", "--offline", "--format-version", "1", "--filter-platform", target],
      native
    )

    true = MapSet.subset?(pins(lock), pinned)
    IO.write(cmd!("cargo", ["tree", "--locked", "--offline", "--depth", "1"], native))
  end

  defp pins(lock) do
    [header | packages] =
      File.read!(lock) |> String.replace("\r\n", "\n") |> String.split("\n[[package]]\n")

    true = String.ends_with?(String.trim(header), "version = 4")
    true = packages != []

    MapSet.new(packages, fn package ->
      fields =
        Regex.scan(~r/^(name|version|source|checksum) = (.+)$/m, package, capture: :all_but_first)

      identity = Map.new(fields, fn [key, value] -> {key, value} end)

      true =
        length(fields) == map_size(identity) and Map.has_key?(identity, "name") and
          Map.has_key?(identity, "version")

      identity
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

    case System.cmd(exe, args, cd: cwd, env: env, stderr_to_stdout: true) do
      {output, 0} -> output
      {output, status} -> raise "#{command} exited #{status}:\n#{output}"
    end
  end
end
