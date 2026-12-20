# Repository-owned source-build qualification. Execute from any directory.
Code.require_file("lib/sub_port_consumer/witness.ex", __DIR__)

defmodule SubPortConsumer.Qualification do
  alias SubPortConsumer.Witness

  @consumer __DIR__
  @pin_prefix "SUB_CONSUMER_PIN "
  @artifact_prefix "SUB_CONSUMER_ARTIFACT "
  @build_ms 240_000
  @hold_ms 35_000

  def run(fixture) do
    fixture = Path.expand(fixture)
    %File.Stat{type: :regular} = File.stat!(fixture)
    mix = System.find_executable("mix") || raise "mix is unavailable"
    scratch = Path.join(System.tmp_dir!(), "sub-release-" <> random_id()) |> Path.expand()
    release = Path.join(scratch, "release")
    receipt = Path.join(scratch, "smoke-passed")

    # The fixture provides the same private-directory policy as native and BEAM
    # conformance. Never assemble over a prior release or remove an operator path.
    checked!(fixture, ["private-dir", scratch], @consumer, [], 10_000)

    try do
      test_env = [{"MIX_ENV", "test"}]
      prod_env = [{"MIX_ENV", "prod"}]
      checked!(mix, ["deps.get", "--only", "test"], @consumer, test_env, @build_ms)
      checked!(mix, ["test", "--warnings-as-errors"], @consumer, test_env, @build_ms)
      checked!(mix, ["deps.get", "--only", "prod"], @consumer, prod_env, @build_ms)
      checked!(mix, ["release", "--path", release], @consumer, prod_env, @build_ms)

      launcher =
        case :os.type() do
          {:win32, _} -> Path.join(release, "bin/sub_port_consumer.bat")
          {:unix, :linux} -> Path.join(release, "bin/sub_port_consumer")
        end

      # Exercise the assembled launcher from outside the checkout. Avoid
      # inheritance of another release's boot/configuration identity.
      runtime_env = [
        {"RELEASE_ROOT", false},
        {"RELEASE_NAME", false},
        {"RELEASE_VSN", false},
        {"RELEASE_NODE", false},
        {"RELEASE_COOKIE", false},
        {"RELEASE_SYS_CONFIG", false},
        {"RELEASE_VM_ARGS", false},
        {"RELEASE_BOOT_SCRIPT", false},
        {"RELEASE_BOOT_SCRIPT_CLEAN", false},
        {"RELEASE_TMP", false},
        {"RELEASE_MODE", false},
        {"RELEASE_DISTRIBUTION", "none"},
        {"ERL_LIBS", false},
        {"ERL_FLAGS", false},
        {"ERL_AFLAGS", false},
        {"ERL_ZFLAGS", false},
        {"ERL_COMPILER_OPTIONS", false},
        {"RELEASE_PROG", false},
        {"BINDIR", false},
        {"MIX_ENV", false},
        {"PATH", runtime_path()}
      ]

      checked!(
        launcher,
        ["eval", "SubPortConsumer.release_smoke"],
        scratch,
        [{"SUB_CONSUMER_SMOKE_RECEIPT", receipt} | runtime_env],
        60_000
      )

      # Positive/negative control for the native object-identity witness.
      alias_path = Path.join(scratch, "alias")
      File.ln!(receipt, alias_path)
      true = Witness.same_object?(fixture, receipt, alias_path)
      true = Witness.same_object?(fixture, release, release)
      false = Witness.same_object?(fixture, scratch, release)
      artifact = receipt |> File.read!() |> JSON.decode!()
      verify_artifact!(fixture, release, artifact)
      hold!(launcher, fixture, scratch, runtime_env)
      File.rm_rf!(scratch)
      IO.puts("SUB_CONSUMER_QUALIFICATION_PASS")
    rescue
      error ->
        IO.puts(:stderr, "Release qualification failed; private output retained: #{scratch}")
        reraise error, __STACKTRACE__
    end
  end

  defp verify_artifact!(fixture, release, artifact) do
    %{
      "release_root" => actual_root,
      "priv" => actual_priv,
      "path" => actual_helper,
      "sha256" => hash,
      "target" => target
    } = artifact

    # Derive the expected installation independently from the fresh assembly.
    # Exact root, directory and helper object identity handles short paths,
    # casing and aliases without weakening the assembly boundary.
    lib = Path.join(release, "lib")
    [app] = Enum.filter(File.ls!(lib), &String.starts_with?(&1, "sub-"))
    expected_priv = Path.join([lib, app, "priv"])

    manifest =
      expected_priv |> Path.join("installed-native.json") |> File.read!() |> JSON.decode!()

    name = manifest["name"]
    true = is_binary(name) and name == Path.basename(name)
    expected_helper = Path.join([expected_priv, "native", name])
    %File.Stat{type: :regular, size: size} = File.lstat!(expected_helper)
    ^size = manifest["size"]
    ^hash = manifest["sha256"]
    ^target = manifest["target"]
    ^hash = Base.encode16(:crypto.hash(:sha256, File.read!(expected_helper)), case: :lower)

    for {label, actual, expected} <- [
          {"runtime root", actual_root, release},
          {"Sub priv", actual_priv, expected_priv},
          {"native helper", actual_helper, expected_helper}
        ] do
      unless Witness.same_object?(fixture, actual, expected) do
        raise "release #{label} identity mismatch: actual=#{inspect(actual)} expected=#{inspect(expected)}"
      end
    end

    IO.puts("SUB_CONSUMER_ASSEMBLY_IDENTITY_PASS")
  end

  defp hold!(launcher, fixture, scratch, env) do
    marker = Path.join(scratch, "workload-ready")

    env = [
      {"SUB_CONSUMER_HOLD_FIXTURE", fixture},
      {"SUB_CONSUMER_HOLD_MARKER", marker} | env
    ]

    started = now()
    port = start(launcher, ["eval", "SubPortConsumer.release_hold"], scratch, env)

    try do
      {artifact, identities} = await_pin!(port, started + 20_000, nil)
      %{"path" => helper, "vm" => vm} = artifact

      %{"vm" => ^vm, "root" => root, "vm_identity" => vm_id, "root_identity" => root_id} =
        identities

      true = is_integer(root) and root > 0 and to_string(root) != vm
      true = is_binary(vm_id) and is_binary(root_id)
      # Refuse an identity report from any helper outside this assembled release.
      verify_artifact!(fixture, Path.join(scratch, "release"), artifact)

      # Pin the original VM first, then the root. Compare identities before
      # and after acquiring exact OS handles (Windows) or pidfds (Linux).
      ^vm_id = Witness.identity!(helper, vm)
      killer = witness!(fixture, "kill", vm)

      try do
        ^root_id = Witness.identity!(helper, root)
        watcher = witness!(fixture, "watch", root)

        try do
          ^vm_id = Witness.identity!(helper, vm)
          ^root_id = Witness.identity!(helper, root)
          File.write!(marker <> ".pinned", "", [:exclusive])
          "SUB_CONSUMER_LIVE" = Witness.line!(port, remaining!(started + @hold_ms - 8_000))
          refute_early_exit!(watcher)
          refute_early_exit!(port)
          true = now() < started + @hold_ms - 8_000
          injected = now()
          :ok = Witness.acknowledge!(killer)
          "exited" = Witness.line!(killer, remaining!(started + @hold_ms))
          "exited" = Witness.line!(watcher, remaining!(started + @hold_ms))
          elapsed = now() - injected
          true = now() < started + @hold_ms
          :ok = Witness.acknowledge!(killer)
          :ok = Witness.acknowledge!(watcher)
          :ok = Witness.exit!(killer, 5_000)
          :ok = Witness.exit!(watcher, 5_000)

          status = await_exit!(port, now() + 10_000)
          IO.puts("Release hold launcher exited: #{status}")

          IO.puts(
            "SUB_CONSUMER_RELEASE_HOLD_PASS " <>
              JSON.encode!(%{
                vm: vm,
                root: root,
                vm_exited: true,
                root_exited: true,
                elapsed_ms: elapsed
              })
          )
        after
          Witness.close(watcher)
        end
      after
        Witness.close(killer)
      end
    rescue
      error ->
        # Never kill a root to make the assertion pass. Let the held release's
        # own finite safeguards expire on failure; keep its output for diagnosis.
        drain_failed_hold(port, started + 75_000)
        reraise error, __STACKTRACE__
    after
      Witness.close(port)
    end
  end

  defp witness!(fixture, mode, pid) do
    port = Witness.open(fixture, [mode, to_string(pid)], 64)

    try do
      "ready" = Witness.line!(port, 5_000)
      port
    rescue
      error ->
        Witness.close(port)
        reraise error, __STACKTRACE__
    end
  end

  defp refute_early_exit!(port) do
    receive do
      {^port, {:exit_status, status}} ->
        raise "process exited before injection: #{status}"

      {^port, {:data, {:eol, line}}} when line in ["exited", "exited\r"] ->
        raise "root exited before VM-death injection"
    after
      0 -> :ok
    end
  end

  defp await_pin!(port, deadline, artifact, budget \\ 65_536) do
    if budget < 0, do: raise("release readiness output exceeded bound")

    receive do
      {^port, {:data, {:eol, line}}} ->
        line = String.trim_trailing(line, "\r")
        IO.puts(line)

        case line do
          @artifact_prefix <> json when is_nil(artifact) ->
            await_pin!(port, deadline, JSON.decode!(json), budget - byte_size(line) - 1)

          @pin_prefix <> json when not is_nil(artifact) ->
            {artifact, JSON.decode!(json)}

          _ ->
            await_pin!(port, deadline, artifact, budget - byte_size(line) - 1)
        end

      {^port, {:data, {:noeol, _}}} ->
        raise "oversized release readiness line"

      {^port, {:exit_status, status}} ->
        raise "release exited before readiness: #{status}"
    after
      remaining!(deadline) -> raise "release readiness timed out"
    end
  end

  defp checked!(exe, args, cwd, env, timeout) do
    IO.puts("> #{exe} #{Enum.join(args, " ")}")
    port = start(exe, args, cwd, env)

    try do
      case await_exit!(port, now() + timeout) do
        0 -> :ok
        status -> raise "command exited #{status}: #{exe}"
      end
    after
      Witness.close(port)
    end
  end

  defp start(exe, args, cwd, env) do
    # All batch arguments are fixed by this test except paths obtained from the
    # trusted local toolchain/temp environment. Reject shell metacharacters.
    if match?({:win32, _}, :os.type()) do
      for value <- [exe, cwd | args], Regex.match?(~r/[%!&|<>^"\r\n]/, value) do
        raise "unsupported metacharacter in Windows qualification path/argument"
      end
    end

    Port.open({:spawn_executable, Path.expand(exe)}, [
      :binary,
      :hide,
      :use_stdio,
      :stderr_to_stdout,
      :exit_status,
      {:line, 8192},
      {:args, args},
      {:cd, String.to_charlist(cwd)},
      {:env, Enum.map(env, fn {key, value} -> {String.to_charlist(key), env_value(value)} end)}
    ])
  end

  defp env_value(false), do: false
  defp env_value(value), do: String.to_charlist(value)

  defp await_exit!(port, deadline, budget \\ 4_194_304) do
    if budget < 0, do: raise("command diagnostic output exceeded bound")

    receive do
      {^port, {:data, {:eol, line}}} ->
        IO.puts(String.trim_trailing(line, "\r"))
        await_exit!(port, deadline, budget - byte_size(line) - 1)

      {^port, {:data, {:noeol, chunk}}} ->
        IO.binwrite(chunk)
        await_exit!(port, deadline, budget - byte_size(chunk))

      {^port, {:exit_status, status}} ->
        status
    after
      remaining!(deadline) -> raise "command exit timed out"
    end
  end

  defp drain_failed_hold(port, deadline) do
    if Port.info(port), do: await_exit!(port, deadline)
  rescue
    error ->
      IO.puts(:stderr, "Release launcher cleanup not confirmed: #{Exception.message(error)}")
  end

  defp runtime_path do
    case :os.type() do
      {:win32, _} ->
        root = System.fetch_env!("SystemRoot")
        Enum.join([Path.join(root, "System32"), root], ";")

      {:unix, :linux} ->
        "/usr/bin:/bin"
    end
  end

  defp random_id, do: Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
  defp now, do: System.monotonic_time(:millisecond)

  defp remaining!(deadline) do
    remaining = deadline - now()
    if remaining <= 0, do: raise("qualification deadline expired"), else: remaining
  end
end

case System.argv() do
  [fixture] -> SubPortConsumer.Qualification.run(fixture)
  _ -> raise "usage: elixir qualify.exs /absolute/path/to/startup_fixture"
end
