Code.require_file("foundation_source.exs", __DIR__)
Code.require_file("foundation_beam_policy.exs", __DIR__)
Code.require_file("../scripts/qualification.exs", __DIR__)

defmodule SubBuild.Foundation do
  @moduledoc "Finite, actual Sub foundation assertion producers. Unsupported owners fail closed."
  alias SubBuild.Foundation.Source
  alias SubBuild.Qualification.Command
  @root Path.expand("..", __DIR__)
  @targets ~w(x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-pc-windows-msvc aarch64-pc-windows-msvc)
  @repositories ~w(sub snakepit snakebridge)
  @graphs [
    {"sub", "core/sub_core"}, {"sub", "core/sub_host"}, {"sub", "core/sub_agent"},
    {"sub", "core/sub_ind_core"}, {"sub", "apps/sub"}, {"sub", "integration/combined"},
    {"snakepit", "core/snakepit_core"}, {"snakepit", "core/snakepit_runtime"},
    {"snakepit", "core/snakepit"}, {"snakepit", "core/snakepit_pool"},
    {"snakepit", "extensions/snakepit_sub"}, {"snakepit", "extensions/snakepit_sub_ind"},
    {"snakebridge", "core/snakebridge_runtime"}, {"snakebridge", "core/snakebridge_compiler"},
    {"snakebridge", "apps/snakebridge"}]
  @environment ~w(PATH CARGO_HOME HEX_HOME MIX_HOME RUSTUP_HOME INCLUDE LIB LIBPATH
    WindowsSdkDir WindowsSDKVersion VSINSTALLDIR VCToolsInstallDir SystemRoot TEMP TMP)

  # Preparation hashes actual existing inputs. There are no example receipts,
  # guessed artifact paths, callbacks or executable commands in this schema.
  def prepare!(config_path, output) do
    config = Source.json!(Path.expand(config_path))
    Source.exact!(config, ~w(schema target seed repositories tools environment packages))
    true = config["schema"] == "sub.foundation.host-inputs/1"
    repositories = Map.new(config["repositories"], fn {name, descriptor} ->
      Source.exact!(descriptor, ~w(root source_manifest))
      root = absolute!(descriptor["root"])
      pin = Source.pin!(absolute!(descriptor["source_manifest"]))
      manifest = Source.json!(pin["path"])
      Source.manifest!(manifest, name)
      {name, %{"root" => root, "source_manifest" => pin,
        "source_sha256" => manifest["target_source_sha256"]}}
    end)
    host = config |> Map.put("schema", "sub.foundation.host/1") |> Map.put("repositories", repositories)
      |> Map.update!("tools", &Map.new(&1, fn {name, path} -> {name, Source.pin!(absolute!(path))} end))
      |> Map.update!("packages", &Map.new(&1, fn {name, path} -> {name, Source.pin!(absolute!(path))} end))
    validate_host!(host)
    for {name, descriptor} <- repositories, do: Source.verify!(name, descriptor)
    write!(output, host)
  end

  def run!(case_id, host_path, output) do
    host = host_path |> Path.expand() |> Source.json!() |> validate_host!()
    output = absolute!(output)
    Enum.each(host["repositories"], fn {_, repository} -> outside!(output, repository["root"]) end)
    false = File.exists?(output)
    evidence = Path.join(Path.dirname(output), "sub-owner-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower))
    File.mkdir_p!(Path.dirname(evidence))
    File.mkdir!(evidence)
    context = %{host: host, evidence: evidence, commands: Path.join(evidence, "commands")}
    Process.put({__MODULE__, :commands}, [])
    try do
      before = verify_sources!(host)
      for {_, pin} <- host["tools"], do: Source.verify_pin!(pin)
      for {_, pin} <- host["packages"], do: Source.verify_pin!(pin)
      configure!(context)
      tools = versions!(context)
      heads = heads!(context)
      native = native!(context)
      true = classify_native!(native) == host["target"]
      observations = case case_id do
        "Q-02" -> dependency_closure!(context)
        _ -> raise ArgumentError, "ordinary source owner absent for #{case_id}; Q-02 is not a substitute native witness"
      end
      true = verify_sources!(host) == before
      true = heads!(context) == heads
      for {_, pin} <- host["tools"], do: Source.verify_pin!(pin)
      for {_, pin} <- host["packages"], do: Source.verify_pin!(pin)
      commands = Process.get({__MODULE__, :commands}) |> Enum.reverse()
      observations = observations |> Map.put("tool_versions", tools) |> Map.put("native_host", native)
        |> Map.put("actual_git_heads", heads)
        |> Map.put("source_observations", before) |> Map.put("commands", commands)
        |> Map.put("capture_directory", Path.join(evidence, "tool-capture"))
      report = %{"schema" => "snakebridge.foundation.assertions/1", "case_id" => case_id,
        "target" => host["target"], "state" => "executed_passed",
        "witnesses" => ~w(Q02.closure Q02.neutral Q02.no_sub), "observations" => observations,
        "cleanup" => "complete", "barriers" => ["all_tool_roots_exit_and_eof_then_actual_owner_DOWN",
          "complete_source_reverified_after_execution", "actual_detached_thirteen_graph_result_joined"],
        "source_identity" => identities(host), "seed" => host["seed"]}
      write!(output, report)
    catch
      kind, reason ->
        failure = %{"schema" => "sub.foundation.failure/1", "case_id" => case_id,
          "state" => "executed_failed", "target" => host["target"], "seed" => host["seed"],
          "source_identity" => identities(host), "kind" => to_string(kind),
          "reason" => inspect(reason, limit: 30, printable_limit: 4096),
          "evidence" => evidence, "commands" => Enum.reverse(Process.get({__MODULE__, :commands}, [])),
          "unresolved_command" => inspect(Process.get({Command, :unresolved})),
          "qualification_pass" => false}
        unless File.exists?(output), do: write!(output, failure)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  def validate_host!(host) do
    Source.exact!(host, ~w(schema target seed repositories tools environment packages))
    true = host["schema"] == "sub.foundation.host/1" and host["target"] in @targets
    true = is_integer(host["seed"]) and host["seed"] in 0..4_294_967_295
    Source.exact!(host["repositories"], @repositories)
    for {name, descriptor} <- host["repositories"] do
      Source.exact!(descriptor, ~w(root source_manifest source_sha256))
      root = absolute!(descriptor["root"])
      true = Path.basename(root) == name and Source.digest?(descriptor["source_sha256"])
      outside!(descriptor["source_manifest"]["path"], root)
    end
    true = host["repositories"]["sub"]["root"] == @root
    parents = Enum.map(host["repositories"], fn {_, descriptor} -> Path.dirname(descriptor["root"]) end)
    true = length(Enum.uniq(parents)) == 1
    required = ~w(mix elixir cargo rustc python git native_probe) ++ if(windows?(), do: ["cmd"], else: [])
    Source.exact!(host["tools"], required)
    Source.exact!(host["packages"], ~w(artifacts results))
    true = is_map(host["environment"]) and map_size(host["environment"]) <= 32
    for {key, value} <- host["environment"] do
      true = key in @environment and is_binary(value) and byte_size(value) in 1..32_768
      false = String.contains?(value, [<<0>>, "\r", "\n"])
    end
    for key <- ~w(PATH CARGO_HOME HEX_HOME MIX_HOME RUSTUP_HOME), do: Map.fetch!(host["environment"], key)
    host
  end

  def classify_native!(%{"os" => "windows", "process_machine" => 0, "native_machine" => machine}) do
    case machine do
      0x8664 -> "x86_64-pc-windows-msvc"
      0xAA64 -> "aarch64-pc-windows-msvc"
      _ -> raise ArgumentError, "unsupported native Windows machine"
    end
  end
  def classify_native!(%{"os" => "linux", "kernel" => kernel, "elf_machine" => machine,
      "elf_class" => 2, "elf_endian" => 1, "wsl" => false, "beam_architecture" => beam}) do
    true = String.starts_with?(beam, kernel <> "-")
    case {kernel, machine} do
      {"x86_64", 62} -> "x86_64-unknown-linux-gnu"
      {"aarch64", 183} -> "aarch64-unknown-linux-gnu"
      _ -> raise ArgumentError, "actual process and native kernel machine differ"
    end
  end
  def classify_native!(_), do: raise(ArgumentError, "emulation, WSL or unsupported native host")

  defp configure!(ctx) do
    for {key, value} <- ctx.host["environment"], do: System.put_env(key, value)
    for {key, value} <- [
      {"SUB_QUALIFICATION_OUTPUT", Path.join(ctx.evidence, "tool-capture")},
      {"SUB_QUALIFICATION_PYTHON", ctx.host["tools"]["python"]["path"]},
      {"SUB_QUALIFICATION_CARGO", ctx.host["tools"]["cargo"]["path"]},
      {"RUSTC", ctx.host["tools"]["rustc"]["path"]},
      {"CARGO_TARGET_DIR", Path.join(ctx.evidence, "cargo-target")},
      {"CARGO_BUILD_TARGET", ctx.host["target"]}, {"CARGO_NET_OFFLINE", "true"},
      {"RUSTUP_AUTO_INSTALL", "0"}, {"HEX_OFFLINE", "1"}, {"SUB_DEPENDENCIES", "checkout"},
      {"SUB_NATIVE_MODE", "none"}, {"PYTHONDONTWRITEBYTECODE", "1"}], do: System.put_env(key, value)
  end

  defp versions!(ctx) do
    true = System.version() == "1.20.5"
    otp = Path.join([to_string(:code.root_dir()), "releases", to_string(:erlang.system_info(:otp_release)), "OTP_VERSION"])
      |> File.read!() |> String.trim()
    true = otp == "29.1.2"
    versions = Map.new([{"mix", ["--version"]}, {"elixir", ["--version"]}, {"cargo", ["--version"]},
      {"rustc", ["--version", "--verbose"]}, {"python", ["-I", "-B", "--version"]}, {"git", ["--version"]}],
      fn {name, args} -> {name, command!(ctx, name, args, @root)} end)
    true = versions["mix"] =~ "Mix 1.20.5" and versions["elixir"] =~ "Elixir 1.20.5"
    true = Regex.match?(~r/\Acargo 1\.98\.0(?:\s|\z)/, versions["cargo"])
    true = Regex.match?(~r/\Arustc 1\.98\.0(?:\s|\z)/, versions["rustc"])
    true = versions["rustc"] =~ "host: " <> ctx.host["target"]
    true = Regex.match?(~r/\APython 3\.13\.\d+\s*\z/, versions["python"])
    hex = command!(ctx, "mix", ["hex.info"], @root)
    true = hex =~ "Hex:    2.8.0" or Regex.match?(~r/Hex:\s+2\.8\.0(?:\s|\z)/, hex)
    Map.merge(versions, %{"otp" => otp, "hex" => hex})
  end

  defp native!(ctx) do
    case :os.type() do
      {:unix, :linux} ->
        <<127, "ELF", class, endian, _::binary-size(10), _type::little-16, machine::little-16, _::binary>> =
          File.open!("/proc/self/exe", [:read, :binary], &IO.binread(&1, 64))
        release = File.read!("/proc/sys/kernel/osrelease")
        true = byte_size(release) <= 4096
        %{"os" => "linux", "elf_class" => class, "elf_endian" => endian, "elf_machine" => machine,
          "kernel" => String.trim(command!(ctx, "native_probe", ["-m"], @root)),
          "beam_architecture" => to_string(:erlang.system_info(:system_architecture)),
          "wsl" => String.contains?(String.downcase(release), "microsoft"), "owner_pid" => System.pid()}
      {:win32, _} ->
        probe = Path.join(@root, "build_support/foundation_native_target.ps1")
        observation = command!(ctx, "native_probe", ["-NoProfile", "-NonInteractive", "-File", probe,
          "-OwnerPid", System.pid()], @root) |> JSON.decode!()
        Source.exact!(observation, ~w(schema owner_pid process_machine native_machine))
        true = observation["schema"] == "sub.native-machine/1" and observation["owner_pid"] == String.to_integer(System.pid())
        observation |> Map.put("os", "windows") |> Map.put("probe", Source.pin!(probe))
      _ -> raise ArgumentError, "unsupported native host"
    end
  end

  defp dependency_closure!(ctx) do
    native = Path.join(@root, "native")
    products = SubBuild.Qualification.verify_products!(native)
    agents = agent_closures!(native)
    graphs = Enum.map(@graphs, fn {repository, relative} ->
      cwd = Path.join(ctx.host["repositories"][repository]["root"], relative)
      build = Path.join([ctx.evidence, "beam-builds", repository <> "-" <> String.replace(relative, "/", "-")])
      env = [{"MIX_ENV", "test"}, {"MIX_BUILD_PATH", build}]
      command!(ctx, "mix", ["deps.get", "--check-locked"], cwd, env)
      command!(ctx, "mix", ["compile", "--warnings-as-errors"], cwd, env)
      output = command!(ctx, "mix", ["run", "--no-start", "--no-compile", "--no-deps-check",
        Path.join(@root, "build_support/foundation_beam_probe.exs")], cwd, env)
      [line] = output |> String.split("\n", trim: true) |> Enum.filter(&String.starts_with?(&1, "SUB_FOUNDATION_JSON="))
      report = line |> String.replace_prefix("SUB_FOUNDATION_JSON=", "") |> JSON.decode!()
      true = report["schema"] == "sub.foundation.beam-closure/1"
      Map.merge(report, %{"repository" => repository, "relative_path" => relative})
    end)
    root = Path.dirname(@root)
    package_output = command!(ctx, "mix", ["snakepit.packages", "check-result", "--artifacts",
      ctx.host["packages"]["artifacts"]["path"], "--results", ctx.host["packages"]["results"]["path"],
      "--repositories", root], Path.join(root, "snakepit/integration/contracts"), [{"MIX_ENV", "test"}])
    package_check = one_json!(package_output, "snake.packages.result-check/1")
    true = package_check["state"] == "recorded_execution_verified" and package_check["worker_reexecuted"] == false
    true = package_check["source_identities"] == identities(ctx.host)
    artifacts = Source.json!(ctx.host["packages"]["artifacts"]["path"])
    results = Source.json!(ctx.host["packages"]["results"]["path"])
    true = artifacts["native"]["target"] == ctx.host["target"] and results["native"] == artifacts["native"]
    neutrality = Enum.map(~w(neutral runtime-only), fn name ->
      [row] = Enum.filter(results["results"], &(&1["graph"] == name))
      true = row["state"] == "executed_passed"
      names = Enum.map(row["resolved"]["dependencies"], & &1["app"])
      false = Enum.any?(names, &(String.starts_with?(&1, "sub") or &1 in ~w(snakepit_pool snakebridge_compiler snakebridge_observer)))
      %{"graph" => name, "actual_dependencies" => names, "witness_sha256" => row["witness_sha256"]}
    end)
    %{"native_products" => products, "agent_features" => agents, "compiled_graphs" => graphs,
      "detached_package_join" => package_check, "neutrality" => neutrality}
  end

  defp agent_closures!(native) do
    metadata = SubBuild.Qualification.evidence_command!("cargo", ~w(metadata --locked --offline --format-version 1), native) |> JSON.decode!()
    names = Map.new(metadata["packages"], &{&1["id"], &1["name"]})
    for mode <- ~w(direct independent) do
      output = SubBuild.Qualification.evidence_command!("cargo", ~w(build --locked --offline --release --message-format=json-render-diagnostics -p sub-agent --bin sub-agent --no-default-features --features) ++ [mode], native)
      artifacts = for line <- String.split(output, "\n", trim: true),
        %{"reason" => "compiler-artifact", "package_id" => id, "features" => features} <- [JSON.decode!(line)],
        do: %{"package" => Map.fetch!(names, id), "features" => Enum.sort(features)}
      compiled = Enum.map(artifacts, & &1["package"])
      true = "sub-agent" in compiled and "sub-native" not in compiled
      true = ("sub-independent" in compiled) == (mode == "independent")
      false = Enum.any?(artifacts, fn item -> Enum.any?(item["features"], &(&1 in ~w(qualification test-probes))) end)
      %{"mode" => mode, "compiled" => artifacts}
    end
  end

  defp command!(ctx, tool, args, cwd, env \\ []) do
    pin = ctx.host["tools"][tool]
    Source.verify_pin!(pin)
    {executable, args} = launch(ctx, pin["path"], args)
    receipt = Command.run!(executable, args, cd: cwd, env: env, audit: ctx.commands,
      timeout: 1_800_000, max_output: 8_388_608)
    Source.verify_pin!(pin)
    record = receipt |> Map.delete(:output) |> Map.new(fn {key, value} -> {to_string(key), value} end)
      |> Map.put("selected_tool", pin)
    Process.put({__MODULE__, :commands}, [record | Process.get({__MODULE__, :commands}, [])])
    receipt.output
  end

  defp launch(ctx, executable, args) do
    if windows?() and String.downcase(Path.extname(executable)) in [".bat", ".cmd"] do
      for value <- [executable | args], do: false = String.contains?(value, ["\"", "%", "!", "^", "&", "|", "<", ">", "\r", "\n"])
      command = "\"" <> Enum.map_join([executable | args], " ", &("\"" <> &1 <> "\"")) <> "\""
      true = byte_size(command) <= 8191
      {ctx.host["tools"]["cmd"]["path"], ["/D", "/S", "/C", command]}
    else
      {executable, args}
    end
  end
  defp one_json!(output, schema) do
    [value] = output |> String.split("\n", trim: true) |> Enum.flat_map(fn line ->
      try do
        case JSON.decode!(line) do
          %{"schema" => ^schema} = value -> [value]
          _ -> []
        end
      catch
        :error, _ -> []
      end
    end)
    value
  end
  defp verify_sources!(host), do: Map.new(host["repositories"], fn {name, value} -> {name, Source.verify!(name, value)} end)
  defp heads!(ctx), do: Map.new(ctx.host["repositories"], fn {name, value} ->
    head = command!(ctx, "git", ["rev-parse", "--verify", "HEAD"], value["root"]) |> String.trim()
    true = Regex.match?(~r/\A[0-9a-f]{40}\z/, head)
    {name, head}
  end)
  defp identities(host), do: Map.new(host["repositories"], fn {name, value} -> {name, value["source_sha256"]} end)
  defp absolute!(path) do
    true = is_binary(path) and Path.type(path) == :absolute
    Path.expand(path)
  end
  defp outside!(path, root) do
    path = absolute!(path); root = absolute!(root)
    relative = Path.relative_to(path, root)
    true = relative != "." and (Path.type(relative) == :absolute or relative == ".." or String.starts_with?(relative, "../"))
  end
  defp windows?, do: match?({:win32, _}, :os.type())
  defp write!(path, value) do
    path = absolute!(path)
    File.mkdir_p!(Path.dirname(path))
    bytes = JSON.encode!(value)
    true = byte_size(bytes) <= 16_777_216
    File.write!(path, bytes <> "\n", [:exclusive, :sync])
    Source.pin!(path)
  end
end
