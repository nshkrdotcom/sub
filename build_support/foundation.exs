Code.require_file("foundation_source.exs", __DIR__)
Code.require_file("foundation_beam_policy.exs", __DIR__)
Code.require_file("../scripts/qualification.exs", __DIR__)
Code.require_file("foundation_signature.exs", __DIR__)
Code.require_file("operation.exs", __DIR__)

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
  @bootstrap_source Path.join(__DIR__, "foundation_bootstrap.exs")
  @external_resource @bootstrap_source
  {bootstrap_body, _} = Code.eval_file(@bootstrap_source)
  Code.eval_quoted(bootstrap_body, [], __ENV__)

  # Preparation hashes actual existing inputs. There are no example receipts,
  # guessed artifact paths, callbacks or executable commands in this schema.
  def prepare!(config_path, output) do
    config = Source.json!(Path.expand(config_path))
    Source.exact!(config, ~w(schema target seed repositories tools environment packages signing))
    true = config["schema"] == "sub.foundation.host-inputs/2"
    repositories = Map.new(config["repositories"], fn {name, descriptor} ->
      Source.exact!(descriptor, ~w(root source_manifest))
      root = absolute!(descriptor["root"])
      pin = Source.pin!(absolute!(descriptor["source_manifest"]))
      manifest = Source.json!(pin["path"])
      Source.manifest!(manifest, name)
      {name, %{"root" => root, "source_manifest" => pin,
        "source_sha256" => manifest["target_source_sha256"]}}
    end)
    host = config |> Map.update!("signing", fn
      nil -> nil
      path -> Source.pin!(absolute!(path))
    end) |> Map.put("schema", "sub.foundation.host/2") |> Map.put("repositories", repositories)
      |> Map.update!("tools", &Map.new(&1, fn {name, path} -> {name, Source.pin!(absolute!(path))} end))
      |> Map.update!("packages", &Map.new(&1, fn {name, path} -> {name, Source.pin!(absolute!(path))} end))
    validate_host!(host)
    for {name, descriptor} <- repositories, do: Source.verify!(name, descriptor)
    write!(output, host)
  end

  def run!(case_id, host_path, output) do
    SubBuild.Operation.run!("foundation:" <> case_id,fn ->
      true = Command.Lane.snapshot() == %{capacity: 32,outstanding: 0,fenced: false,obligations: []}
      :ok
    end,fn -> run_owned!(case_id,host_path,output) end)
  end

  defp run_owned!(case_id, host_path, output) do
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
      {observations, witnesses, barriers} = case case_id do
        "Q-02" -> {dependency_closure!(context), ~w(Q02.closure Q02.neutral Q02.no_sub),
          ["actual_detached_thirteen_graph_result_joined"]}
        "Q-09" -> {bootstrap!(context), ~w(Q09.bootstrap Q09.inheritance Q09.malformed),
          ["all_original_readers_ready_before_record_delivery", "four_native_creators_held_before_concurrent_launch",
           "original_partial_write_or_callback_held_before_cancel", "all_original_Root_waits_and_writer_retirements",
           "eight_closed_standard_handle_processes_observed_after_native_launch"]}
        value when value in ["Q-05", "Q-32"] -> {composition!(context),
          ~w(composition.invalid_placement composition.lean_managed_refusal composition.no_fallback),
          ["original_root_watch_before_authority_loss", "actual_native_refusal_before_acquisition",
           "cached_refusal_and_conflicting_operation_before_original_helper_exit",
           "actual_restrictive_placement_before_private_owner_invocation"]}
        _ -> raise ArgumentError, "ordinary source owner absent for #{case_id}; a different Q family is not a substitute witness"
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
        "witnesses" => witnesses, "observations" => observations,
        "cleanup" => "complete", "barriers" => ["all_tool_roots_exit_and_eof_then_actual_owner_DOWN",
          "complete_source_reverified_after_execution"] ++ barriers,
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
    Source.exact!(host, ~w(schema target seed repositories tools environment packages signing))
    true = host["schema"] == "sub.foundation.host/2" and host["target"] in @targets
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
    if host["signing"], do: Source.verify_pin!(host["signing"])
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

  defp bootstrap!(ctx) do
    reader = bootstrap_artifact!(ctx, "reader", ["build", "--example", "bootstrap_reader"], "example")
    owner = bootstrap_artifact!(ctx, "owner", ["test", "--no-run", "--lib"], "lib")
    input = Path.join(ctx.evidence, "bootstrap-input.json")
    output = Path.join(ctx.evidence, "bootstrap-result.json")
    write!(input, %{"schema" => "sub.foundation.bootstrap-input/1", "target" => ctx.host["target"],
      "source_identity" => identities(ctx.host), "seed" => ctx.host["seed"], "fixture" => reader["artifact"],
      "work" => Path.join(ctx.evidence, "bootstrap-work"), "output" => output})
    receipt = Command.run!(owner["artifact"]["path"],
      ["--exact", "bootstrap::foundation::bootstrap_histories", "--ignored", "--nocapture"],
      cd: ctx.evidence, env: [{"SUB_FOUNDATION_BOOTSTRAP_INPUT", input}], audit: ctx.commands,
      timeout: 600_000, max_output: 1_048_576,
      retirement_check: fn original ->
        observed = Source.json!(output)
        true = observed["schema"] == "sub.foundation.bootstrap-native/1" and observed["cleanup"] == "complete"
        true = original.root_exit_observed and original.output_complete and observed["owner_pid"] == original.os_pid
        :ok
      end)
    record = receipt |> Map.delete(:output) |> Map.new(fn {key, value} -> {to_string(key), value} end)
      |> Map.put("selected_native_fixture", owner["artifact"])
    Process.put({__MODULE__, :commands}, [record | Process.get({__MODULE__, :commands}, [])])
    observed = Source.json!(output)
    Source.exact!(observed, ~w(schema owner_pid target source_identity seed fixture cases closed_stdio oversize_refused_before_prepare concurrent_original_creators_joined cleanup))
    true = observed["target"] == ctx.host["target"] and observed["source_identity"] == identities(ctx.host)
    true = observed["seed"] == ctx.host["seed"] and observed["fixture"] == reader["artifact"]
    true = observed["oversize_refused_before_prepare"] and observed["concurrent_original_creators_joined"] == 4
    expected = ~w(valid-0 valid-1 valid-4096 concurrent-0 concurrent-1 concurrent-2 concurrent-3 oversize truncated trailing early-close close-midrecord cancel-before-write original-pending-operation original-deadline-held-reader)
    true = Enum.sort(Enum.map(observed["cases"], & &1["label"])) == Enum.sort(expected)
    true = Enum.map(observed["closed_stdio"], & &1["mask"]) == Enum.to_list(0..7)
    originals = observed["cases"] ++ Enum.map(observed["closed_stdio"], & &1["original"])
    for original <- originals do
      true = is_integer(original["original_pid"]) and original["original_pid"] > 0
      true = original["original_root_wait"] and original["original_writer_retired"] and original["original_scope_empty"]
      true = original["mode"] == "close" or original["independent_descendant_locator_absent"]
      true = original["inheritance"]["exact"] and original["inheritance"]["enumeration_resource_closed"]
    end
    [held] = Enum.filter(originals, &(&1["label"] == "original-pending-operation"))
    true = held["pending_operation_held"] and held["delivery"] == "Failed(Cancelled)"
    [mid_record] = Enum.filter(originals, &(&1["label"] == "close-midrecord"))
    true = mid_record["closed_mid_record_prefix"] == 2
    [expired] = Enum.filter(originals, &(&1["label"] == "original-deadline-held-reader"))
    true = expired["pending_operation_held"] and expired["delivery"] == "Failed(Deadline)"
    for artifact <- [reader, owner], do: Source.verify_pin!(artifact["artifact"])
    joined = %{"native_bootstrap" => observed, "product_owners" => bootstrap_product_owners!(ctx, reader["artifact"]),
      "public_installed_consumers" => bootstrap_public!(ctx, reader["artifact"]),
      "remote_profile_grammar" => bootstrap_profile!(ctx, reader["artifact"]),
      "reader" => reader, "owner" => owner, "input" => Source.pin!(input), "result" => Source.pin!(output)}
    write!(Path.join(ctx.evidence, "bootstrap-owner-observation.json"),
      Map.merge(joined, %{"schema" => "sub.foundation.bootstrap-owner-observation/1",
        "qualification_pass" => true, "scope" => "actual_target_full_lean_public_profile_bootstrap_original_resource_histories"}))
    joined
  end

  defp bootstrap_artifact!(ctx, label, prefix, kind) do
    directory = Path.join(ctx.evidence, "bootstrap-" <> label)
    args = prefix ++ ["--locked", "--offline", "--release", "--message-format=json-render-diagnostics",
      "--target", ctx.host["target"], "--target-dir", directory, "-p", "sub-custody", "--no-default-features"]
    Source.verify_pin!(ctx.host["tools"]["cargo"])
    output = SubBuild.Qualification.evidence_command!("cargo", args, Path.join(@root, "native"))
    Source.verify_pin!(ctx.host["tools"]["cargo"])
    messages = Enum.map(String.split(output, "\n", trim: true), &JSON.decode!/1)
    [built] = Enum.filter(messages, fn row -> row["reason"] == "compiler-artifact" and
      kind in get_in(row, ["target", "kind"]) and is_binary(row["executable"]) and
      (kind == "example" and get_in(row, ["target", "name"]) == "bootstrap_reader" or
       kind == "lib" and get_in(row, ["profile", "test"]) == true) end)
    path = absolute!(built["executable"])
    relative = Path.relative_to(path, directory)
    true = Path.type(relative) == :relative and not String.starts_with?(relative, "../")
    signature = SubBuild.Foundation.Signature.sign!(path, ctx.host["signing"], ctx.host["target"],
      @root, ctx.evidence, ctx.commands)
    %{"artifact" => Source.pin!(path), "signature" => signature,
      "compiler" => Map.take(built, ~w(package_id target profile features executable))}
  end

  defp composition!(ctx) do
    # Each feature closure has a distinct directory. A later lean build cannot
    # overwrite the full artifact, and only compiler-reported executable paths
    # enter the fixed producer. Final Windows signatures precede all pins.
    artifacts = Map.new([
      {"full", "sub-native", "subd", ["managed"], "--bin"},
      {"lean", "sub-native", "subd", [], "--bin"},
      {"independent", "sub-independent", "subd_ind", ["managed"], "--bin"},
      {"fixture", "sub-native", "startup_fixture", ["managed"], "--example"}
    ], fn {label, package, name, features, kind} ->
      directory = Path.join(ctx.evidence, "composition-" <> label)
      args = ["build", "--locked", "--offline", "--release", "--message-format=json-render-diagnostics",
        "--target", ctx.host["target"], "--target-dir", directory, "-p", package, kind, name, "--no-default-features"]
      args = if features == [], do: args, else: args ++ ["--features", Enum.join(features, ",")]
      Source.verify_pin!(ctx.host["tools"]["cargo"])
      output = SubBuild.Qualification.evidence_command!("cargo", args, Path.join(@root, "native"))
      Source.verify_pin!(ctx.host["tools"]["cargo"])
      messages = Enum.map(String.split(output, "\n", trim: true), &JSON.decode!/1)
      [built] = Enum.filter(messages, fn row -> row["reason"] == "compiler-artifact" and
        get_in(row, ["target", "name"]) == name and is_binary(row["executable"]) end)
      if kind == "--bin" do
        for row <- messages, row["reason"] == "compiler-artifact" do
          false = Enum.any?(row["features"], &(&1 in ~w(test-probes qualification)))
        end
      end
      path = absolute!(built["executable"])
      true = String.starts_with?(Path.relative_to(path, directory), "../") == false
      signature = SubBuild.Foundation.Signature.sign!(path, ctx.host["signing"], ctx.host["target"],
        @root, ctx.evidence, ctx.commands)
      {label, %{"artifact" => Source.pin!(path), "compiler" => Map.take(built, ~w(package_id target features executable)),
        "signature" => signature}}
    end)
    input = Path.join(ctx.evidence, "composition-input.json")
    output = Path.join(ctx.evidence, "composition-result.json")
    pins = Map.new(artifacts, fn {name, record} -> {name, record["artifact"]} end)
    write!(input, %{"schema" => "sub.foundation.composition-input/1", "target" => ctx.host["target"],
      "source_identity" => identities(ctx.host), "seed" => ctx.host["seed"], "artifacts" => pins,
      "work" => Path.join(ctx.evidence, "composition-work")})
    cwd = Path.join(@root, "apps/sub")
    env = [{"MIX_ENV", "test"}, {"MIX_BUILD_PATH", Path.join(ctx.evidence, "composition-beam")}]
    command!(ctx, "mix", ["deps.get", "--check-locked"], cwd, env)
    command!(ctx, "mix", ["compile", "--warnings-as-errors"], cwd, env)
    command!(ctx, "mix", ["run", "--no-start", "--no-compile", "--no-deps-check",
      Path.join(@root, "build_support/foundation_composition.exs"), input, output], cwd, env,
      registered_child: %{watcher: pins["fixture"]}, retirement_check: fn original ->
        receipt = Source.json!(output)
        Source.exact!(receipt, ~w(schema owner_pid target source_identity seed positive lean originals cleanup barriers))
        true = receipt["schema"] == "sub.foundation.composition-native/1" and receipt["cleanup"] == "complete"
        true = original.registered_child.valid and original.registered_child.registered_before_admission and
          original.registered_child.original_wait_observed and original.registered_child.watcher_down_observed
        true = receipt["owner_pid"] == original.registered_child.owner_pid and original.root_exit_observed and original.output_complete
        true = receipt["target"] == ctx.host["target"] and receipt["source_identity"] == identities(ctx.host)
        true = receipt["seed"] == ctx.host["seed"] and receipt["positive"]["original_root_exit"]
        true = length(receipt["originals"]) in 6..32
        for child <- receipt["originals"], do: true = child["eof"] and child["down"] and child["exit_status"] == 0
        :ok
      end)
    observed = Source.json!(output)
    Source.exact!(observed, ~w(schema owner_pid target source_identity seed positive lean originals cleanup barriers))
    true = observed["schema"] == "sub.foundation.composition-native/1" and observed["cleanup"] == "complete"
    true = observed["target"] == ctx.host["target"] and observed["source_identity"] == identities(ctx.host)
    true = observed["seed"] == ctx.host["seed"] and length(observed["originals"]) in 6..32
    true = observed["positive"]["original_root_exit"] and observed["lean"]["marker_absent_after_original_exit"]
    for original <- observed["originals"] do
      true = original["eof"] and original["down"] and original["exit_status"] == 0
      true = original["os_pid"] > 0
    end
    # This independent fixture embeds actual native Job/session placement. It
    # does not decode user-selected programs, commands or callback modules.
    placement = native_command!(ctx, pins["fixture"], ["composition-placement", pins["independent"]["path"],
      Path.join(ctx.evidence, "composition-placement")]) |> one_json!("sub.foundation.composition-placement/1")
    Source.exact!(placement, ~w(schema controller_pid generation owner_exit refusal stderr stdout_bytes session_record_absent original_helper_exit_and_pipe_joins controller_exit original_controller_wait))
    true = placement["controller_exit"] == 0 and placement["original_controller_wait"]
    true = placement["owner_exit"] != 0 and placement["session_record_absent"]
    true = placement["original_helper_exit_and_pipe_joins"] and placement["generation"]["artifact"] == pins["independent"]["sha256"]
    expected = if windows?(), do: "residual_job", else: "not a detached session leader"
    true = placement["refusal"] == expected and String.contains?(placement["stderr"], expected)
    for {_, pin} <- pins, do: Source.verify_pin!(pin)
    %{"products" => artifacts, "native_composition" => observed, "placement" => placement,
      "input" => Source.pin!(input), "result" => Source.pin!(output)}
  end

  defp native_command!(ctx, pin, args) do
    Source.verify_pin!(pin)
    receipt = Command.run!(pin["path"], args, cd: ctx.evidence, audit: ctx.commands,
      timeout: 60_000, max_output: 65_536)
    Source.verify_pin!(pin)
    record = receipt |> Map.delete(:output) |> Map.new(fn {key, value} -> {to_string(key), value} end)
      |> Map.put("selected_native_fixture", pin)
    Process.put({__MODULE__, :commands}, [record | Process.get({__MODULE__, :commands}, [])])
    receipt.output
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

  defp command!(ctx, tool, args, cwd, env \\ [], options \\ []) do
    pin = ctx.host["tools"][tool]
    Source.verify_pin!(pin)
    {executable, args} = launch(ctx, pin["path"], args)
    command_options = Keyword.merge([cd: cwd, env: env, audit: ctx.commands,
      timeout: 1_800_000, max_output: 8_388_608], options)
    receipt = if Keyword.has_key?(options, :registered_child) do
      # These fixed source-owned VMs require the interactive nonce and their
      # original independent OS watcher before workload admission.
      Command.run!(executable, args, command_options)
    else
      Command.scope!(executable, args, command_options)
    end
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
