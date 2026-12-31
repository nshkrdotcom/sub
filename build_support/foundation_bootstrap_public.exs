# Fixed Q09 public/installed consumers. No decoded callback or command registry.
Code.require_file("foundation_source.exs", __DIR__)
Code.require_file("command_child.exs", __DIR__)
SubBuild.CommandChild.admit!()

defmodule SubBuild.Foundation.BootstrapDiagnosticHandler do
  @moduledoc false
  def log(event,%{config: %{table: table}}) do
    ordinal = :ets.update_counter(table,:count,{2,1,513,513})
    if ordinal <= 512 do
      bytes = :erlang.term_to_binary(event)
      if byte_size(bytes) <= 16_384, do: :ets.insert(table,{ordinal,bytes}),
        else: :ets.insert(table,{:overflow,true})
    else
      :ets.insert(table,{:overflow,true})
    end
    :ok
  rescue
    ArgumentError -> :ok # A removed handler cannot grant a successful receipt.
  end
end

defmodule SubBuild.Foundation.BootstrapPublic do
  alias SubBuild.Foundation.Source
  alias Mix.Tasks.Compile.SubNative.{Command, Native}
  alias SubInd.Contract.RecoveryAnchor
  @secret <<"Q09-opaque-sentinel-6ac591a304e8416fbf2a38ec76140975", 0, 255, 128>>
  @trace %{trace_id: <<0x31::128>>, span_id: <<0x32::64>>, parent_span_id: <<0x33::64>>

  def run!(input, output) do
    Process.flag(:trap_exit, true)
    Process.put(:bootstrap_handles, [])
    Process.put(:bootstrap_watchers, %{})
    config = Source.json!(input)
    Source.exact!(config, ~w(schema target source_identity seed variant products fixture reader signing work))
    true = config["schema"] == "sub.foundation.bootstrap-public-input/1" and config["variant"] in ~w(full lean)
    Source.exact!(config["products"], ~w(subd subd_ind))
    for pin <- [config["fixture"], config["reader"]], do: Source.verify_pin!(pin)
    false = File.exists?(config["work"])
    File.mkdir!(config["work"])
    Process.put(:bootstrap_context, %{config: config, audit: Path.join(config["work"], "commands")})
    native!(["private-dir", Path.join(config["work"], "caller")])
    private!(Path.join(config["work"], "caller"))
    configure_signatures!(config["signing"])
    installed = install!(config)
    {:ok, _} = Application.ensure_all_started(:sub)
    :ok = SubInd.Runtime.ensure_started()
    observer = self()
    for owner <- [Sub.Runtime.Ledger, SubInd.Runtime.Ledger] do
      :persistent_term.put({owner,:cut},fn records -> send(observer,{:bootstrap_ledger,owner,map_size(records)}) end)
    end
    diagnostics = diagnostic_start!()
    malformed = invalid_public!()
    direct = direct!()
    independent = independent!()
    observed_diagnostics = diagnostic_stop!(diagnostics)
    reject_secret!(observed_diagnostics)
    true = Process.get(:bootstrap_handles) == [] and map_size(Process.get(:bootstrap_watchers)) == 0
    direct_admission = admission_empty!(Sub.Runtime.Ledger)
    independent_admission = admission_empty!(SubInd.Runtime.Ledger)
    true = direct_admission.outstanding == 0 and independent_admission.outstanding == 0
    result = %{"schema" => "sub.foundation.bootstrap-public/1", "owner_pid" => String.to_integer(System.pid()),
      "target" => config["target"], "source_identity" => config["source_identity"], "seed" => config["seed"],
      "variant" => config["variant"], "installed" => installed, "public_refusals" => malformed,
      "direct" => direct, "independent" => independent, "diagnostics" => observed_diagnostics,
      "original_local_charges" => %{"direct" => direct_admission.outstanding, "independent" => independent_admission.outstanding},
      "cleanup" => "complete"}
    reject_secret!(result)
    File.write!(output, JSON.encode!(result) <> "\n", [:exclusive, :sync])
  catch
    _, _ ->
      # Never let the helper VM's exit stand in for an unobserved Independent
      # owner or a pending original Direct acquisition. Keep this exact VM and
      # its actors alive after the immutable failed observation. No next case.
      try do
        File.write!(output, JSON.encode!(%{"schema" => "sub.foundation.bootstrap-public-failure/1",
          "owner_pid" => String.to_integer(System.pid()), "state" => "executed_failed",
          "reason" => "original_public_bootstrap_assertion_failed", "cleanup" => "unconfirmed",
          "qualification_pass" => false}) <> "\n", [:exclusive, :sync])
      catch _, _ -> :ok end
      Enum.each(Process.get(:bootstrap_handles, []), fn {product, handle} ->
        try do
          apply(product, :kill, [handle, [scope: :containment, timeout: 5_000]])
          apply(product, :wait, [handle, [timeout: 7_000]])
        catch _, _ -> :ok end
      end)
      retain_failed_originals()
  end

  defp retain_failed_originals do
    # Exact actors/Ports remain owned. An outer logical timeout fences its
    # command lane; it cannot cancel this VM into a reusable native slot.
    receive do _ -> retain_failed_originals() end
  end
  defp config, do: Process.get(:bootstrap_context).config
  defp cwd, do: config()["work"]
  defp hash(bytes), do: Source.sha(bytes)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
  defp scope, do: if(match?({:win32, _}, :os.type()), do: :strong, else: :root)
  defp native!(args) do
    pin = config()["fixture"]
    Source.verify_pin!(pin)
    result = Command.run!(pin["path"], args, cd: cwd(), audit: Process.get(:bootstrap_context).audit,
      timeout: 20_000, max_output: 65_536)
    Source.verify_pin!(pin)
    result.output
  end
  defp private!(path) do
    observation = native!(["private-check", path]) |> String.trim() |> Source.decode!()
    Source.exact!(observation, ~w(schema path private_owner_and_access plain_object))
    true = observation["schema"] == "sub.fixture.private-object/1" and observation["path"] == path
    true = observation["private_owner_and_access"] and observation["plain_object"]
    observation
  end
  defp configure_signatures!(nil), do: :ok
  defp configure_signatures!(pin) do
    Source.verify_pin!(pin)
    value = Source.json!(pin["path"])
    script = Path.join(Keyword.fetch!(Mix.Project.config(), :sub_source_root), "scripts/release-sign.ps1")
    true = Source.pin!(script)["sha256"] == value["release_script_sha256"]
    policy = %{trust: "release", publisher_thumbprint: value["publisher_thumbprint"],
      powershell: value["powershell"], powershell_sha256: value["powershell_sha256"],
      signtool: value["signtool"], signtool_sha256: value["signtool_sha256"],
      release_script: script, release_script_sha256: value["release_script_sha256"]}
    Application.put_env(:sub, :native_signature_policies, %{value["policy_id"] => policy})
  end
  defp install!(config) do
    bundle = Path.join(cwd(), "bundle")
    File.mkdir!(bundle)
    provenance = Native.source_provenance!("source")
    entries = for {product, record} <- Enum.sort(config["products"]) do
      pin = record["artifact"]
      Source.verify_pin!(pin)
      signature = case record["signature"]["policy"] do
        "native-linux-no-authenticode" -> nil
        %{"trust" => "release", "timestamp_required" => true} = observed ->
          Source.verify_pin!(record["signature"]["receipt"])
          true = Source.json!(record["signature"]["receipt"]["path"]) == observed
          Map.take(observed, ~w(policy_id trust publisher_thumbprint timestamp_required))
      end
      name = SubCore.Host.NativeManifest.asset_name(product, config["target"], config["variant"], pin["sha256"])
      File.write!(Path.join(bundle, name), Source.bytes!(pin["path"], 67_108_864), [:exclusive, :sync])
      unless match?({:win32, _}, :os.type()), do: File.chmod!(Path.join(bundle, name), 0o700)
      %{"product" => product, "target" => config["target"], "variant" => config["variant"],
        "features" => if(config["variant"] == "full", do: ["managed"], else: []),
        "capabilities" => if(config["variant"] == "full", do: ["bootstrap", "managed_data"], else: ["bootstrap"]),
        "name" => name, "size" => pin["bytes"], "sha256" => pin["sha256"],
        "provenance" => provenance, "signature_policy" => signature}
    end
    manifest = %{"schema" => "sub.native/2", "family_version" => "0.2.0", "protocol" => %{"major" => 3, "minor" => 0}, "products" => entries}
    :ok = SubCore.Host.NativeManifest.validate(manifest)
    raw = JSON.encode!(manifest)
    File.write!(Path.join(bundle, "native-manifest.json"), raw, [:exclusive, :sync])
    Application.put_env(:sub, :native_variant, if(config["variant"] == "full", do: :full, else: :lean))
    Application.put_env(:sub, :native, :prebuilt)
    Application.put_env(:sub, :native_bundle, %{directory: bundle, manifest: "native-manifest.json", sha256: hash(raw)})
    Application.put_env(:sub, :native_install_root, Path.join(cwd(), "operational-store"))
    Native.prebuilt!()
    for product <- ~w(subd subd_ind), into: %{} do
      {:ok, artifact} = SubCore.Host.Artifact.installed(:sub, product)
      true = artifact.sha256 == config["products"][product]["artifact"]["sha256"] and artifact.variant == config["variant"]
      {product, %{"artifact" => Source.pin!(artifact.path), "manifest_sha256" => artifact.manifest_sha256,
        "receipt" => Source.pin!(Path.join(to_string(:code.priv_dir(:sub)), "installed-#{product}.json"))}}
    end
  end
  defp options(bytes) do
    env = case System.get_env("SystemRoot") do nil -> %{}; value -> %{"SystemRoot" => value} end
    [bootstrap: bytes, cwd: cwd(), env_mode: :replace, env: env, stdin: :closed,
      stdout: :discard, stderr: :discard, containment: scope(), deadline_ms: 15_000,
      cancel_plan: [kill: 0], output: %{bytes: 0, overflow: :block, retention_ms: 60_000}, trace: @trace]
  end
  defp invalid_public! do
    base = Keyword.delete(options(nil), :bootstrap)
    values = [bootstrap: :binary.copy(<<0>>, 4097), bootstrap: %{bytes_hex: "00"}, bootstrap: [0]]
    records = for {key, value} <- values do
      {:error, %SubCore.Contract.Error{code: :invalid_spec, stage: :validation} = failure} =
        Sub.spawn(config()["reader"]["path"], ["absent", Path.join(cwd(), "invalid-must-not-exist")], [{key, value} | base])
      reject_secret!(failure)
      %{"kind" => if(is_binary(value), do: "oversized_binary", else: if(is_map(value), do: "encoded_map", else: "list")),
        "code" => Atom.to_string(failure.code)}
    end
    for name <- ["SUB_BOOTSTRAP_FD", "SUB_BOOTSTRAP_HANDLE"] ++
        if(match?({:win32, _}, :os.type()), do: ["sub_bootstrap_fd", "Sub_Bootstrap_Handle"], else: []) do
      {:error, %SubCore.Contract.Error{code: :invalid_spec}} = Sub.spawn(config()["reader"]["path"], [],
        Keyword.put(options(@secret), :env, %{name => "7"}))
    end
    {:error, %SubCore.Contract.Error{code: :invalid_spec}} = Sub.spawn(config()["reader"]["path"], [],
      [bootstrap: <<1>>, bootstrap: <<2>>] ++ base)
    {:error, %SubCore.Contract.Error{code: :invalid_spec}} = Sub.spawn(config()["reader"]["path"], [],
      options(:binary.copy(<<0>>, 4096)) |> Keyword.put(:env, %{"LARGE" => String.duplicate("x", 245_504)}))
    false = File.exists?(Path.join(cwd(), "invalid-must-not-exist"))
    true = Sub.Runtime.local_admission().outstanding == 0
    records ++ [%{"kind" => "reserved_environment", "code" => "invalid_spec"},
      %{"kind" => "duplicate_option", "code" => "invalid_spec"}, %{"kind" => "aggregate_START", "code" => "invalid_spec"}]
  end
  defp direct! do
    for {bytes, name} <- [{<<>>, "empty"}, {<<0,255,0,128>>, "opaque"}, {:binary.copy(<<0x5c>>,4096), "maximum"}, {@secret, "secret"}] do
      path = Path.join([cwd(), "caller", "direct-" <> name])
      {:ok, handle} = Sub.spawn(config()["reader"]["path"], ["consume", path], options(bytes))
      remember(Sub, handle)
      {:ok, {Sub.Runtime, actor, _, {_, monitor}} = binding} = Sub.bind(handle)
      state = :sys.get_state(actor)
      %{port: port} = state.conn
      {:os_pid, guardian} = Port.info(port, :os_pid)
      watcher = watch!(guardian)
      reject_secret!(:sys.get_status(actor))
      {:ok, result} = Sub.wait(handle, timeout: 15_000)
      result!(result)
      {:ok, status} = Sub.status(handle)
      metadata!(status, bytes)
      ^bytes = File.read!(path)
      inventory = inventory!(path, bytes)
      :ok = Sub.forget(handle)
      down!(actor, monitor)
      :ok = Sub.unbind(binding)
      retired = watched!(watcher)
      forget(Sub, handle)
      %{"payload" => name, "bytes" => byte_size(bytes), "sha256" => hash(bytes),
        "original_pid" => status.pid, "original_guardian" => retired, "root_exit" => inspect(result.root_exit),
        "cleanup" => inspect(result.cleanup), "bootstrap" => status.bootstrap, "inheritance" => inventory,
        "original_session_DOWN" => true}
    end
  end
  defp independent! do
    namespace = :crypto.strong_rand_bytes(16)
    directory = Path.join(cwd(), hex(namespace))
    audit = Path.join(cwd(), "independent-audit")
    native!(["private-dir", directory]); native!(["private-dir", audit])
    {:ok, artifact} = SubCore.Host.Artifact.installed(:sub, "subd_ind")
    Application.put_env(:sub, :independent_namespaces, [%{id: namespace, path: directory,
      audit_dir: audit, priv: to_string(:code.priv_dir(:sub)), package_version: "0.2.0", sha256: artifact.sha256, mode: :current}])
    {:ok, client} = SubInd.Local.client()
    path = Path.join([cwd(), "caller", "independent-secret"])
    opts = options(@secret) ++ [session_id: :crypto.strong_rand_bytes(16), operation_id: :crypto.strong_rand_bytes(16), claim_ms: 30_000]
    {:ok, anchor, raw} = SubInd.plan(client, namespace, config()["reader"]["path"], ["consume", path], opts)
    true = RecoveryAnchor.matches?(anchor, raw)
    true = Source.decode!(raw)["bootstrap"] == %{"bytes_hex" => hex(@secret)}
    claim = :crypto.strong_rand_bytes(16)
    store = Path.join([cwd(), "caller", "exact-intent.term"])
    # One exact atomic caller-owned commitment, before any prepare. Recovery
    # reads the original bytes; it never redacts then reconstructs a digest.
    persisted = :erlang.term_to_binary({anchor, raw, claim})
    File.write!(store, persisted, [:exclusive, :sync])
    unless match?({:win32, _}, :os.type()), do: File.chmod!(store, 0o600)
    protected = private!(store)
    {^anchor, ^raw, ^claim} = store |> File.read!() |> :erlang.binary_to_term([:safe])
    refusals = malformed_intents!(client, anchor, raw, directory)
    reject_secret!(RecoveryAnchor.portable(anchor)); reject_secret!(RecoveryAnchor.wire(anchor)); reject_secret!(inspect(anchor))
    {:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
    generation = Source.json!(Path.join(directory, "generation"))
    [record] = Enum.filter(generation["records"], &(&1["anchor"]["ids"] == RecoveryAnchor.wire(anchor)["ids"]))
    guardian = record["owner"]["pid"]
    true = is_integer(guardian) and guardian > 0
    watcher = watch!(guardian, "watch-retention")
    reject_secret!(generation)
    {:ok, handle} = SubInd.connect(client, anchor, attach_id: claim, timeout: 15_000)
    remember(SubInd, handle)
    {:ok, {SubInd.Runtime, actor, _, _, {_, monitor}} = binding} = SubInd.bind(handle)
    worker = :sys.get_state(actor).worker
    worker_monitor = Process.monitor(worker)
    {:ok, initial} = SubInd.start(handle, raw, timeout: 15_000)
    {:ok, result} = SubInd.wait(handle, timeout: 15_000)
    result!(result)
    {:ok, status} = SubInd.status(handle)
    metadata!(status, @secret)
    @secret = File.read!(path)
    inventory = inventory!(path, @secret)
    reject_secret!(:sys.get_status(actor)); reject_secret!(:sys.get_status(worker))
    {:ok, observation} = SubInd.inspect(client, namespace, anchor.handle.id)
    reject_secret!(observation)
    {:ok, repeated} = SubInd.reconcile_start(handle, timeout: 5_000)
    true = repeated.pid == initial.pid and repeated.startup_operation == initial.startup_operation
    native_files = inspect_files!(directory)
    :ok = SubInd.forget(handle)
    down!(actor, monitor); down!(worker, worker_monitor)
    :ok = SubInd.unbind(binding)
    retired = watched!(watcher)
    forget(SubInd, handle)
    ^persisted = File.read!(store)
    native_after = inspect_files!(directory)
    manifest = Path.join(to_string(:code.priv_dir(:sub)), "manifests")
    manifest_files = inspect_files!(manifest)
    %{"original_pid" => initial.pid, "original_guardian" => retired, "original_session_DOWN" => true,
      "original_connection_DOWN" => true, "bootstrap" => status.bootstrap, "inheritance" => inventory,
      "original_operation_reconciled_without_replay" => true, "anchor" => RecoveryAnchor.portable(anchor),
      "caller_store" => %{"bytes" => byte_size(persisted), "sha256" => hash(persisted), "exact_raw_sha256" => hash(raw),
        "access" => protected, "committed_before_prepare" => true, "unchanged_after_original_cleanup" => true},
      "malformed_intents" => refusals, "native_records_before" => native_files, "native_records_after" => native_after,
      "package_manifests" => manifest_files, "cleanup" => inspect(result.cleanup)}
  end
  defp malformed_intents!(client, anchor, raw, directory) do
    base = Source.decode!(raw)
    cases = [
      {"uppercase", JSON.encode!(put_in(base, ["bootstrap", "bytes_hex"], "FF"))},
      {"odd", JSON.encode!(put_in(base, ["bootstrap", "bytes_hex"], "0"))},
      {"nonhex", JSON.encode!(put_in(base, ["bootstrap", "bytes_hex"], "xx"))},
      {"unknown", JSON.encode!(put_in(base, ["bootstrap", "extra"], true))},
      {"oversized", JSON.encode!(put_in(base, ["bootstrap", "bytes_hex"], String.duplicate("00",4097)))},
      {"duplicate", String.replace(raw, "\"bytes_hex\":", "\"bytes_hex\":\"00\",\"bytes_hex\":", global: false)},
      {"aggregate", JSON.encode!(Map.put(base, "env", [["LARGE",String.duplicate("x",245_504)]]))}
    ]
    for {name, candidate} <- cases do
      digest = hash(candidate)
      invalid = %{anchor | digest: digest, profile_sha256: digest}
      {:error, %SubCore.Contract.Error{code: :invalid_spec, stage: :validation} = error} = SubInd.prepare(client, invalid, candidate)
      reject_secret!(error)
      false = File.exists?(Path.join(directory, hex(anchor.handle.id)))
      %{"case" => name, "code" => "invalid_spec", "original_session_not_reserved" => true}
    end
  end
  defp result!(result) do
    true = result.root_exit in [{:code,0}, {:windows_code,0}]
    true = result.cleanup == {:confirmed, scope()} and result.output_complete? and result.stream_summaries == %{}
  end
  defp metadata!(status, bytes) do
    true = status.bootstrap == %{"bytes" => byte_size(bytes), "sha256" => hash(bytes), "written_prefix" => byte_size(bytes)+4, "state" => "complete"}
    true = status.retained_bytes == 0 and status.streams == %{}
    true = Enum.all?(status.interaction["resources"], fn {_, count} -> count == 0 end)
    reject_secret!(status)
  end
  defp inventory!(path, bytes) do
    value = Source.json!(path <> ".inheritance.json")
    true = value["schema"] == "sub.fixture.inheritance/1" and value["exact"] and value["enumeration_resource_closed"]
    false = Map.has_key?(value["environment_after_locator_removal"], "SUB_BOOTSTRAP_FD")
    false = Map.has_key?(value["environment_after_locator_removal"], "SUB_BOOTSTRAP_HANDLE")
    if byte_size(bytes) > 16 do
      false = String.contains?(JSON.encode!(value), hex(bytes))
      false = String.contains?(JSON.encode!(value), bytes)
    end
    value
  end
  defp inspect_files!(root) do
    files = walk!(root, 0)
    true = length(files) <= 1024
    true = Enum.sum(Enum.map(files, & &1["bytes"])) <= 4_194_304
    files
  end
  defp walk!(root, depth) do
    true = depth <= 8
    File.ls!(root) |> Enum.sort() |> Enum.flat_map(fn name ->
      path = Path.join(root,name)
      case File.lstat!(path) do
        %{type: :directory} -> walk!(path,depth+1)
        %{type: :regular,size: size} when size <= 1_048_576 ->
          raw = Source.bytes!(path,1_048_576)
          false = String.contains?(raw,@secret) or String.contains?(raw,hex(@secret))
          [Source.pin!(path)]
        %{type: :other} -> [] # The actual protected local socket is not a persisted representation.
        _ -> raise "unreviewed native persisted object"
      end
    end)
  end
  defp reject_secret!(value) do
    text = inspect(value, limit: :infinity, printable_limit: :infinity)
    true = byte_size(text) <= 1_048_576
    false = String.contains?(text, "Q09-opaque-sentinel-6ac591a304e8416fbf2a38ec76140975") or String.contains?(text,hex(@secret))
    :ok
  end
  defp remember(product,handle), do: Process.put(:bootstrap_handles,[{product,handle}|Process.get(:bootstrap_handles)])
  defp forget(product,handle), do: Process.put(:bootstrap_handles,List.delete(Process.get(:bootstrap_handles),{product,handle}))
  defp down!(actor,monitor) do
    receive do {:DOWN,^monitor,:process,^actor,_} -> :ok after 15_000 -> raise "original actor retirement missing" end
  end
  defp admission_empty!(owner) do
    observed = GenServer.call(owner,:admission)
    if observed.outstanding == 0, do: observed, else: (
      receive do {:bootstrap_ledger,^owner,0} -> admission_empty!(owner)
      after 15_000 -> raise "original local ledger retirement missing" end)
  end
  defp watch!(pid,mode \\ "watch") do
    pin = config()["fixture"]
    platform = if match?({:win32,_},:os.type()), do: [:overlapped_io], else: []
    port = Port.open({:spawn_executable,String.to_charlist(pin["path"])},platform ++
      [:binary,:use_stdio,:hide,:eof,:exit_status,args: [String.to_charlist(mode),Integer.to_charlist(pid)]])
    monitor = :erlang.monitor(:port,port)
    {:os_pid, watcher} = Port.info(port,:os_pid)
    Process.put(:bootstrap_watchers,Map.put(Process.get(:bootstrap_watchers),port,%{monitor: monitor,pid: watcher,original: pid}))
    "ready" = line!(port)
    port
  end
  defp line!(port,acc \\ "",timeout \\ 15_000),
    do: line_until!(port,acc,System.monotonic_time(:millisecond)+timeout)
  defp line_until!(port,acc,ending) do
    receive do
      {^port,{:data,bytes}} ->
        next = acc <> bytes
        true = byte_size(next) <= 64
        if String.ends_with?(next,"\n"), do: String.trim(next), else: line_until!(port,next,ending)
    after max(ending-System.monotonic_time(:millisecond),0) -> raise "original watcher barrier missing" end
  end
  defp watched!(port) do
    row = Process.get(:bootstrap_watchers)[port]
    "exited" = line!(port,"",95_000)
    true = Port.command(port,<<1>>,[:nosuspend])
    retire_watcher!(port,false,nil,System.monotonic_time(:millisecond)+15_000)
    if Port.info(port), do: Port.close(port)
    receive do {:DOWN,monitor,:port,^port,_} when monitor == row.monitor -> :ok after 15_000 -> raise "original watcher driver DOWN missing" end
    Process.put(:bootstrap_watchers,Map.delete(Process.get(:bootstrap_watchers),port))
    %{"original_pid" => row.original,"watcher_pid" => row.pid,"wait_opened_before_forget" => true,
      "original_exit_observed" => true,"watcher_eof" => true,"watcher_exit" => 0,"watcher_DOWN" => true}
  end
  defp retire_watcher!(_port,true,0,_ending), do: :ok
  defp retire_watcher!(port,eof,status,ending) do
    receive do
      {^port,:eof} -> retire_watcher!(port,true,status,ending)
      {^port,{:exit_status,code}} -> true = code == 0; retire_watcher!(port,eof,code,ending)
      {:EXIT,^port,:normal} -> retire_watcher!(port,eof,status,ending)
    after max(ending-System.monotonic_time(:millisecond),0) -> raise "original watcher EOF/exit missing" end
  end
  defp diagnostic_start! do
    {:ok, owner} = Agent.start_link(fn -> [] end)
    id = {__MODULE__,make_ref()}
    :ok = :telemetry.attach_many(id,[[:sub,:spawn,:stop],[:sub,:native,:failure],[:sub_ind,:native,:failure],[:sub,:artifact,:verify]],
      fn event,measurements,metadata,pid ->
        record = %{event: event,measurements: measurements,metadata: metadata}
        Agent.update(pid,fn rows -> if length(rows) < 512, do: [record|rows], else: [:overflow] end)
      end,owner)
    table = :ets.new(:bootstrap_diagnostics,[:set,:public,write_concurrency: true])
    true = :ets.insert_new(table,{:count,0})
    logger = SubBuild.Foundation.BootstrapDiagnosticHandler
    :ok = :logger.add_handler(logger,logger,%{level: :all,config: %{table: table}})
    :ok = :logger.emergency("sub_q09_diagnostic_control")
    {id,owner,logger,table}
  end
  defp diagnostic_stop!({id,owner,logger,table}) do
    :ok = :telemetry.detach(id)
    :ok = :logger.remove_handler(logger)
    rows = Agent.get(owner,& &1)
    false = :overflow in rows
    Agent.stop(owner)
    [] = :ets.lookup(table,:overflow)
    [{:count,count}] = :ets.lookup(table,:count)
    logs = for {ordinal,bytes} <- :ets.tab2list(table),is_integer(ordinal),do: {ordinal,bytes}
    true = length(logs) == count and count <= 512
    true = Enum.any?(logs,fn {_,bytes} -> String.contains?(bytes,"sub_q09_diagnostic_control") end)
    log_pins = logs |> Enum.sort() |> Enum.map(fn {ordinal,bytes} ->
      reject_secret!(:erlang.binary_to_term(bytes,[:safe]))
      false = String.contains?(bytes,@secret) or String.contains?(bytes,hex(@secret))
      %{"ordinal" => ordinal,"bytes" => byte_size(bytes),"sha256" => hash(bytes)}
    end)
    %{"events" => Enum.map(Enum.reverse(rows),fn row -> %{"event" => Enum.map(row.event,&Atom.to_string/1),
      "measurements" => inspect(row.measurements),"metadata" => inspect(row.metadata)} end), "bounded" => true,
      "default_actor_status_redacted" => true,"actual_logger_events" => log_pins,
      "logger_event_bound" => 512,"logger_event_bytes" => 16_384,"logger_source_terms_secret_scanned" => true}
  end
end

[input,output] = System.argv()
SubBuild.Foundation.BootstrapPublic.run!(input,output)
