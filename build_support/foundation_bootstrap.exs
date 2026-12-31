quote do
  alias SubBuild.Foundation.Source
  alias SubBuild.Qualification.Command
  defp bootstrap_product_owners!(ctx, reader) do
    for package <- ~w(sub-native sub-independent), variant <- ~w(full lean) do
      label = "bootstrap-" <> package <> "-" <> variant
      features = if variant == "full", do: ["managed"], else: []
      owner = selected_artifact!(ctx,label,package,["test","--no-run","--lib"],features,"lib",nil,true)
      input = Path.join(ctx.evidence,label <> "-input.json")
      output = Path.join(ctx.evidence,label <> "-result.json")
      write!(input,%{"schema" => "sub.foundation.bootstrap-product-input/1","target" => ctx.host["target"],
        "source_identity" => identities(ctx.host),"seed" => ctx.host["seed"],"fixture" => reader,
        "work" => Path.join(ctx.evidence,label <> "-work"),"output" => output,"product" => package,"variant" => variant})
      validate = fn observed ->
        Source.exact!(observed,~w(schema owner_pid target source_identity seed fixture product variant cases grammar cleanup))
        bootstrap_identity!(observed,ctx,reader,"sub.foundation.bootstrap-product/1")
        true = observed["product"] == package and observed["variant"] == variant
        true = Enum.map(observed["cases"],& &1["label"]) == ~w(null empty opaque maximum cancel expiry late-vm-check create-failure)
        for row <- observed["cases"], row["label"] not in ~w(create-failure late-vm-check) do
          true = row["original_wait"] and row["original_scope_empty"] and row["original_writer_retired"]
          true = row["root_committed_before_first_write"] and row["same_operation_no_second_create"]
          true = row["label"] == "null" or row["protected_control_before_release"]
        end
        [late] = Enum.filter(observed["cases"],&(&1["label"] == "late-vm-check"))
        true = late["original_end_rechecked_after_entered_vm_check"] and late["pre_create_refusal"] and
          late["creates"] == 0 and late["original_controller_joined"]
        true = Enum.map(observed["grammar"],& &1["case"]) == ~w(uppercase odd nonhex unknown duplicate oversized aggregate reserved_fd reserved_handle windows_alias)
        true = Enum.all?(observed["grammar"],&(&1["pre_create_refusal"] and &1["creates"] == 0))
        :ok
      end
      observed = bootstrap_owner!(ctx,owner["artifact"],"session::bootstrap_foundation::product_histories",
        "SUB_FOUNDATION_PRODUCT_BOOTSTRAP_INPUT",input,output,validate)
      %{"owner" => owner,"observation" => observed,"input" => Source.pin!(input),"result" => Source.pin!(output)}
    end
  end

  defp bootstrap_public!(ctx, reader) do
    fixture = selected_artifact!(ctx,"bootstrap-public-fixture","sub-native",["build","--example","startup_fixture"],
      ["managed"],"example","startup_fixture",false)
    for variant <- ~w(full lean) do
      products = for {package,name} <- [{"sub-native","subd"},{"sub-independent","subd_ind"}], into: %{} do
        features = if variant == "full", do: ["managed"], else: []
        {name,selected_artifact!(ctx,"bootstrap-public-" <> name <> "-" <> variant,package,
          ["build","--bin",name],features,"bin",name,false)}
      end
      label = "bootstrap-public-" <> variant
      input = Path.join(ctx.evidence,label <> "-input.json")
      output = Path.join(ctx.evidence,label <> "-result.json")
      write!(input,%{"schema" => "sub.foundation.bootstrap-public-input/1","target" => ctx.host["target"],
        "source_identity" => identities(ctx.host),"seed" => ctx.host["seed"],"variant" => variant,
        "products" => products,"fixture" => fixture["artifact"],"reader" => reader,"signing" => ctx.host["signing"],
        "work" => Path.join(ctx.evidence,label <> "-work")})
      cwd = Path.join(@root,"apps/sub")
      env = [{"MIX_ENV","test"},{"MIX_BUILD_PATH",Path.join(ctx.evidence,label <> "-beam")}]
      command!(ctx,"mix",["deps.get","--check-locked"],cwd,env)
      command!(ctx,"mix",["compile","--warnings-as-errors"],cwd,env)
      validate = fn observed ->
        Source.exact!(observed,~w(schema owner_pid target source_identity seed variant installed public_refusals direct independent diagnostics original_local_charges cleanup))
        true = observed["schema"] == "sub.foundation.bootstrap-public/1" and observed["cleanup"] == "complete"
        true = observed["target"] == ctx.host["target"] and observed["source_identity"] == identities(ctx.host)
        true = observed["seed"] == ctx.host["seed"] and observed["variant"] == variant
        true = observed["original_local_charges"] == %{"direct" => 0,"independent" => 0}
        true = Enum.map(observed["direct"],& &1["payload"]) == ~w(empty opaque maximum secret)
        for row <- observed["direct"] ++ [observed["independent"]] do
          true = row["original_guardian"]["original_exit_observed"] and row["original_guardian"]["watcher_DOWN"]
          true = row["original_session_DOWN"] and row["inheritance"]["exact"]
        end
        true = observed["independent"]["original_connection_DOWN"] and observed["independent"]["original_operation_reconciled_without_replay"]
        true = observed["independent"]["caller_store"]["committed_before_prepare"] and observed["independent"]["caller_store"]["unchanged_after_original_cleanup"]
        :ok
      end
      command!(ctx,"mix",["run","--no-start","--no-compile","--no-deps-check",
        Path.join(@root,"build_support/foundation_bootstrap_public.exs"),input,output],cwd,env,
        timeout: 600_000, registered_child: %{watcher: fixture["artifact"]}, retirement_check: fn original ->
          observed = Source.json!(output)
          :ok = validate.(observed)
          true = original.registered_child.valid and original.registered_child.registered_before_admission and
            original.registered_child.original_wait_observed and original.registered_child.watcher_down_observed
          true = observed["owner_pid"] == original.registered_child.owner_pid and original.root_exit_observed and original.output_complete
          :ok
        end)
      observed = Source.json!(output)
      :ok = validate.(observed)
      %{"products" => products,"fixture" => fixture,"observation" => observed,"input" => Source.pin!(input),"result" => Source.pin!(output)}
    end
  end

  defp bootstrap_profile!(ctx, reader) do
    owner = selected_artifact!(ctx,"bootstrap-profiles","sub-agent",["test","--no-run","--bin","sub-agent"],
      ["direct","independent"],"bin","sub-agent",true)
    input = Path.join(ctx.evidence,"bootstrap-profiles-input.json")
    output = Path.join(ctx.evidence,"bootstrap-profiles-result.json")
    write!(input,%{"schema" => "sub.foundation.bootstrap-profile-input/1","target" => ctx.host["target"],
      "source_identity" => identities(ctx.host),"seed" => ctx.host["seed"],"fixture" => reader,
      "work" => Path.join(ctx.evidence,"bootstrap-profiles-work"),"output" => output})
    observed = bootstrap_owner!(ctx,owner["artifact"],"profile::foundation_bootstrap_profiles",
      "SUB_FOUNDATION_BOOTSTRAP_PROFILE_INPUT",input,output,fn value ->
        Source.exact!(value,~w(schema owner_pid target source_identity seed fixture cases cleanup))
        bootstrap_identity!(value,ctx,reader,"sub.foundation.bootstrap-profile/1")
        true = Enum.map(value["cases"],& &1["case"]) == ~w(default_denies_bootstrap explicit_denial explicit_permission null_without_permission malformed_canonical aggregate_limit resolved_environment duplicate_profile unknown_profile)
        :ok
      end)
    %{"owner" => owner,"observation" => observed,"input" => Source.pin!(input),"result" => Source.pin!(output)}
  end

  defp bootstrap_identity!(observed,ctx,reader,schema) do
    true = observed["schema"] == schema and observed["cleanup"] == "complete"
    true = observed["target"] == ctx.host["target"] and observed["source_identity"] == identities(ctx.host)
    true = observed["seed"] == ctx.host["seed"] and observed["fixture"] == reader
    :ok
  end
  defp bootstrap_owner!(ctx,artifact,exact_case,variable,input,output,validate) do
    receipt = Command.run!(artifact["path"],["--exact",exact_case,"--ignored","--nocapture"],
      cd: ctx.evidence,env: [{variable,input}],audit: ctx.commands,timeout: 600_000,max_output: 1_048_576,
      retirement_check: fn original ->
        observed = Source.json!(output)
        :ok = validate.(observed)
        true = observed["owner_pid"] == original.os_pid and original.root_exit_observed and original.output_complete
        :ok
      end)
    Source.verify_pin!(artifact)
    record = receipt |> Map.delete(:output) |> Map.new(fn {key,value} -> {to_string(key),value} end) |> Map.put("selected_native_fixture",artifact)
    Process.put({__MODULE__,:commands},[record|Process.get({__MODULE__,:commands},[])])
    observed = Source.json!(output)
    :ok = validate.(observed)
    observed
  end

  defp selected_artifact!(ctx,label,package,prefix,features,kind,name,test?) do
    directory = Path.join(ctx.evidence,label <> "-build")
    args = prefix ++ ["--locked","--offline","--release","--message-format=json-render-diagnostics",
      "--target",ctx.host["target"],"--target-dir",directory,"-p",package,"--no-default-features"]
    args = if features == [], do: args, else: args ++ ["--features",Enum.join(features,",")]
    Source.verify_pin!(ctx.host["tools"]["cargo"])
    output = SubBuild.Qualification.evidence_command!("cargo",args,Path.join(@root,"native"))
    Source.verify_pin!(ctx.host["tools"]["cargo"])
    messages = Enum.map(String.split(output,"\n",trim: true),&JSON.decode!/1)
    [built] = Enum.filter(messages,fn row -> row["reason"] == "compiler-artifact" and is_binary(row["executable"]) and
      kind in get_in(row,["target","kind"]) and (is_nil(name) or get_in(row,["target","name"]) == name) and
      get_in(row,["profile","test"]) == test? end)
    if hd(prefix) == "build" and "--bin" in prefix do
      for row <- messages, row["reason"] == "compiler-artifact" do
        false = Enum.any?(row["features"],&(&1 in ~w(test-probes qualification)))
      end
    end
    path = absolute!(built["executable"])
    relative = Path.relative_to(path,directory)
    true = Path.type(relative) == :relative and not String.starts_with?(relative,"../")
    signature = SubBuild.Foundation.Signature.sign!(path,ctx.host["signing"],ctx.host["target"],@root,ctx.evidence,ctx.commands)
    %{"artifact" => Source.pin!(path),"signature" => signature,"compiler" => Map.take(built,~w(package_id target profile features executable))}
  end
end
