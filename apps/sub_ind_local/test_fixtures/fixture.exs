defmodule SubIndLocal.TestFixture do
  @moduledoc false
  alias SubInd.Contract.RecoveryAnchor
  alias SubIndLocal.Artifacts
  import ExUnit.Assertions

  @policy_env "SUB_TEST_PLACEMENT_POLICY"
  @placement_key {__MODULE__, :placement}

  def client do
    {:ok, client} = SubIndLocal.client()
    client
  end

  def dir(a) do
    {:ok, entry} = Artifacts.binding_for(a.handle.namespace, :recover)
    entry.path
  end

  def plan(path, exe, args, opts, op, ms) do
    ns = Base.decode16!(Path.basename(path), case: :lower)
    SubInd.plan(client(), ns, exe, args, [operation_id: op, claim_ms: ms] ++ opts)
  end

  def connect(a),
    do: SubInd.connect(client(), a, attach_id: :crypto.strong_rand_bytes(16), timeout: 10_000)

  def recover(a) do
    h = a.handle

    with {:ok, %{"attachment_epoch" => epoch}} <- SubInd.inspect(client(), h.namespace, h.id) do
      if is_nil(epoch),
        do: connect(a),
        else:
          SubInd.reconnect(client(), a,
            expected_epoch: String.to_integer(epoch),
            attach_id: :crypto.strong_rand_bytes(16),
            timeout: 10_000
          )
    end
  end

  def claim(takeover),
    do: %{
      mode: if(takeover, do: "takeover", else: "connect"),
      expected_epoch: if(takeover, do: "1"),
      attach_id: Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    }

  def path do
    file = if match?({:win32, _}, :os.type()), do: "startup_fixture.exe", else: "startup_fixture"
    Path.join([to_string(:code.priv_dir(:sub_ind_local)), "test-fixtures", file])
  end

  def current_platform do
    case :os.type() do
      {:win32, _} -> :windows
      {:unix, :linux} -> :linux
      other -> raise "unsupported test platform: #{inspect(other)}"
    end
  end

  def parse_policy(nil), do: {:ok, :require_independent}
  def parse_policy("require-independent"), do: {:ok, :require_independent}
  def parse_policy("allow-restricted"), do: {:ok, :allow_restricted}
  def parse_policy(other), do: {:error, {:invalid_policy, other}}

  def policy_name(:require_independent), do: "require-independent"
  def policy_name(:allow_restricted), do: "allow-restricted"

  def decode_observation(raw, platform) when is_binary(raw) do
    with {:ok, line} <- strip_single_terminator(raw),
         false <- line == "" or String.contains?(line, ["\n", "\r"]),
         {:ok, decoded} <- JSON.decode(line) do
      validate_observation(decoded, platform)
    else
      {:error, _} = err -> err
      true -> {:error, :malformed_probe_lines}
    end
  end

  def decode_observation(_, _), do: {:error, :invalid_probe_output}

  defp strip_single_terminator(raw) do
    size = byte_size(raw)

    cond do
      size >= 2 and binary_part(raw, size - 2, 2) == "\r\n" ->
        {:ok, binary_part(raw, 0, size - 2)}

      size >= 1 and binary_part(raw, size - 1, 1) == "\n" ->
        {:ok, binary_part(raw, 0, size - 1)}

      true ->
        {:error, :missing_line_terminator}
    end
  end

  def validate_observation(
        %{"schema" => 1, "placement" => "supported", "reason" => "linux_reference"} = map,
        :linux
      )
      when map_size(map) == 3 do
    {:ok, %{platform: :linux, placement: :supported, reason: "linux_reference", os_code: nil}}
  end

  def validate_observation(
        %{"schema" => 1, "placement" => "supported", "reason" => "outside_jobs"} = map,
        :windows
      )
      when map_size(map) == 3 do
    {:ok, %{platform: :windows, placement: :supported, reason: "outside_jobs", os_code: nil}}
  end

  def validate_observation(
        %{
          "schema" => 1,
          "placement" => "restricted",
          "reason" => "breakaway_denied",
          "os_code" => 5
        } = map,
        :windows
      )
      when map_size(map) == 4 do
    {:ok, %{platform: :windows, placement: :restricted, reason: "breakaway_denied", os_code: 5}}
  end

  def validate_observation(
        %{"schema" => 1, "placement" => "restricted", "reason" => "residual_job"} = map,
        :windows
      )
      when map_size(map) == 3 do
    {:ok, %{platform: :windows, placement: :restricted, reason: "residual_job", os_code: nil}}
  end

  def validate_observation(_, _), do: {:error, :invalid_probe_observation}

  def decide_placement(policy, %{
        platform: :linux,
        placement: :supported,
        reason: "linux_reference"
      })
      when policy in [:require_independent, :allow_restricted] do
    {:ok, :linux_reference}
  end

  def decide_placement(policy, %{
        platform: :windows,
        placement: :supported,
        reason: "outside_jobs"
      })
      when policy in [:require_independent, :allow_restricted] do
    {:ok, :windows_live_eligible}
  end

  def decide_placement(:require_independent, %{platform: :windows, placement: :restricted} = obs) do
    {:error, {:restricted_under_strict_policy, obs}}
  end

  def decide_placement(:allow_restricted, %{platform: :windows, placement: :restricted}) do
    {:ok, :windows_restricted}
  end

  def decide_placement(_, _), do: {:error, :invalid_placement_decision}

  # --include slow can override an exclusion. A host prerequisite must
  # still hold when a caller selects an optional test group.
  def placement_tags(requirement) do
    %{scope: scope} = placement()
    tags = [{requirement, true}]
    if requirement == unavailable(scope), do: [{:skip, scope_label(scope)} | tags], else: tags
  end

  def unavailable(:windows_restricted), do: :requires_independent_placement

  def unavailable(scope) when scope in [:linux_reference, :windows_live_eligible],
    do: :requires_ambient_windows_restriction

  def scope_label(:linux_reference), do: "linux-reference"
  def scope_label(:windows_live_eligible), do: "windows-live-eligible"
  def scope_label(:windows_restricted), do: "windows-restricted"

  def evidence?, do: System.get_env("SUB_TEST_EVIDENCE") == "1"

  def configure_placement! do
    platform = current_platform()
    fixture = path()

    unless File.regular?(fixture) do
      raise "installed test fixture missing at #{fixture}"
    end

    policy =
      case parse_policy(System.get_env(@policy_env)) do
        {:ok, value} ->
          value

        {:error, {:invalid_policy, bad}} ->
          raise "invalid #{@policy_env}: #{inspect(bad)} (expected require-independent or allow-restricted)"
      end

    observation =
      with {:ok, raw} <-
             SubCore.Host.NativeCommand.run(
               fixture,
               ["independent-placement"],
               System.monotonic_time(:millisecond) + 20_000,
               max_bytes: 1024
             ),
           {:ok, obs} <- decode_observation(raw, platform) do
        obs
      else
        {:error, reason} ->
          raise "independent placement probe failed on #{platform}: #{inspect(reason)}"
      end

    scope =
      case decide_placement(policy, observation) do
        {:ok, value} ->
          value

        {:error, {:restricted_under_strict_policy, obs}} ->
          raise "Windows independent placement is restricted (reason=#{obs.reason} os_code=#{inspect(obs.os_code)}) under #{@policy_env}=require-independent; full Windows qualification requires an unrestricted host"

        {:error, reason} ->
          raise "independent placement decision failed: #{inspect(reason)}"
      end

    state = %{
      policy: policy,
      observation: observation,
      scope: scope
    }

    registrar!()
    configure_namespaces!()
    :persistent_term.put(@placement_key, state)
    if evidence?(), do: log_placement(state)

    ExUnit.after_suite(fn stats ->
      cleanup!(fixture, stats.failures)

      if evidence?(),
        do:
          IO.puts(
            "SUB_TEST_PLACEMENT_RESULT scope=#{scope_label(scope)} " <>
              "total=#{stats.total} failures=#{stats.failures} excluded=#{stats.excluded} skipped=#{stats.skipped}"
          )
    end)

    state
  end

  def placement do
    :persistent_term.get(@placement_key)
  end

  def require_live_placement! do
    %{observation: obs, scope: scope} = placement()

    unless obs.placement == :supported and scope in [:linux_reference, :windows_live_eligible] do
      flunk(
        "live independent placement prerequisite not satisfied " <>
          "(scope=#{scope_label(scope)} platform=#{obs.platform} observation=#{obs.placement} reason=#{obs.reason})"
      )
    end

    :ok
  end

  def require_ambient_windows_restriction! do
    %{policy: policy, observation: obs, scope: scope} = placement()

    unless policy == :allow_restricted and obs.platform == :windows and
             obs.placement == :restricted and scope == :windows_restricted do
      flunk(
        "ambient Windows placement restriction prerequisite not satisfied " <>
          "(policy=#{policy_name(policy)} scope=#{scope_label(scope)} platform=#{obs.platform} observation=#{obs.placement} reason=#{obs.reason})"
      )
    end

    :ok
  end

  def local_independent_retired?(registry_entries, namespace_state) do
    registry_entries == [] and
      map_size(namespace_state.records) == 0
  end

  defp log_placement(%{policy: policy, observation: obs, scope: scope}) do
    code_part = if obs.os_code, do: " os_code=#{obs.os_code}", else: ""

    {live, ambient} =
      case unavailable(scope) do
        :requires_independent_placement -> {:skipped, :eligible}
        :requires_ambient_windows_restriction -> {:eligible, :skipped}
      end

    IO.puts(
      "SUB_TEST_PLACEMENT policy=#{policy_name(policy)} platform=#{obs.platform}\n" <>
        "  observation=#{obs.placement} reason=#{obs.reason}#{code_part}\n" <>
        "  live_independent=#{live} ambient_refusal=#{ambient}\n" <>
        "  scope=#{scope_label(scope)}"
    )
  end

  def inspect_independent!(anchor) do
    {:ok, %{path: exe}} = Artifacts.verified()
    [ns, sid, _inc] = RecoveryAnchor.wire(anchor)["ids"]

    assert {:ok, raw} =
             SubCore.Host.NativeCommand.run(
               exe,
               ["independent-inspect", SubIndLocal.TestFixture.dir(anchor), ns, sid],
               System.monotonic_time(:millisecond) + 5_000,
               max_bytes: 8192
             )

    assert {:ok, decoded} = JSON.decode(raw)
    decoded
  end

  def admission_census!(anchor) do
    {:ok, %{path: exe}} = Artifacts.verified()
    [ns, _sid, _inc] = RecoveryAnchor.wire(anchor)["ids"]

    assert {:ok, raw} =
             SubCore.Host.NativeCommand.run(
               path(),
               ["placement-admission", exe, SubIndLocal.TestFixture.dir(anchor), ns],
               System.monotonic_time(:millisecond) + 20_000,
               max_bytes: 8192
             )

    assert {:ok, decoded} = JSON.decode(raw)
    decoded
  end

  def private_dir!(kind \\ :namespace) do
    registrar!()
    namespace? = kind == :namespace or kind == :long_namespace or match?({:namespace, _}, kind)

    group =
      case kind do
        {:namespace, nil} -> :current
        {:namespace, root} -> Path.expand(root)
        :long_namespace -> :long
        _ -> :current
      end

    selected =
      if namespace? do
        Agent.get_and_update(__MODULE__, fn
          %{available: nil} = state ->
            {nil, state}

          %{available: groups} = state ->
            case Map.get(groups, group, []) do
              [entry | remaining] ->
                {entry, %{state | available: Map.put(groups, group, remaining)}}

              [] ->
                raise "suite namespace inventory exhausted for #{inspect(group)}"
            end
        end)
      end

    directory = if selected, do: selected.path, else: fresh_path()
    fixture = path()
    parents = if kind == :long_namespace, do: [Path.dirname(directory)], else: []
    audit = if selected, do: [selected.audit_dir], else: []

    for path <- parents ++ [directory] ++ audit do
      case System.cmd(fixture, ["private-dir", path], stderr_to_stdout: true) do
        {_, 0} ->
          purpose = if namespace? and path == directory, do: :namespace, else: :installation
          Agent.update(__MODULE__, &%{&1 | dirs: [{purpose, path} | &1.dirs]})

        {message, code} ->
          raise "private directory creation failed (#{code}): #{message}"
      end
    end

    if namespace? and is_nil(selected), do: bind!(directory)
    directory
  end

  defp fresh_path do
    base = if match?({:win32, _}, :os.type()), do: Path.expand(System.tmp_dir!()), else: "/tmp"
    Path.join(base, Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
  end

  # Install one immutable configuration before ExUnit starts. Per-case allocation
  # leases independent directories; no test history or application-config write
  # is serialized behind the allocator. Directories are created only on demand.
  defp configure_namespaces! do
    root = Path.expand(to_string(:code.priv_dir(:sub_ind_local)))
    current = {root, JSON.decode!(File.read!(Path.join(root, "installed-native.json")))}

    peers =
      if System.get_env("SUB_TEST_PEER_BUILD") == "1" do
        for name <- ["sub-peer", "sub-peer-alt"] do
          root = Path.expand(Path.join(Mix.Project.build_path(), name))
          {root, JSON.decode!(File.read!(Path.join(root, "installed-native.json")))}
        end
      else
        []
      end

    groups =
      [{:current, 240, current, :current}, {:long, 4, current, :current}] ++
        Enum.map(peers, fn {root, _} = installation -> {root, 6, installation, :retained} end)

    available =
      Map.new(groups, fn {group, count, {root, manifest}, mode} ->
        entries =
          for _ <- 1..count do
            path =
              if group == :long,
                do: Path.join(fresh_path(), Path.basename(fresh_path())),
                else: fresh_path()

            entry(path, root, manifest, mode: mode, audit_dir: fresh_path())
          end

        {group, entries}
      end)

    Application.put_env(
      :sub_ind_local,
      :independent_namespaces,
      Enum.flat_map(available, &elem(&1, 1))
    )

    Agent.update(__MODULE__, &%{&1 | available: available})
  end

  # Private installations can still be in use by a namespace created
  # earlier in a test. Wait for all owners before deleting any files.
  defp cleanup!(fixture, failures) do
    dirs = Agent.get_and_update(__MODULE__, &{&1.dirs, %{&1 | dirs: []}})

    if failures == 0 do
      namespaces = for {:namespace, path} <- dirs, do: path

      if namespaces != [] do
        {_, 0} = System.cmd(fixture, ["wait-retired" | namespaces])
      end

      for {_, path} <- dirs, do: File.rm_rf!(path)
    else
      for {_, path} <- dirs, do: IO.warn("Preserved private test directory #{path}")
    end
  end

  defp registrar! do
    case Agent.start(fn -> %{dirs: [], available: nil} end, name: __MODULE__) do
      {:ok, _} -> :ok
      {:error, {:already_started, _}} -> :ok
    end
  end

  def bind!(path, opts \\ []) do
    registrar!()
    entries = Application.get_env(:sub_ind_local, :independent_namespaces, [])

    case Agent.get(__MODULE__, & &1.available) do
      nil ->
        # Isolated peers and standalone recovery witnesses own their environment.
        root = Keyword.get(opts, :priv, Path.expand(to_string(:code.priv_dir(:sub_ind_local))))
        manifest = JSON.decode!(File.read!(Path.join(root, "installed-native.json")))
        selected = entry(path, root, manifest, opts)

        Application.put_env(:sub_ind_local, :independent_namespaces, [
          selected | Enum.reject(entries, &(&1.id == selected.id))
        ])

        selected

      _ ->
        selected = Enum.find(entries, &(&1.path == path))

        unless selected && Enum.all?(opts, fn {key, value} -> selected[key] == value end) do
          raise "changing a suite namespace binding requires an isolated peer"
        end

        selected
    end
  end

  defp entry(path, root, manifest, opts) do
    selected = %{
      id: Base.decode16!(Path.basename(path), case: :lower),
      path: path,
      priv: root,
      package_version: manifest["package_version"],
      sha256: manifest["sha256"],
      mode: Keyword.get(opts, :mode, :current)
    }

    if opts[:audit_dir], do: Map.put(selected, :audit_dir, opts[:audit_dir]), else: selected
  end

  def witness(path, pid, id, fixture \\ path()) do
    SubTest.Marker.expect!(fixture, path, "#{pid} #{Base.encode16(id, case: :lower)}\n")
  end
end
