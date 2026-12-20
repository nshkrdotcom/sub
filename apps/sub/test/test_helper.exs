ExUnit.start()

defmodule Sub.TestFixture do
  @moduledoc false
  import ExUnit.Assertions

  @policy_env "SUB_TEST_PLACEMENT_POLICY"
  @placement_key {__MODULE__, :placement}

  def path do
    file = if match?({:win32, _}, :os.type()), do: "startup_fixture.exe", else: "startup_fixture"
    Path.join([to_string(:code.priv_dir(:sub)), "test-fixtures", file])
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
    if String.ends_with?(raw, "\n") do
      trimmed = raw |> String.trim_trailing("\n") |> String.trim_trailing("\r")

      if trimmed == "" or String.contains?(trimmed, ["\n", "\r"]) do
        {:error, :malformed_probe_lines}
      else
        case JSON.decode(trimmed) do
          {:ok, decoded} -> validate_observation(decoded, platform)
          {:error, _} -> {:error, :invalid_probe_json}
        end
      end
    else
      {:error, :malformed_probe_lines}
    end
  end

  def decode_observation(_, _), do: {:error, :invalid_probe_output}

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
    {:ok,
     %{
       exclude: [:requires_ambient_windows_restriction],
       live_independent: :enabled,
       ambient_refusal: :excluded,
       qualification: :full_linux
     }}
  end

  def decide_placement(policy, %{
        platform: :windows,
        placement: :supported,
        reason: "outside_jobs"
      })
      when policy in [:require_independent, :allow_restricted] do
    {:ok,
     %{
       exclude: [:requires_ambient_windows_restriction],
       live_independent: :enabled,
       ambient_refusal: :excluded,
       qualification: :full_windows
     }}
  end

  def decide_placement(:require_independent, %{platform: :windows, placement: :restricted} = obs) do
    {:error, {:restricted_under_strict_policy, obs}}
  end

  def decide_placement(:allow_restricted, %{platform: :windows, placement: :restricted}) do
    {:ok,
     %{
       exclude: [:requires_independent_placement],
       live_independent: :excluded,
       ambient_refusal: :required,
       qualification: :restricted_windows
     }}
  end

  def decide_placement(_, _), do: {:error, :invalid_placement_decision}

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
             Sub.NativeCommand.run(fixture, ["independent-placement"], 20_000, max_bytes: 1024),
           {:ok, obs} <- decode_observation(raw, platform) do
        obs
      else
        {:error, reason} ->
          raise "independent placement probe failed on #{platform}: #{inspect(reason)}"
      end

    decision =
      case decide_placement(policy, observation) do
        {:ok, value} ->
          value

        {:error, {:restricted_under_strict_policy, obs}} ->
          raise "Windows independent placement is restricted (reason=#{obs.reason} os_code=#{inspect(obs.os_code)}) under #{@policy_env}=require-independent; full Windows qualification requires an unrestricted host"

        {:error, reason} ->
          raise "independent placement decision failed: #{inspect(reason)}"
      end

    config = ExUnit.configuration()
    existing_exclude = List.wrap(Keyword.get(config, :exclude, []))
    existing_include = List.wrap(Keyword.get(config, :include, []))
    validate_filters!(decision, existing_exclude, existing_include)

    ExUnit.configure(exclude: Enum.uniq(existing_exclude ++ decision.exclude))

    state = %{
      policy: policy,
      observation: observation,
      decision: decision,
      fixture: fixture
    }

    :persistent_term.put(@placement_key, state)
    log_placement(state)

    ExUnit.after_suite(fn stats ->
      IO.puts(
        "SUB_TEST_PLACEMENT_RESULT qualification=#{qualification_label(decision.qualification)} " <>
          "total=#{stats.total} failures=#{stats.failures} excluded=#{stats.excluded} skipped=#{stats.skipped}"
      )
    end)

    state
  end

  def placement do
    :persistent_term.get(@placement_key)
  end

  defp validate_filters!(decision, exclude, include) do
    if :requires_independent_placement in exclude do
      raise "external --exclude requires_independent_placement is not permitted; use #{@policy_env}=allow-restricted on restricted hosts"
    end

    case decision.qualification do
      :restricted_windows ->
        if :requires_ambient_windows_restriction in exclude do
          raise "cannot exclude :requires_ambient_windows_restriction during restricted Windows conformance"
        end

        if :requires_independent_placement in include do
          raise "cannot force :requires_independent_placement on a restricted Windows host"
        end

      full when full in [:full_linux, :full_windows] ->
        if :requires_ambient_windows_restriction in include do
          raise "cannot force :requires_ambient_windows_restriction on an unrestricted host"
        end
    end
  end

  defp qualification_label(:full_linux), do: "full-linux"
  defp qualification_label(:full_windows), do: "full-windows"

  defp qualification_label(:restricted_windows),
    do: "restricted (full Windows placement not exercised)"

  defp log_placement(%{policy: policy, observation: obs, decision: decision}) do
    code_part = if obs.os_code, do: " os_code=#{obs.os_code}", else: ""

    IO.puts(
      "SUB_TEST_PLACEMENT policy=#{policy_name(policy)} platform=#{obs.platform}\n" <>
        "  observation=#{obs.placement} reason=#{obs.reason}#{code_part}\n" <>
        "  live_independent=#{decision.live_independent} ambient_refusal=#{decision.ambient_refusal}\n" <>
        "  qualification=#{qualification_label(decision.qualification)}"
    )
  end

  def inspect_independent!(anchor) do
    {:ok, %{path: exe}} = Sub.Transport.Artifacts.verified()
    [ns, sid, _inc] = Sub.Contract.RecoveryAnchor.wire(anchor)["ids"]

    assert {:ok, raw} =
             Sub.NativeCommand.run(
               exe,
               ["independent-inspect", anchor.path, ns, sid],
               5_000,
               max_bytes: 8192
             )

    assert {:ok, decoded} = JSON.decode(raw)
    decoded
  end

  def admission_census!(anchor) do
    {:ok, %{path: exe}} = Sub.Transport.Artifacts.verified()
    [ns, _sid, _inc] = Sub.Contract.RecoveryAnchor.wire(anchor)["ids"]

    assert {:ok, raw} =
             Sub.NativeCommand.run(
               path(),
               ["placement-admission", exe, anchor.path, ns],
               10_000,
               max_bytes: 8192
             )

    assert {:ok, decoded} = JSON.decode(raw)
    decoded
  end

  def private_dir! do
    windows = match?({:win32, _}, :os.type())
    base = if windows, do: Path.expand(System.tmp_dir!()), else: "/tmp"
    path = Path.join(base, Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
    fixture = path()

    case System.cmd(fixture, ["private-dir", path], stderr_to_stdout: true) do
      {_, 0} ->
        ExUnit.after_suite(fn
          %{failures: 0} ->
            {_, 0} = System.cmd(fixture, ["wait-retired", path])
            File.rm_rf!(path)

          _ ->
            IO.warn("Preserved private test directory #{path}")
        end)

        path

      {message, code} ->
        raise "private directory creation failed (#{code}): #{message}"
    end
  end

  def witness(path, pid, id) do
    expected = "#{pid} #{Base.encode16(id, case: :lower)}"
    check_marker(path, expected, System.monotonic_time(:millisecond) + 5000)
  end

  defp check_marker(path, expected, deadline) do
    case File.read(path) do
      {:ok, raw} ->
        if String.ends_with?(raw, "\n") do
          assert String.trim(raw) == expected
        else
          retry_witness(path, expected, deadline)
        end

      {:error, reason} when reason in [:enoent, :eacces, :eperm] ->
        retry_witness(path, expected, deadline)

      {:error, reason} ->
        flunk("root witness unavailable: #{inspect(reason)}")
    end
  end

  defp retry_witness(path, expected, deadline) do
    assert System.monotonic_time(:millisecond) < deadline
    Process.sleep(10)
    check_marker(path, expected, deadline)
  end
end

Sub.TestFixture.configure_placement!()
