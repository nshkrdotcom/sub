defmodule SubInd.PlacementPolicyTest do
  use ExUnit.Case, async: true

  test "policy parser accepts only unset, require-independent and allow-restricted" do
    assert {:ok, :require_independent} = SubInd.TestFixture.parse_policy(nil)
    assert {:ok, :require_independent} = SubInd.TestFixture.parse_policy("require-independent")
    assert {:ok, :allow_restricted} = SubInd.TestFixture.parse_policy("allow-restricted")

    for bad <- ["", "true", "false", "1", "0", "skip", "restricted", "ALLOW-RESTRICTED"] do
      assert {:error, {:invalid_policy, ^bad}} = SubInd.TestFixture.parse_policy(bad)
    end
  end

  test "observation parser enforces exact single-line LF/CRLF framing, platform consistency and schema" do
    assert {:ok, %{platform: :linux, placement: :supported, reason: "linux_reference"}} =
             SubInd.TestFixture.decode_observation(
               ~s({"schema":1,"placement":"supported","reason":"linux_reference"}\n),
               :linux
             )

    assert {:ok, %{platform: :windows, placement: :supported, reason: "outside_jobs"}} =
             SubInd.TestFixture.decode_observation(
               ~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\n),
               :windows
             )

    assert {:ok, %{platform: :windows, placement: :supported, reason: "outside_jobs"}} =
             SubInd.TestFixture.decode_observation(
               ~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\r\n),
               :windows
             )

    assert {:ok,
            %{
              platform: :windows,
              placement: :restricted,
              reason: "breakaway_denied",
              os_code: 5
            }} =
             SubInd.TestFixture.decode_observation(
               ~s({"schema":1,"placement":"restricted","reason":"breakaway_denied","os_code":5}\n),
               :windows
             )

    assert {:ok, %{platform: :windows, placement: :restricted, reason: "residual_job"}} =
             SubInd.TestFixture.decode_observation(
               ~s({"schema":1,"placement":"restricted","reason":"residual_job"}\n),
               :windows
             )

    for {raw, platform} <- [
          {"", :windows},
          {"\n", :windows},
          {"\r\n", :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs"}), :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\r), :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\n\n), :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\r\n\r\n), :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\r\r\n), :windows},
          {"not-json\n", :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\nextra\n), :windows},
          {~s({"schema":0,"placement":"supported","reason":"outside_jobs"}\n), :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs","extra":1}\n),
           :windows},
          {~s({"schema":1,"placement":"supported","reason":"linux_reference"}\n), :windows},
          {~s({"schema":1,"placement":"supported","reason":"outside_jobs"}\n), :linux},
          {~s({"schema":1,"placement":"restricted","reason":"residual_job"}\n), :linux},
          {~s({"schema":1,"placement":"restricted","reason":"breakaway_denied"}\n), :windows},
          {~s({"schema":1,"placement":"restricted","reason":"breakaway_denied","os_code":2}\n),
           :windows},
          {~s({"schema":1,"placement":"restricted","reason":"unknown"}\n), :windows}
        ] do
      assert {:error, _} = SubInd.TestFixture.decode_observation(raw, platform)
    end
  end

  test "decision table derives placement eligibility scope without claiming qualification" do
    linux = %{platform: :linux, placement: :supported, reason: "linux_reference", os_code: nil}
    win_ok = %{platform: :windows, placement: :supported, reason: "outside_jobs", os_code: nil}

    win_denied = %{
      platform: :windows,
      placement: :restricted,
      reason: "breakaway_denied",
      os_code: 5
    }

    win_residual = %{
      platform: :windows,
      placement: :restricted,
      reason: "residual_job",
      os_code: nil
    }

    for policy <- [:require_independent, :allow_restricted] do
      assert {:ok, :linux_reference} = SubInd.TestFixture.decide_placement(policy, linux)
      assert {:ok, :windows_live_eligible} = SubInd.TestFixture.decide_placement(policy, win_ok)
    end

    assert SubInd.TestFixture.scope_exclusions(:linux_reference) == [
             :requires_ambient_windows_restriction
           ]

    assert SubInd.TestFixture.scope_exclusions(:windows_live_eligible) == [
             :requires_ambient_windows_restriction
           ]

    assert SubInd.TestFixture.scope_exclusions(:windows_restricted) == [
             :requires_independent_placement
           ]

    assert SubInd.TestFixture.scope_label(:linux_reference) == "linux-reference"
    assert SubInd.TestFixture.scope_label(:windows_live_eligible) == "windows-live-eligible"
    assert SubInd.TestFixture.scope_label(:windows_restricted) == "windows-restricted"

    for restricted <- [win_denied, win_residual] do
      assert {:error, {:restricted_under_strict_policy, ^restricted}} =
               SubInd.TestFixture.decide_placement(:require_independent, restricted)

      assert {:ok, :windows_restricted} =
               SubInd.TestFixture.decide_placement(:allow_restricted, restricted)
    end
  end

  test "local independent retirement predicate inspects PID-keyed map, count, poison flag and registry" do
    zero = :atomics.new(1, signed: false)
    nonzero = :atomics.new(1, signed: false)
    :atomics.put(nonzero, 1, 1)

    clean = %{independent: %{}, independent_count: zero, independent_poisoned?: false}
    assert SubInd.TestFixture.local_independent_retired?([], clean)
    refute SubInd.TestFixture.local_independent_retired?([{self(), :entry}], clean)

    leaked_pid = %{
      clean
      | independent: %{self() => %{actor: make_ref(), worker: make_ref()}}
    }

    refute SubInd.TestFixture.local_independent_retired?([], leaked_pid)

    refute SubInd.TestFixture.local_independent_retired?([], %{clean | independent_count: nonzero})

    refute SubInd.TestFixture.local_independent_retired?([], %{
             clean
             | independent_poisoned?: true
           })
  end

  test "bounded admission relay observes the expected faults and a successful control" do
    assert {:ok, raw} =
             SubCore.NativeCommand.run(
               SubInd.TestFixture.path(),
               ["placement-relay-regression"],
               30_000,
               max_bytes: 1024
             )

    assert {:ok, %{"schema" => 1, "relay_regression" => "passed"}} = JSON.decode(raw)
  end
end

defmodule SubInd.PlacementRefusalTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.{Error}
  alias SubInd.Contract.{RecoveryAnchor}
  alias SubInd.Runtime.Ledger, as: Namespace
  alias SubInd.Transport.{Artifacts, Independent}

  @registry SubInd.Runtime.Registry
  @moduletag timeout: 60_000
  @moduletag :requires_ambient_windows_restriction

  setup do
    SubInd.TestFixture.require_ambient_windows_restriction!()
  end

  test "restricted ambient Windows placement refuses admission and retains original reserved debt" do
    state = SubInd.TestFixture.placement()
    assert state.policy == :allow_restricted
    assert state.scope == :windows_restricted
    assert state.observation.platform == :windows
    assert state.observation.placement == :restricted

    await_healthy_empty_ledger!()

    ns = SubInd.TestFixture.private_dir!()
    dir = SubInd.TestFixture.private_dir!()
    id = fresh()
    op = fresh()
    marker = Path.join(dir, "root")
    fixture = SubInd.TestFixture.path()
    assert {:ok, %{sha256: artifact_digest}} = Artifacts.verified()
    assert {:ok, ns_id} = Base.decode16(Path.basename(ns), case: :lower)
    reservation_dir = Path.join(ns, hex(id))

    opts = [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => hex(id)},
      deadline_ms: 60_000,
      drain_timeout_ms: 1000,
      cancel_plan: [kill: 0],
      output: %{bytes: 65_536, overflow: :block, retention_ms: 5000}
    ]

    assert {:ok, anchor, raw} =
             SubInd.TestFixture.plan(ns, fixture, ["dialogue", marker], opts, op, 15_000)

    assert anchor.artifact == artifact_digest
    assert anchor.handle.namespace == ns_id
    assert anchor.handle.id == id
    assert anchor.operation_id == op
    refute File.exists?(reservation_dir)

    assert {:error, %Error{code: :outcome_unknown, stage: :bootstrap, retry: :reconcile} = error} =
             SubInd.prepare(SubInd.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert error.session_id == id
    assert error.operation_id == op
    assert error.detail == %{}

    observation = SubInd.TestFixture.inspect_independent!(anchor)
    assert %{"record" => record, "lifetime_locked" => false} = observation
    assert record["schema"] == 1
    assert record["profile"] == "local_vm_independent"
    assert record["containment"] == "strong"
    assert record["anchor"] == RecoveryAnchor.wire(anchor)
    assert record["phase"] == "reserved"
    assert %{"owner" => nil, "endpoint" => nil} = record

    census = SubInd.TestFixture.admission_census!(anchor)
    assert census["schema"] == 1
    cap = census["capacity"]
    assert cap["records"] == 1
    assert cap["reserved"] == 1
    assert cap["resident"] == 1
    assert cap["unlocked_debt"] == 1
    assert cap["locked"] == 0
    assert cap["bytes"] == anchor.bytes
    assert cap["prepared"] == 0
    assert cap["sealed"] == 0
    assert cap["never_started"] == 0
    assert cap["settled"] == 0
    assert cap["tombstones"] == 0
    assert cap["reclaimable_prepared"] == 0

    assert {:error, %Error{code: :unreachable, stage: :attach, retry: :reconcile} = connect_error} =
             SubInd.TestFixture.connect(anchor)

    assert connect_error.session_id == id
    await_local_retired!(anchor.handle)

    assert {:error,
            %Error{code: :unreachable, stage: :attach, retry: :reconcile} = reconnect_error} =
             SubInd.reconnect(SubInd.TestFixture.client(), anchor,
               attach_id: fresh(),
               expected_epoch: 1
             )

    assert reconnect_error.session_id == id
    await_local_retired!(anchor.handle)

    refute File.exists?(marker)

    assert {:error,
            %Error{code: :session_exists, stage: :bootstrap, retry: :reconcile} = duplicate} =
             SubInd.prepare(SubInd.TestFixture.client(), anchor, raw, timeout: 10_000)

    assert duplicate.session_id == id
    assert duplicate.operation_id == op

    assert duplicate.detail == %{
             effect: :not_reserved_by_attempt,
             reason: "identity_exists",
             namespace: anchor.handle.namespace,
             incarnation: anchor.handle.incarnation
           }

    assert {:error,
            %Error{code: :namespace_not_quiescent, stage: :bootstrap, retry: :safe} =
              retire_error} =
             SubInd.Transport.Independent.retire(
               SubInd.TestFixture.dir(anchor),
               anchor.handle.incarnation,
               SubInd.TestFixture.private_dir!(:installation),
               :crypto.strong_rand_bytes(16),
               System.monotonic_time(:millisecond) + 30_000
             )

    assert retire_error.detail == %{
             reason: "not_quiescent",
             incarnation: anchor.handle.incarnation
           }

    assert {:ok, ^artifact_digest, current_incarnation} =
             Independent.generation(SubInd.TestFixture.dir(anchor), anchor.handle.namespace)

    assert current_incarnation == anchor.handle.incarnation

    assert SubInd.TestFixture.inspect_independent!(anchor) == observation
    assert SubInd.TestFixture.admission_census!(anchor) == census
    refute File.exists?(marker)
    await_local_retired!(anchor.handle)
  end

  defp await_healthy_empty_ledger!, do: await_retired!(nil)

  defp await_local_retired!(handle), do: await_retired!(SubInd.Contract.Handle.key(handle))

  defp await_retired!(key) do
    SubInd.TestSignals.await(
      Process.whereis(Namespace),
      fn ->
        entries = if is_nil(key), do: [], else: Registry.lookup(@registry, key)
        state = :sys.get_state(Namespace)

        if SubInd.TestFixture.local_independent_retired?(entries, state),
          do: {:ok, :retired},
          else: false
      end,
      System.monotonic_time(:millisecond) + 10_000
    )
  end

  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
end
