defmodule SubInd.ResidentTest do
  use ExUnit.Case, async: true
  @moduletag :slow
  alias SubInd, as: Independent
  alias SubInd.Local.TestFixture
  alias SubInd.Local.Artifacts
  @moduletag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)

  test "the guardian expires a disconnected lease and never renews a recovered final" do
    TestFixture.require_live_placement!()
    %{id: ns} = TestFixture.bind!(TestFixture.private_dir!())
    c = TestFixture.client()
    id = :crypto.strong_rand_bytes(16)

    opts = [
      session_id: id,
      operation_id: :crypto.strong_rand_bytes(16),
      deadline_ms: 30_000,
      stdout: :discard,
      stderr: :discard,
      drain_timeout_ms: 2000,
      cancel_plan: [kill: 0],
      detach_policy: :terminate_on_lease_expiry,
      lease_ms: 2000,
      output: %{bytes: 0, overflow: :block, retention_ms: 5000}
    ]

    assert {:ok, a, raw} = Independent.plan(c, ns, TestFixture.path(), ["run-wait"], opts)
    assert {:ok, ^a} = Independent.prepare(c, a, raw)
    assert {:ok, h} = TestFixture.connect(a)
    assert {:ok, %{lease: :active}} = Independent.start(h, raw)
    assert {:ok, receipt} = Independent.renew(h, 1)
    assert {:ok, ^receipt} = Independent.renew(h, 1)
    assert :ok = Independent.disconnect(h)
    assert {:ok, %{"attachment_epoch" => "1"}} = Independent.inspect(c, ns, id)
    assert {:ok, ^h} = TestFixture.recover(a)

    assert {:ok, %{cleanup: {:confirmed, _}, termination_reason: :owner_down}} =
             Independent.wait(h, timeout: 10_000)

    assert {:ok, %{lease: :expired, cleanup: :confirmed}} = Independent.observation(h)
    assert {:error, %{code: :stale_attachment}} = Independent.renew(h, 1)
  end

  test "a negative preserves original identity and cannot be prepared again" do
    TestFixture.require_live_placement!()
    dir = TestFixture.private_dir!()
    %{id: ns} = TestFixture.bind!(dir)
    sid = :crypto.strong_rand_bytes(16)
    c = TestFixture.client()

    opts = [
      session_id: sid,
      operation_id: :crypto.strong_rand_bytes(16),
      deadline_ms: 30_000,
      drain_timeout_ms: 2000,
      detach_policy: :terminate_on_lease_expiry,
      lease_ms: 5000,
      output: %{bytes: 65_536, overflow: :block, retention_ms: 1000}
    ]

    assert {:ok, a, raw} = Independent.plan(c, ns, TestFixture.path(), ["run-wait"], opts)
    original = SubInd.Contract.RecoveryAnchor.portable(a)
    changed = %{a | lease_ms: 4000}
    assert SubInd.Contract.RecoveryAnchor.portable(changed) == original
    assert {:error, _} = Independent.prepare(c, changed, raw)
    assert {:ok, %{"record" => nil, "anchor" => nil}} = Independent.inspect(c, ns, sid)
    assert {:ok, ^a} = Independent.prepare(c, a, raw)
    assert {:error, _} = TestFixture.connect(changed)
    assert {:ok, %{"attachment_epoch" => nil}} = Independent.inspect(c, ns, sid)
    assert {:ok, h} = TestFixture.connect(a)
    assert {:ok, _} = Independent.cancel(h)
    assert {_, 0} = System.cmd(TestFixture.path(), ["wait-retired", dir])

    assert {:ok,
            %{
              "record" => %{"locked" => false, "phase" => "never_started", "bytes" => 65_536},
              "anchor" => ^original,
              "lease_ms" => 5000,
              "attachment_epoch" => nil,
              "attach_id" => nil
            }} =
             Independent.inspect(c, ns, sid)

    assert {:error, _} = Independent.prepare(c, a, raw)

    assert {:ok, %{"capacity" => %{"resident" => 0, "bytes" => 0, "records" => 1}}} =
             Independent.admission(c, ns)
  end

  test "full discard retains custody but reserves no output bytes" do
    TestFixture.require_live_placement!()
    ns = TestFixture.private_dir!()
    %{id: id} = TestFixture.bind!(ns)
    sid = :crypto.strong_rand_bytes(16)

    opts = [
      session_id: sid,
      operation_id: :crypto.strong_rand_bytes(16),
      deadline_ms: 30_000,
      stdin: :closed,
      stdout: :discard,
      stderr: :discard,
      drain_timeout_ms: 2000,
      cancel_plan: [kill: 0],
      output: %{bytes: 0, overflow: :block, retention_ms: 1000}
    ]

    assert {:ok, anchor, raw} =
             Independent.plan(
               SubInd.Local.TestFixture.client(),
               id,
               TestFixture.path(),
               ["run-wait"],
               opts
             )

    File.write!(
      Path.join(TestFixture.private_dir!(:installation), "anchor"),
      :erlang.term_to_binary(anchor),
      [:sync]
    )

    if TestFixture.evidence?(),
      do:
        IO.puts(
          "SUB_CURRENT namespace=#{Base.encode16(id, case: :lower)} artifact=#{anchor.artifact} version=#{Application.spec(:sub_ind, :vsn)}"
        )

    client = SubInd.Local.TestFixture.client()

    assert {:ok, %{"generation" => generation, "max_frame_bytes" => 262_144}} =
             Independent.capabilities(client, id)

    assert byte_size(generation) == 32
    assert generation == Base.encode16(anchor.handle.incarnation, case: :lower)
    assert {:ok, %{"generation" => ^generation}} = Independent.admission(client, id)

    assert {:ok, ^anchor} = Independent.prepare(SubInd.Local.TestFixture.client(), anchor, raw)
    assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)
    assert {:ok, _} = Independent.start(h, raw)

    assert {:ok, %{"capacity" => %{"resident" => 1, "bytes" => 0}}} =
             Independent.admission(SubInd.Local.TestFixture.client(), id)

    assert {:ok, %{"record" => %{"locked" => true, "bytes" => 0}}} =
             Independent.inspect(SubInd.Local.TestFixture.client(), id, sid)

    assert :ok = Independent.disconnect(h)
    operation = [operation_id: :crypto.strong_rand_bytes(16), reason: "lost application store"]

    assert {:ok, %{"disposition" => "settled", "record_held" => true} = receipt} =
             Independent.reclaim(
               SubInd.Local.TestFixture.client(),
               id,
               sid,
               h.incarnation,
               operation
             )

    assert {:ok, ^receipt} =
             Independent.reclaim(
               SubInd.Local.TestFixture.client(),
               id,
               sid,
               h.incarnation,
               operation
             )

    assert {_, 0} = System.cmd(TestFixture.path(), ["wait-retired", ns])

    original = SubInd.Contract.RecoveryAnchor.portable(anchor)

    assert {:ok,
            %{
              "record" => %{"phase" => "settled", "locked" => false},
              "anchor" => ^original,
              "lease_ms" => nil,
              "attachment_epoch" => nil,
              "attach_id" => nil,
              "generation" => ^generation
            }} = Independent.inspect(client, id, sid)

    assert {:error, %{code: :capacity_conflict}} =
             Independent.reclaim(
               SubInd.Local.TestFixture.client(),
               id,
               sid,
               h.incarnation,
               Keyword.put(operation, :reason, "changed")
             )
  end

  @tag timeout: 90_000
  test "disconnected finite and indefinite residents preserve a bounded diagnostic tail" do
    TestFixture.require_live_placement!()
    {:ok, %{sha256: current}} = Artifacts.verified()

    peers =
      if System.get_env("SUB_TEST_PEER_BUILD") == "1",
        do: Enum.map(["sub-peer", "sub-peer-alt"], &Path.join(Mix.Project.build_path(), &1)),
        else: [nil]

    runs =
      for {root, index} <- Enum.with_index(peers) do
        ns = TestFixture.private_dir!({:namespace, root})
        dir = TestFixture.private_dir!(:installation)
        gate = Path.join(dir, "go")
        ready = Path.join(dir, "ready")
        deadline = if index == 0, do: :infinity, else: 60_000

        {a, pid} =
          SubTest.Peer.run(
            SubInd.Local.IsolatedArtifacts,
            :start_resident,
            [ns, TestFixture.path(), gate, ready, deadline],
            root || :checkout
          )

        if root do
          binding = TestFixture.bind!(ns, priv: root, mode: :retained)

          if TestFixture.evidence?(),
            do:
              IO.puts(
                "SUB_RETAINED namespace=#{Base.encode16(binding.id, case: :lower)} artifact=#{binding.sha256} version=#{binding.package_version}"
              )

          assert binding.sha256 == a.artifact

          assert {:error, _} =
                   Independent.prepare(SubInd.Local.TestFixture.client(), a, "corrupt")

          assert {:error, _} = SubInd.Local.TestFixture.connect(a)
        end

        File.write!(gate, "1")
        {a, pid, ready}
      end

    if length(peers) == 2,
      do:
        assert(
          MapSet.size(MapSet.new([current | Enum.map(runs, fn {a, _, _} -> a.artifact end)])) == 3
        )

    for {a, pid, ready} <- runs do
      SubTest.Marker.expect!(TestFixture.path(), ready, "ready", 10_000)

      assert {:ok, %{"rows" => [%{"phase" => "sealed"}]}} =
               Independent.list(SubInd.Local.TestFixture.client(), a.handle.namespace)

      assert {:ok, h} = SubInd.Local.TestFixture.recover(a)
      assert {:ok, %{pid: ^pid, attachment_epoch: epoch}} = Independent.reconcile_start(h)
      assert epoch > 1
      assert {:ok, ref} = SubInd.monitor(h)

      SubTest.Signals.await_snapshot!(&SubInd.ack_monitor/2, ref, h.id, fn s ->
        s.retained_bytes == 4096 and s.streams["stderr"]["next"] == "1048576"
      end)

      assert :ok = SubInd.demonitor(ref)
      assert {:error, _} = SubInd.ack(h, :stderr, 1_048_576)
      assert {:ok, %{gap: {0, 1_044_480, "drop_oldest"}}} = SubInd.read(h, :stderr, 0)
      assert {:ok, %{data: tail, next_cursor: cursor}} = SubInd.read(h, :stderr, 1_044_480)
      assert tail == :binary.copy(<<15>>, 4096)
      assert :ok = SubInd.ack(h, :stderr, cursor)
      assert {:ok, _} = SubInd.cancel(h)
      assert {:ok, %{cleanup: {:confirmed, _}, output_complete?: false}} = SubInd.wait(h)
      assert :ok = SubInd.forget(h)
    end
  end
end
