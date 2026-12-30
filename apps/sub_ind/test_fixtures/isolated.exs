defmodule SubInd.Local.IsolatedArtifacts do
  import ExUnit.Assertions
  alias SubCore.Contract.{Error, Result, Status}
  alias SubInd.Runtime
  alias SubInd.Local.{Artifacts, Independent}

  @windows match?({:win32, _}, :os.type())
  @suffix if(@windows, do: ".exe", else: "")

  def start_resident(ns, fixture, gate, ready, deadline) do
    entry = SubInd.Local.TestFixture.bind!(ns)

    opts = [
      session_id: fresh(),
      operation_id: fresh(),
      deadline_ms: deadline,
      drain_timeout_ms: 2000,
      stdout: :discard,
      stderr: :capture,
      cancel_plan: [kill: 0],
      output: %{bytes: 4096, overflow: :drop_oldest, retention_ms: 1200}
    ]

    {:ok, a, raw} =
      SubInd.plan(
        SubInd.Local.TestFixture.client(),
        entry.id,
        fixture,
        ["detached-diagnostics", gate, ready],
        opts
      )

    File.write!(gate <> ".anchor", :erlang.term_to_binary(a), [:exclusive, :sync])
    {:ok, ^a} = SubInd.prepare(SubInd.Local.TestFixture.client(), a, raw)
    {:ok, h} = SubInd.Local.TestFixture.connect(a)
    {:ok, %{pid: pid}} = SubInd.start(h, raw)
    {a, pid}
  end

  def obsolete do
    {manifest, original, current} = installed()
    {obsolete, receipt, fake} = inert_artifact(current)
    anchor = synthetic_anchor(fake["sha256"])
    missing = Path.join(System.tmp_dir!(), hex(anchor.handle.namespace))
    SubInd.Local.TestFixture.bind!(missing)

    try do
      for raw <- [nil, JSON.encode!(fake), "{", JSON.encode!(Map.put(fake, "size", 1))] do
        if raw, do: File.write!(receipt, raw), else: File.rm(receipt)
        mismatch!(Independent.prepare(anchor, System.monotonic_time(:millisecond) + 5000), anchor)

        mismatch!(
          Independent.connect(
            anchor,
            SubInd.Local.TestFixture.claim(false),
            System.monotonic_time(:millisecond) + 5000,
            System.monotonic_time(:millisecond) + 5000,
            self()
          ),
          anchor
        )

        mismatch!(
          Independent.connect(
            anchor,
            SubInd.Local.TestFixture.claim(true),
            System.monotonic_time(:millisecond) + 5000,
            System.monotonic_time(:millisecond) + 5000,
            self()
          ),
          anchor
        )

        refute File.exists?(missing)
        assert {:ok, %{sha256: digest}} = Artifacts.verified()
        assert digest == current["sha256"]
      end

      File.rm!(obsolete)

      mismatch!(
        Independent.connect(
          anchor,
          SubInd.Local.TestFixture.claim(true),
          System.monotonic_time(:millisecond) + 5000,
          System.monotonic_time(:millisecond) + 5000,
          self()
        ),
        anchor
      )

      assert File.read!(manifest) == original
    after
      File.rm(receipt)
      File.rm(obsolete)
    end
  end

  def live(fixture, ns, dir) do
    SubInd.Local.TestFixture.bind!(ns)
    {manifest, original, current} = installed()
    {alternate, receipt, fake} = inert_artifact(current)
    id = fresh()
    root = Path.join(dir, "root")

    try do
      assert {:ok, anchor, raw} =
               SubInd.Local.TestFixture.plan(
                 ns,
                 fixture,
                 ["dialogue", root],
                 [
                   session_id: id,
                   cwd: dir,
                   env: %{"SUB_STARTUP_TOKEN" => hex(id)},
                   deadline_ms: 60_000,
                   drain_timeout_ms: 1000,
                   cancel_plan: [kill: 0],
                   output: %{bytes: 65_536, overflow: :block, retention_ms: 2000}
                 ],
                 fresh(),
                 15_000
               )

      assert {:ok, ^anchor} =
               SubInd.prepare(SubInd.Local.TestFixture.client(), anchor, raw, timeout: 10_000)

      assert {:ok, h} = SubInd.Local.TestFixture.connect(anchor)

      try do
        assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: epoch}} =
                 Runtime.start_independent(h, raw)

        assert is_integer(pid) and pid > 0
        SubInd.Local.TestFixture.witness(root, pid, id, fixture)

        # A synthetic changed installation identity, never executed. Leave the
        # original helper and owner intact. Recreate the obsolete receipt that
        # previously made this owner selectable by a different active digest.
        old_receipt = Path.join([priv(), "native", "verified-#{anchor.artifact}.json"])
        previous = File.read(old_receipt)

        try do
          File.write!(old_receipt, original)
          File.write!(manifest, JSON.encode!(fake))

          mismatch!(
            Independent.prepare(anchor, System.monotonic_time(:millisecond) + 5000),
            anchor
          )

          mismatch!(
            Independent.connect(
              anchor,
              SubInd.Local.TestFixture.claim(false),
              System.monotonic_time(:millisecond) + 5000,
              System.monotonic_time(:millisecond) + 5000,
              self()
            ),
            anchor
          )

          mismatch!(
            Independent.connect(
              anchor,
              SubInd.Local.TestFixture.claim(true),
              System.monotonic_time(:millisecond) + 5000,
              System.monotonic_time(:millisecond) + 5000,
              self()
            ),
            anchor
          )
        after
          File.write!(manifest, original)

          case previous do
            {:ok, bytes} -> File.write!(old_receipt, bytes)
            {:error, :enoent} -> File.rm(old_receipt)
          end
        end

        assert {:ok,
                %Status{pid: ^pid, phase: :running, attachment_epoch: ^epoch, accepted_input: 0}} =
                 SubInd.status(h)

        SubInd.Local.TestFixture.witness(root, pid, id, fixture)
      after
        assert {:ok, _} = SubInd.kill(h)
        assert {:ok, %Result{cleanup: {:confirmed, _}}} = SubInd.wait(h, timeout: 10_000)
        assert :ok = SubInd.forget(h)
      end
    after
      File.write!(manifest, original)
      File.rm(receipt)
      File.rm(alternate)
    end
  end

  defp mismatch!(result, anchor) do
    assert {:error, %Error{code: code, retry: :never} = error} = result

    if code == :build_mismatch do
      assert error.session_id == anchor.handle.id
      assert error.operation_id == anchor.operation_id
      assert error.detail.namespace == anchor.handle.namespace
      assert error.detail.incarnation == anchor.handle.incarnation
    else
      assert code == :artifact_integrity and error.detail.reason == :namespace_binding
    end
  end

  defp installed do
    manifest = Path.join(priv(), "installed-native.json")
    raw = File.read!(manifest)
    {manifest, raw, JSON.decode!(raw)}
  end

  defp priv, do: to_string(:code.priv_dir(:sub_ind))
  defp helper(manifest), do: Path.join([priv(), "native", manifest["name"]])
  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)

  defp inert_artifact(current) do
    bytes = "not a helper, test only: " <> hex(fresh())
    digest = hex(:crypto.hash(:sha256, bytes))
    name = "subd_ind-#{current["package_version"]}-#{current["target"]}-#{digest}#{@suffix}"
    fake = Map.merge(current, %{"sha256" => digest, "size" => byte_size(bytes), "name" => name})
    path = helper(fake)
    receipt = Path.join([priv(), "native", "verified-#{digest}.json"])
    File.write!(path, bytes, [:binary, :exclusive])
    unless @windows, do: File.chmod!(path, 0o700)
    {path, receipt, fake}
  end

  defp synthetic_anchor(digest) do
    ns = fresh()
    path = Path.join(System.tmp_dir!(), hex(ns))
    refute File.exists?(path)

    %SubInd.Contract.RecoveryAnchor{
      handle: %SubInd.Contract.Handle{namespace: ns, id: fresh(), incarnation: fresh()},
      operation_id: fresh(),
      digest: hex(:crypto.hash(:sha256, "not admitted")),
      profile_sha256: hex(:crypto.hash(:sha256, "not admitted")),
      artifact: digest,
      bytes: 65_536,
      claim_ms: 1000
    }
  end
end
