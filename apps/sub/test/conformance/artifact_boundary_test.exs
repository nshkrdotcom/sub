defmodule Sub.ArtifactBoundaryTest do
  use ExUnit.Case, async: false
  alias Sub.Contract.{Error, Result, Status}
  alias Sub.Runtime
  alias Sub.Transport.Artifacts
  alias Sub.Transport.Independent

  @private_root System.get_env("SUB_LOOKUP_TEST_ROOT")
  @windows match?({:win32, _}, :os.type())
  @suffix if(@windows, do: ".exe", else: "")

  test "current manifest identity and bounded regular-file reads" do
    {manifest, original, current} = installed()
    assert {:ok, %{path: path, sha256: digest}} = Artifacts.verified()
    assert path == helper(current)
    assert digest == current["sha256"]
    assert {:ok, ^path} = Artifacts.executable()

    try do
      for {key, value} <- [
            {"schema", 999},
            {"target", "other-target"},
            {"name", "subd-wrong" <> @suffix},
            {"package_version", "99.0.0"},
            {"provenance", "untrusted"},
            {"protocol_major", 2},
            {"size", 0},
            {"size", 64 * 1024 * 1024 + 1},
            {"sha256", String.duplicate("0", 64)}
          ] do
        File.write!(manifest, JSON.encode!(Map.put(current, key, value)))

        assert {:error, %Error{code: :artifact_integrity, stage: :artifact}} =
                 Artifacts.verified()
      end

      for raw <- ["{", :binary.copy(" ", 8193)] do
        File.write!(manifest, raw)

        assert {:error, %Error{code: :artifact_integrity, stage: :artifact}} =
                 Artifacts.verified()
      end

      File.rm!(manifest)
      assert {:error, %Error{code: :artifact_missing, stage: :artifact}} = Artifacts.verified()
      File.mkdir!(manifest)

      try do
        assert {:error, %Error{code: :artifact_integrity, detail: %{reason: {:manifest, :type}}}} =
                 Artifacts.verified()
      after
        File.rmdir!(manifest)
      end

      {alternate, receipt, fake} = inert_artifact(current)

      try do
        File.write!(manifest, JSON.encode!(fake))
        File.write!(alternate, :binary.copy(<<0>>, fake["size"]))

        assert {:error, %Error{code: :artifact_integrity, detail: %{reason: :helper_digest}}} =
                 Artifacts.verified()
      after
        File.rm(receipt)
        File.rm(alternate)
      end
    after
      File.write!(manifest, original)
    end

    assert {:ok, %{path: ^path, sha256: ^digest}} = Artifacts.verified()
    IO.puts("ARTIFACT_CURRENT_MANIFEST_PASS")
  end

  test "obsolete files and receipts cannot select a helper for any bootstrap operation" do
    {manifest, original, current} = installed()
    {obsolete, receipt, fake} = inert_artifact(current)
    anchor = synthetic_anchor(fake["sha256"])

    try do
      for raw <- [nil, JSON.encode!(fake), "{", JSON.encode!(Map.put(fake, "size", 1))] do
        if raw, do: File.write!(receipt, raw), else: File.rm(receipt)
        mismatch!(Independent.prepare(anchor, 5000), anchor)
        mismatch!(Independent.connect(anchor, false, 5000, self()), anchor)
        mismatch!(Independent.connect(anchor, true, 5000, self()), anchor)
        refute File.exists?(anchor.path)
        assert {:ok, %{sha256: digest}} = Artifacts.verified()
        assert digest == current["sha256"]
      end

      File.rm!(obsolete)
      mismatch!(Independent.connect(anchor, true, 5000, self()), anchor)
      assert File.read!(manifest) == original
    after
      File.rm(receipt)
      File.rm(obsolete)
    end

    IO.puts("ARTIFACT_STALE_RECEIPTS_PASS")
  end

  @tag skip: is_nil(@private_root)
  test "changed current digest refuses an original live owner without takeover" do
    {manifest, original, current} = installed()
    {alternate, receipt, fake} = inert_artifact(current)
    ns = private_dir()
    dir = private_dir()
    id = fresh()
    root = Path.join(dir, "root")
    fixture = Path.join([priv(), "test-fixtures", "startup_fixture" <> @suffix])

    try do
      assert {:ok, anchor, raw} =
               Runtime.plan_independent(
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
                   output: %{bytes: 65_536, overflow: :block, retention_ms: 60_000}
                 ],
                 fresh(),
                 fresh(),
                 15_000
               )

      assert {:ok, ^anchor} = Runtime.prepare_independent(anchor, timeout: 10_000)
      assert {:ok, h} = Runtime.connect_independent(anchor)

      try do
        assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: epoch}} =
                 Runtime.start_independent(h, raw)

        assert is_integer(pid) and pid > 0
        witness(root, "#{pid} #{hex(id)}", System.monotonic_time(:millisecond) + 5000)

        # A synthetic changed installation identity, never executed. Leave the
        # original helper and owner intact. Recreate the obsolete receipt that
        # previously made this owner selectable by a different active digest.
        old_receipt = Path.join([priv(), "native", "verified-#{anchor.artifact}.json"])
        previous = File.read(old_receipt)

        try do
          File.write!(old_receipt, original)
          File.write!(manifest, JSON.encode!(fake))
          mismatch!(Independent.prepare(anchor, 5000), anchor)
          mismatch!(Independent.connect(anchor, false, 5000, self()), anchor)
          mismatch!(Independent.connect(anchor, true, 5000, self()), anchor)
        after
          File.write!(manifest, original)

          case previous do
            {:ok, bytes} -> File.write!(old_receipt, bytes)
            {:error, :enoent} -> File.rm(old_receipt)
          end
        end

        assert {:ok,
                %Status{pid: ^pid, phase: :running, attachment_epoch: ^epoch, accepted_input: 0}} =
                 Sub.status(h)

        witness(root, "#{pid} #{hex(id)}", System.monotonic_time(:millisecond) + 5000)
        IO.puts("ARTIFACT_LIVE_MISMATCH_PASS #{pid} #{epoch}")
      after
        assert {:ok, _} = Sub.kill(h, op_id: fresh())
        assert {:ok, %Result{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
        assert :ok = Sub.forget(h)
      end
    after
      File.write!(manifest, original)
      File.rm(receipt)
      File.rm(alternate)
    end
  end

  defp mismatch!(result, anchor) do
    assert {:error, %Error{code: :build_mismatch, stage: :recover, retry: :never} = error} =
             result

    assert error.session_id == anchor.handle.id
    assert error.operation_id == anchor.operation_id
    assert error.detail.namespace == anchor.handle.namespace
    assert error.detail.incarnation == anchor.handle.incarnation
  end

  defp installed do
    manifest = Path.join(priv(), "installed-native.json")
    raw = File.read!(manifest)
    {manifest, raw, JSON.decode!(raw)}
  end

  defp priv, do: to_string(:code.priv_dir(:sub))
  defp helper(manifest), do: Path.join([priv(), "native", manifest["name"]])
  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)

  defp inert_artifact(current) do
    bytes = "not a helper, test only: " <> hex(fresh())
    digest = hex(:crypto.hash(:sha256, bytes))
    name = "subd-#{current["package_version"]}-#{current["target"]}-#{digest}#{@suffix}"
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

    %Sub.Contract.RecoveryAnchor{
      path: path,
      handle: %Sub.Contract.Handle{namespace: ns, id: fresh(), incarnation: fresh()},
      operation_id: fresh(),
      digest: hex(:crypto.hash(:sha256, "not admitted")),
      artifact: digest,
      bytes: 65_536,
      claim_ms: 1000
    }
  end

  defp private_dir do
    path = Path.join(System.fetch_env!("SUB_LOOKUP_TEST_ROOT"), hex(fresh()))
    File.mkdir!(path)
    unless @windows, do: File.chmod!(path, 0o700)
    path
  end

  defp witness(path, expected, deadline) do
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
    witness(path, expected, deadline)
  end
end
