defmodule Sub.AdmissionRefusalTest do
  use ExUnit.Case, async: false
  alias Sub.Contract.{Error, Handle, RecoveryAnchor}
  alias Sub.Runtime
  alias Sub.Transport.Artifacts

  @private_root System.get_env("SUB_LOOKUP_TEST_ROOT")
  @windows match?({:win32, _}, :os.type())
  @moduletag skip: is_nil(@private_root)
  @moduletag timeout: 120_000

  test "native resident refusal carries the requested identity and permits only same-intent retry" do
    context = namespace()
    for _ <- 1..32, do: record(anchor(context), "reserved")
    requested = anchor(context)
    refused!(requested, :quota_exceeded, :safe, "resource_limit")
    refute File.exists?(directory(requested))

    assert {:error, %Error{code: :namespace_not_quiescent, retry: :safe}} =
             Runtime.retire_independent_namespace(requested.path, requested.handle.incarnation)

    IO.puts("ADMISSION_RESIDENT_REFUSAL_PASS")
  end

  test "native record limit refusal is distinct from resident debt" do
    context = namespace()
    old = anchor(context)
    record(old, "never_started")
    for _ <- 1..255, do: record(anchor(context), "never_started")
    requested = anchor(context)
    refused!(requested, :quota_exceeded, :safe, "record_limit")
    refute File.exists?(directory(requested))
    IO.puts("ADMISSION_RECORD_REFUSAL_PASS")

    assert {:ok, current} =
             Runtime.retire_independent_namespace(old.path, old.handle.incarnation)

    refute current == old.handle.incarnation
    assert Enum.sort(File.ls!(old.path)) == ["admission.lock", "generation"]
    refused!(old, :generation_retired, :never, "generation_retired")
    refused!(requested, :generation_retired, :never, "generation_retired")
    refute File.exists?(directory(old))
    refute File.exists?(directory(requested))

    assert {:ok, artifact, ^current} =
             Sub.Transport.Independent.generation(old.path, old.handle.namespace)

    assert artifact == old.artifact

    assert {:error, %Error{code: :generation_retired, retry: :never}} =
             Runtime.retire_independent_namespace(old.path, old.handle.incarnation)

    assert {:ok, ^artifact, ^current} =
             Sub.Transport.Independent.generation(old.path, old.handle.namespace)

    IO.puts("ADMISSION_GENERATION_RETIREMENT_PASS")
  end

  test "duplicate and interrupted identities do not permit a fresh reservation" do
    context = namespace()
    existing = anchor(context)
    record(existing, "reserved")
    original = File.read!(Path.join(directory(existing), "record"))
    different = %{existing | handle: %{existing.handle | incarnation: fresh()}}
    refused!(different, :generation_retired, :never, "generation_retired")
    refused!(existing, :session_exists, :reconcile, "identity_exists")
    assert File.read!(Path.join(directory(existing), "record")) == original

    private_file(Path.join(directory(existing), "next"), "")
    requested = anchor(context)
    refused!(requested, :namespace_unverifiable, :reconcile, "metadata_unverifiable")
    refute File.exists?(directory(requested))

    assert {:error, %Error{code: :outcome_unknown, retry: :reconcile}} =
             Runtime.retire_independent_namespace(existing.path, existing.handle.incarnation)

    assert File.exists?(Path.join(directory(existing), "next"))
    assert File.read!(Path.join(directory(existing), "record")) == original
    IO.puts("ADMISSION_METADATA_REFUSAL_PASS")
  end

  defp refused!(anchor, code, retry, reason) do
    assert {:error, %Error{code: ^code, stage: :bootstrap, retry: ^retry} = error} =
             Runtime.prepare_independent(anchor, timeout: 30_000)

    assert error.session_id == anchor.handle.id
    assert error.operation_id == anchor.operation_id

    assert error.detail == %{
             effect: :not_reserved_by_attempt,
             reason: reason,
             namespace: anchor.handle.namespace,
             incarnation: anchor.handle.incarnation
           }
  end

  defp namespace do
    path = Path.join(System.fetch_env!("SUB_LOOKUP_TEST_ROOT"), hex(fresh()))
    private_directory(path)
    # This private test directory may contain a real reservation if a gate fails.
    # Preserve it for custody reconciliation; the external run owns its lifetime.
    {:ok, %{sha256: digest}} = Artifacts.verified()
    {:ok, ns} = Base.decode16(Path.basename(path), case: :lower)
    {:ok, ^digest, incarnation} = Sub.Transport.Independent.generation(path, ns)
    {path, ns, digest, incarnation}
  end

  defp anchor({path, ns, digest, incarnation}) do
    %RecoveryAnchor{
      path: path,
      handle: %Handle{namespace: ns, id: fresh(), incarnation: incarnation},
      operation_id: fresh(),
      digest: String.duplicate("a", 64),
      artifact: digest,
      bytes: 65_536,
      claim_ms: 1000
    }
  end

  defp record(anchor, phase) do
    dir = directory(anchor)
    private_directory(dir)
    private_file(Path.join(dir, "life"), "")
    key = :crypto.strong_rand_bytes(32)
    if phase == "reserved", do: private_file(Path.join(dir, "credential"), key)

    value = %{
      "schema" => 3,
      "profile" => "local_vm_independent",
      "containment" => if(@windows, do: "strong", else: "root"),
      "anchor" => RecoveryAnchor.wire(anchor),
      "phase" => phase,
      "owner" => nil,
      "launch_commitment" => String.duplicate("b", 64),
      "credential_digest" => hex(:crypto.hash(:sha256, key)),
      "endpoint" => nil
    }

    private_file(Path.join(dir, "record"), JSON.encode!(value))
  end

  defp private_directory(path) do
    File.mkdir!(path)
    unless @windows, do: File.chmod!(path, 0o700)
  end

  defp private_file(path, data) do
    File.write!(path, data, [:binary, :exclusive])
    unless @windows, do: File.chmod!(path, 0o600)
  end

  defp directory(anchor), do: Path.join(anchor.path, hex(anchor.handle.id))
  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
end
