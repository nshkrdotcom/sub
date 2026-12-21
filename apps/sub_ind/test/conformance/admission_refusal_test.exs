defmodule SubInd.AdmissionRefusalTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  import SubInd.TestRecords
  alias SubInd.Runtime
  alias SubInd.Transport.Artifacts

  @moduletag timeout: 120_000

  test "native resident refusal carries the requested identity and permits only same-intent retry" do
    context = namespace()
    records(Enum.map(1..32, fn _ -> anchor(context) end), "reserved")
    requested = anchor(context)
    refused!(requested, :quota_exceeded, :safe, "resource_limit")
    refute File.exists?(directory(requested))

    assert {:error, %Error{code: :namespace_not_quiescent, retry: :safe}} =
             Runtime.retire_independent_namespace(requested.path, requested.handle.incarnation)
  end

  test "native record limit refusal is distinct from resident debt" do
    context = namespace()
    old = anchor(context)
    records([old | Enum.map(1..255, fn _ -> anchor(context) end)], "never_started")
    requested = anchor(context)
    refused!(requested, :quota_exceeded, :safe, "record_limit")
    refute File.exists?(directory(requested))

    assert {:ok, current} =
             Runtime.retire_independent_namespace(old.path, old.handle.incarnation)

    refute current == old.handle.incarnation
    assert Enum.sort(File.ls!(old.path)) == ["admission.lock", "generation"]
    refused!(old, :generation_retired, :never, "generation_retired")
    refused!(requested, :generation_retired, :never, "generation_retired")
    refute File.exists?(directory(old))
    refute File.exists?(directory(requested))

    assert {:ok, artifact, ^current} =
             SubInd.Transport.Independent.generation(old.path, old.handle.namespace)

    assert artifact == old.artifact

    assert {:error, %Error{code: :generation_retired, retry: :never}} =
             Runtime.retire_independent_namespace(old.path, old.handle.incarnation)

    assert {:ok, ^artifact, ^current} =
             SubInd.Transport.Independent.generation(old.path, old.handle.namespace)
  end

  test "duplicate and interrupted identities do not permit a fresh reservation" do
    context = namespace()
    existing = anchor(context)
    records([existing], "reserved")
    original = File.read!(Path.join(existing.path, "generation"))
    different = %{existing | handle: %{existing.handle | incarnation: fresh()}}
    refused!(different, :generation_retired, :never, "generation_retired")
    refused!(existing, :session_exists, :reconcile, "identity_exists")
    assert File.read!(Path.join(existing.path, "generation")) == original

    File.write!(Path.join(directory(existing), "next"), "", [:exclusive])
    requested = anchor(context)
    refused!(requested, :namespace_unverifiable, :reconcile, "metadata_unverifiable")
    refute File.exists?(directory(requested))

    assert {:error, %Error{code: :outcome_unknown, retry: :reconcile}} =
             Runtime.retire_independent_namespace(existing.path, existing.handle.incarnation)

    assert File.exists?(Path.join(directory(existing), "next"))
    assert File.read!(Path.join(existing.path, "generation")) == original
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
    path = SubInd.TestFixture.private_dir!()
    {:ok, %{sha256: digest}} = Artifacts.verified()
    {:ok, ns} = Base.decode16(Path.basename(path), case: :lower)
    {:ok, ^digest, incarnation} = SubInd.Transport.Independent.generation(path, ns)
    {path, ns, digest, incarnation}
  end
end
