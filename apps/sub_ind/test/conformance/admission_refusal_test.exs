defmodule SubInd.AdmissionRefusalTest do
  use ExUnit.Case, async: true
  @moduletag :slow
  alias SubCore.Contract.Error
  import SubInd.TestRecords
  alias SubInd.Transport.Artifacts

  @moduletag timeout: 120_000

  test "native resident refusal carries the requested identity and permits only same-intent retry" do
    context = namespace()
    records(Enum.map(1..32, fn _ -> anchor(context) end), "reserved")
    requested = anchor(context)
    refused!(requested, :quota_exceeded, :safe, "resource_limit")
    refute File.exists?(directory(requested))

    assert {:error, %Error{code: :namespace_not_quiescent, retry: :safe}} =
             SubInd.Transport.Independent.retire(
               SubInd.TestFixture.dir(requested),
               requested.handle.incarnation,
               SubInd.TestFixture.private_dir!(:installation),
               :crypto.strong_rand_bytes(16),
               System.monotonic_time(:millisecond) + 30_000
             )
  end

  test "native record limit refusal is distinct from resident debt" do
    context = namespace()
    old = anchor(context)
    full = [old | Enum.map(1..255, fn _ -> anchor(context) end)]
    records(full, "never_started")

    assert {:ok, %{"count" => 256, "rows" => rows}} =
             SubInd.list(SubInd.TestFixture.client(), old.handle.namespace)

    assert Enum.map(rows, & &1["session"]) ==
             Enum.sort(Enum.map(full, &Base.encode16(&1.handle.id, case: :lower)))

    requested = anchor(context)
    refused!(requested, :quota_exceeded, :safe, "record_limit")
    refute File.exists?(directory(requested))

    assert {:ok, current} =
             SubInd.Transport.Independent.retire(
               SubInd.TestFixture.dir(old),
               old.handle.incarnation,
               SubInd.TestFixture.private_dir!(:installation),
               :crypto.strong_rand_bytes(16),
               System.monotonic_time(:millisecond) + 30_000
             )

    refute current == old.handle.incarnation
    assert Enum.sort(File.ls!(SubInd.TestFixture.dir(old))) == ["admission.lock", "generation"]
    refused!(old, :generation_retired, :never, "generation_retired")
    refused!(requested, :generation_retired, :never, "generation_retired")
    refute File.exists?(directory(old))
    refute File.exists?(directory(requested))

    assert {:ok, artifact, ^current} =
             SubInd.Transport.Independent.generation(
               SubInd.TestFixture.dir(old),
               old.handle.namespace
             )

    assert artifact == old.artifact

    assert {:error, %Error{code: :generation_retired, retry: :never}} =
             SubInd.Transport.Independent.retire(
               SubInd.TestFixture.dir(old),
               old.handle.incarnation,
               SubInd.TestFixture.private_dir!(:installation),
               :crypto.strong_rand_bytes(16),
               System.monotonic_time(:millisecond) + 30_000
             )

    assert {:ok, ^artifact, ^current} =
             SubInd.Transport.Independent.generation(
               SubInd.TestFixture.dir(old),
               old.handle.namespace
             )
  end

  test "duplicate and interrupted identities do not permit a fresh reservation" do
    context = namespace()
    existing = anchor(context)
    records([existing], "reserved")
    original = File.read!(Path.join(SubInd.TestFixture.dir(existing), "generation"))
    different = %{existing | handle: %{existing.handle | incarnation: fresh()}}
    refused!(different, :generation_retired, :never, "generation_retired")
    refused!(existing, :session_exists, :reconcile, "identity_exists")
    assert File.read!(Path.join(SubInd.TestFixture.dir(existing), "generation")) == original

    File.write!(Path.join(directory(existing), "next"), "", [:exclusive])
    requested = anchor(context)
    refused!(requested, :namespace_unverifiable, :reconcile, "metadata_unverifiable")
    refute File.exists?(directory(requested))

    assert {:error, %Error{code: :outcome_unknown, retry: :reconcile}} =
             SubInd.Transport.Independent.retire(
               SubInd.TestFixture.dir(existing),
               existing.handle.incarnation,
               SubInd.TestFixture.private_dir!(:installation),
               :crypto.strong_rand_bytes(16),
               System.monotonic_time(:millisecond) + 30_000
             )

    assert File.exists?(Path.join(directory(existing), "next"))
    assert File.read!(Path.join(SubInd.TestFixture.dir(existing), "generation")) == original
  end

  if match?({:unix, :linux}, :os.type()) do
    test "unusable socket path refuses the original identity before reserving custody" do
      parent = SubInd.TestFixture.private_dir!(:installation)
      path = Path.join(parent, Base.encode16(fresh(), case: :lower))
      File.mkdir!(path)
      File.chmod!(path, 0o700)
      SubInd.TestFixture.bind!(path)
      requested = anchor(namespace(path))
      assert byte_size(Path.join(directory(requested), "socket")) >= 108
      generation = Path.join(path, "generation")
      before = File.read!(generation)

      refused!(requested, :invalid_spec, :never, "invalid_endpoint")

      assert File.read!(generation) == before
      refute File.exists?(directory(requested))

      assert {:ok, %{"count" => 0, "rows" => [], "capacity" => %{"records" => 0, "bytes" => 0}}} =
               SubInd.list(SubInd.TestFixture.client(), requested.handle.namespace)
    end
  end

  defp refused!(anchor, code, retry, reason) do
    assert {:error, %Error{code: ^code, stage: :bootstrap, retry: ^retry} = error} =
             SubInd.Transport.Independent.prepare(
               anchor,
               System.monotonic_time(:millisecond) + 30_000
             )

    assert error.session_id == anchor.handle.id
    assert error.operation_id == anchor.operation_id

    assert error.detail == %{
             effect: :not_reserved_by_attempt,
             reason: reason,
             namespace: anchor.handle.namespace,
             incarnation: anchor.handle.incarnation
           }
  end

  defp namespace(path \\ SubInd.TestFixture.private_dir!()) do
    {:ok, %{sha256: digest}} = Artifacts.verified()
    {:ok, ns} = Base.decode16(Path.basename(path), case: :lower)
    {:ok, ^digest, incarnation} = SubInd.Transport.Independent.generation(path, ns)
    {path, ns, digest, incarnation}
  end
end
