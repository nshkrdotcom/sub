defmodule Sub.BootstrapTest do
  use ExUnit.Case, async: true
  alias Sub.TestFixture

  test "custody-only launch delivers one exact binary record and metadata" do
    directory = TestFixture.private_dir!(:bootstrap)

    for {bytes, index} <- Enum.with_index([<<>>, <<0, 255, 0, 128>>, :binary.copy(<<171>>, 4096)]) do
      path = Path.join(directory, "record-#{index}")

      assert {:ok, handle} =
               Sub.spawn(TestFixture.path(), ["bootstrap-read", path],
                 bootstrap: bytes,
                 stdin: :closed,
                 stdout: :discard,
                 stderr: :discard,
                 output: %{bytes: 0, overflow: :block, retention_ms: 10_000},
                 deadline_ms: 10_000
               )

      assert {:ok, result} = Sub.wait(handle, timeout: 10_000)
      assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
      assert File.read!(path) == bytes
      assert {:ok, status} = Sub.status(handle)

      assert status.bootstrap == %{
               "bytes" => byte_size(bytes),
               "written_prefix" => byte_size(bytes) + 4,
               "sha256" => Base.encode16(:crypto.hash(:sha256, bytes), case: :lower),
               "state" => "complete"
             }

      assert status.streams == %{}
      assert status.retained_bytes == 0
      assert {:ok, identity} = SubCore.Observation.identity(handle, status)
      assert identity.mode == :local_direct
      assert identity.startup_operation_id == status.startup_operation
      assert :ok = Sub.forget(handle)
    end
  end

  test "reader is closed to descendants before the fixture loads other work" do
    directory = TestFixture.private_dir!(:bootstrap)
    path = Path.join(directory, "descendant-record")
    bytes = <<0, 17, 255, 91>>

    assert {:ok, handle} =
             Sub.spawn(TestFixture.path(), ["bootstrap-descendant", path],
               bootstrap: bytes,
               stdin: :closed,
               stdout: :discard,
               stderr: :discard,
               output: %{bytes: 0, overflow: :block, retention_ms: 10_000},
               deadline_ms: 10_000
             )

    assert {:ok, result} = Sub.wait(handle, timeout: 10_000)
    assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
    assert File.read!(path) == bytes
    assert :ok = Sub.forget(handle)
  end

  test "run convenience preserves the bootstrap contract" do
    directory = TestFixture.private_dir!(:bootstrap)
    path = Path.join(directory, "run-record")

    assert {:ok, %{result: result}} =
             Sub.run(TestFixture.path(), ["bootstrap-read", path],
               bootstrap: <<0, 255>>,
               timeout: 10_000,
               max_input_bytes: 0,
               max_output_bytes: 1024
             )

    assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
    assert File.read!(path) == <<0, 255>>
  end
end
