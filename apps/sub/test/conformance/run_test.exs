defmodule Sub.RunTest do
  use ExUnit.Case, async: true
  alias Sub.TestFixture

  test "one writer and both drains progress across window boundaries and release on exit" do
    data = :binary.copy(<<0, 255>>, 300_000)
    cap = byte_size(data) + 300_000
    opts = [input: data, max_input_bytes: byte_size(data), max_output_bytes: cap, timeout: 15_000]

    assert {:ok, %{stdout: ^data, stderr: diagnostic, result: result}} =
             Sub.run(TestFixture.path(), ["run-duplex"], opts)

    assert diagnostic == :binary.copy(<<0xAB>>, 300_000)
    assert result.root_exit in [{:code, 7}, {:windows_code, 7}]
    assert {:error, %{code: :not_found}} = Sub.lookup(result.id)

    assert {:error, %{code: :output_limit}} =
             Sub.run(
               TestFixture.path(),
               ["run-duplex"],
               Keyword.put(opts, :max_output_bytes, cap - 1)
             )
  end

  @tag timeout: 90_000
  @tag :slow
  test "worker and caller loss cancel and retire, stalled ACK observes the original deadline" do
    dir = TestFixture.private_dir!(:installation)
    assert :ok = Sub.Isolated.run(Sub.IsolatedAdmission, :run_failures, [TestFixture.path(), dir])
  end

  test "EOF, empty caps, validation and bounded cancellation" do
    opts = [max_input_bytes: 0, max_output_bytes: 0, timeout: 5000]
    assert {:ok, %{stdout: "", stderr: ""}} = Sub.run(TestFixture.path(), ["run-eof"], opts)

    for extra <- [
          [timeout: 1],
          [input: <<0>>],
          [max_input_bytes: 10],
          [owner: self()],
          [output: %{}]
        ] do
      assert {:error, %{code: :invalid_spec}} = Sub.run("unreachable", [], opts ++ extra)
    end

    assert {:error, %{code: :timeout}} =
             Sub.run(TestFixture.path(), ["run-wait"], Keyword.put(opts, :timeout, 400))
  end

  @tag :slow
  test "repeated runs retire their bounded helpers and preserve unrelated messages" do
    assert :ok = Sub.Isolated.run(Sub.IsolatedAdmission, :run_repeated, [TestFixture.path()])
  end
end
