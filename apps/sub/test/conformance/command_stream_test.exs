defmodule Sub.CommandStreamTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  alias Sub.TestFixture

  @tag :slow
  test "failure before forget leaves the exact completed session recoverable" do
    assert :ok = SubTest.Peer.run(Sub.IsolatedAdmission, :lost_forget, [TestFixture.path()])
  end

  test "bare executable, binary input and lazy single consumption" do
    stream = Sub.stream!(["git", "hash-object", "--stdin"], input: "hello\n")
    assert Enum.join(stream) =~ ~r/^[a-f0-9]{40,64}\s*$/
    assert_raise ArgumentError, fn -> Enum.to_list(stream) end
    assert [] = Sub.stream!([TestFixture.path(), "run-eof"]) |> Enum.to_list()
  end

  @tag :tmp_dir
  test "file to file with no custom workers", %{tmp_dir: dir} do
    src = Path.join(dir, "source")
    dst = Path.join(dir, "target")
    data = :binary.copy(<<0, 255, 10, 13>>, 300_000)
    File.write!(src, data)
    cmd = [TestFixture.path(), "run-copy-ok"]

    Sub.stream!(cmd, input: File.stream!(src, 65536))
    |> Stream.into(File.stream!(dst))
    |> Stream.run()

    assert File.read!(dst) == data
  end

  test "nonzero exit carries stderr and settlement, validation never launches" do
    error =
      assert_raise Error, fn ->
        Sub.stream!([TestFixture.path(), "run-copy"], input: ["a", "b"]) |> Stream.run()
      end

    assert error.code == :nonzero_exit
    assert error.detail.result.root_exit in [{:code, 7}, {:windows_code, 7}]
    assert byte_size(error.detail.stderr) == 300_000
    assert {:error, %{code: :not_found}} = Sub.lookup(error.detail.result.id)

    for opts <- [[timeout: 0], [input: 1], [input: [], input: []], [bogus: true]] do
      assert_raise Error, fn -> Sub.stream!(["git", "--version"], opts) |> Stream.run() end
    end
  end

  test "early halt and downstream exception both settle before returning" do
    parent = self()

    for action <- [:halt, :raise] do
      source =
        Stream.repeatedly(fn ->
          unless Process.get(:sent), do: send(parent, {:producer, self()})
          Process.put(:sent, true)
          :binary.copy("a", 65536)
        end)

      stream = Sub.stream!([TestFixture.path(), "run-copy-ok"], input: source)

      case action do
        :halt ->
          assert [<<97, _::binary>>] = Enum.take(stream, 1)

        :raise ->
          assert_raise RuntimeError, "sink", fn -> Enum.each(stream, fn _ -> raise "sink" end) end
      end

      assert_received {:producer, pid}
      refute Process.alive?(pid)
    end
  end

  test "suspension and zip before first demand never acquire the command" do
    stream = Sub.stream!([TestFixture.path(), "run-eof"])

    assert {:suspended, :acc, continue} =
             Enumerable.reduce(stream, {:suspend, :acc}, fn _, a -> {:cont, a} end)

    assert {:halted, :acc} = continue.({:halt, :acc})
    assert [] == Enum.to_list(Stream.zip([], stream))

    assert_raise RuntimeError, "upstream", fn ->
      Stream.zip(Stream.map([1], fn _ -> raise "upstream" end), stream) |> Enum.to_list()
    end

    assert [] == Enum.to_list(stream)
  end

  test "a sink failure survives a concurrent source failure" do
    parent = self()

    source =
      Stream.map([:first, :second], fn
        :first ->
          send(parent, {:source, self()})
          "one"

        :second ->
          receive do
            :fail -> raise "source"
          end
      end)

    assert_raise RuntimeError, "sink", fn ->
      Sub.stream!([TestFixture.path(), "run-copy-ok"], input: source)
      |> Enum.each(fn _ ->
        assert_received {:source, producer}
        ref = Process.monitor(producer)
        send(producer, :fail)
        assert_receive {:DOWN, ^ref, :process, ^producer, _}, 5000
        raise "sink"
      end)
    end
  end

  test "consumption deadline can exceed startup timeout" do
    assert [] == Enum.to_list(Sub.stream!([TestFixture.path(), "run-eof"], timeout: 60_001))
    assert_raise Error, fn -> Enum.to_list(Sub.stream!(["git"], timeout: 86_400_001)) end
  end

  test "an early exit preserves both the root result and incomplete input" do
    input = Stream.cycle([:binary.copy("x", 65536)])

    error =
      assert_raise Error, fn -> Sub.stream!(["git", "--version"], input: input) |> Enum.join() end

    assert error.code == :stdin_closed
    assert error.detail.input_error in [:stdin_closed, :outcome_unknown]
    assert error.detail.result.root_exit in [{:code, 0}, {:windows_code, 0}]
    assert {:confirmed, _} = error.detail.result.cleanup
    assert {:error, %{code: :not_found}} = Sub.lookup(error.detail.result.id)
  end
end
