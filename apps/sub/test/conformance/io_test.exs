defmodule Sub.IOTest do
  use ExUnit.Case, async: true
  alias Sub.Test.Fixture, as: F
  alias Sub.Contract.{Error, ReadResult}
  @moduletag :conformance

  test "binary stdin and independent stdout/stderr, ordered close, explicit ACK" do
    h = F.session(["echo"])
    bytes = :binary.list_to_bin(Enum.to_list(0..255)) <> <<0, 255, 0, 128>>
    receipt = F.send_bytes(h, bytes)

    assert {:ok, duplicate} =
             Sub.write(h, bytes, op_id: receipt.op_id, expected_offset: receipt.input_offset)

    assert duplicate.input_offset == receipt.input_offset

    assert {:error, %Error{code: :invalid_spec}} =
             Sub.write(h, "different",
               op_id: receipt.op_id,
               expected_offset: receipt.input_offset
             )

    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:error, %Error{code: :stdin_closed}} = Sub.write(h, <<1>>)
    assert {:error, %Error{code: :invalid_spec}} = Sub.ack(h, :stdout, byte_size(bytes))
    assert F.read_all(h, :stdout) == bytes
    assert F.read_all(h, :stderr) == bytes
    assert {:ok, final} = Sub.wait(h, timeout: 10_000)
    assert final.output_complete?
    assert final.root_exit in [{:code, 0}, {:windows_code, 0}]
    assert {:ok, ^final} = Sub.wait(h)
  end

  test "simultaneous merged pipe sessions preserve bytes, isolation and EOF" do
    sessions =
      for n <- 1..4 do
        {F.session(["echo"], stderr: :merge), :binary.copy(<<n>>, 256)}
      end

    for {h, bytes} <- sessions, do: F.send_bytes(h, bytes)

    for {h, _bytes} <- sessions do
      assert {:ok, _} = Sub.close_stdin(h)
    end

    for {h, bytes} <- sessions do
      assert F.read_all(h, :stdout) == bytes <> bytes
      assert {:ok, result} = Sub.wait(h, timeout: 10_000)
      assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
      assert {:confirmed, _} = result.cleanup
      assert result.output_complete?
      assert Map.keys(result.stream_summaries) == ["stdout"]
      assert :ok = Sub.forget(h)
    end
  end

  test "argument vector retains empty, quotes, whitespace and shell metacharacters" do
    args = ["", " ", "a b", "x\\\"y", "&|;<>$()", "snowman \u2603", "tail\\"]
    assert {:ok, _, %{stdout: out, stderr: <<>>}} = Sub.run(F.path(), ["args" | args])
    assert JSON.decode!(String.trim(out)) == args
  end

  test "replace environment is exact and does not inject PATH" do
    env = %{"SUB_VALUE" => "value"}
    if match?({:win32, _}, :os.type()), do: assert(is_binary(System.get_env("SystemRoot")))

    env =
      if match?({:win32, _}, :os.type()),
        do: Map.put(env, "SystemRoot", System.fetch_env!("SystemRoot")),
        else: env

    assert {:ok, _, %{stdout: out}} =
             Sub.run(F.path(), ["env", "SUB_VALUE", "PATH"], env_mode: :replace, env: env)

    assert JSON.decode!(String.trim(out)) == [["SUB_VALUE", "value"], ["PATH", nil]]
  end

  test "large environments retain exact values in both lifetimes" do
    env = Map.new(0..128, fn n -> {"SUB_ENV_#{n}", "value-#{n}"} end)

    env =
      if match?({:win32, _}, :os.type()),
        do: Map.put(env, "SystemRoot", System.fetch_env!("SystemRoot")),
        else: env

    for lifetime <- [:terminate_on_vm_exit, :recover] do
      dir = F.recovery_dir()
      on_exit(fn -> File.rm_rf!(dir) end)
      keys = Map.keys(env) |> Enum.sort()

      h =
        F.session(["env"] ++ keys ++ ["PATH"],
          env_mode: :replace,
          env: env,
          lifetime: lifetime,
          state_dir: dir
        )

      assert {:ok, %{output_complete?: true, root_exit: exit}} = Sub.wait(h, timeout: 10_000)
      assert exit in [{:code, 0}, {:windows_code, 0}]
      assert F.read_all(h, :stderr) == <<>>
      expected = Enum.map(keys, &[&1, Map.fetch!(env, &1)]) ++ [["PATH", nil]]
      assert JSON.decode!(F.read_all(h, :stdout)) == expected
    end
  end

  test "environment snapshots always use bounded wire pairs" do
    context = %{
      owner: self(),
      id: <<0::128>>,
      cwd: "/work",
      env: Map.new(0..127, fn n -> {"SUB_ENV_#{n}", "value-#{n}"} end),
      windows: false,
      state_dir: nil,
      transport: :port
    }

    assert {:ok, small} = Sub.Core.validate("fixture", [], [], context)
    assert small.native.env == Enum.map(Enum.sort(context.env), fn {k, v} -> [k, v] end)

    assert {:ok, large} =
             Sub.Core.validate("fixture", [], [env: %{"ADDED" => "value"}], context)

    assert large.env == Map.put(context.env, "ADDED", "value")
    assert length(large.native.env) == 129
    assert Map.new(large.native.env, fn [k, v] -> {k, v} end) == large.env
    assert {:ok, _} = Sub.Wire.Codec.encode(large.native)
    assert {:error, :invalid_json} = Sub.Wire.Codec.encode(large.env)

    excessive = Map.new(0..4096, fn n -> {"K#{n}", ""} end)

    assert {:error, %Error{code: :invalid_spec, stage: :validation}} =
             Sub.Core.validate("fixture", [], [env_mode: :replace, env: excessive], context)
  end

  test "Windows inherited drive directory entries are not passed as ordinary environment keys" do
    context = %{
      owner: self(),
      id: <<0::128>>,
      cwd: "C:/work",
      env: %{"=C:" => "C:/work", "" => "C:=C:/work", "Path" => "C:/tools", "EMPTY" => ""},
      windows: true,
      state_dir: nil,
      transport: :port
    }

    assert {:ok, spec} = Sub.Core.validate("fixture.exe", [], [env_mode: :inherit], context)
    assert spec.native.env == [["EMPTY", ""], ["Path", "C:/tools"]]

    assert {:error, %Error{code: :invalid_spec}} =
             Sub.Core.validate("fixture.exe", [], [env: %{"=C:" => "C:/work"}], context)

    assert {:ok, spec} =
             Sub.Core.validate("fixture.exe", [], [env: %{"PATH" => "C:/other"}], context)

    assert spec.native.env == [["EMPTY", ""], ["PATH", "C:/other"]]
  end

  test "run drains both pipes beyond OS pipe buffer" do
    assert {:ok, result, %{stdout: stdout, stderr: stderr}} =
             Sub.run(F.path(), ["flood", "524288"],
               output: %{bytes: 131_072, overflow: :block},
               timeout: 20_000
             )

    assert stdout == :binary.copy("o", 524_288)
    assert stderr == :binary.copy("e", 524_288)
    assert result.output_complete?
  end

  test "run preserves the full collection budget and cancels on additional output" do
    assert {:error,
            %Error{
              code: :quota_exceeded,
              detail: %{handle: h, output: %{stdout: "REA", stderr: <<>>}}
            }} =
             Sub.run(F.path(), ["hold-no-stdin"],
               collection_bytes: 3,
               cancel_plan: [kill: 0],
               timeout: 10_000
             )

    on_exit(fn -> F.cleanup(h) end)

    assert {:ok, %{termination_reason: :cancelled, cleanup: {:confirmed, _}}} =
             Sub.wait(h, timeout: 10_000)

    assert {:ok, %{streams: %{"stdout" => %{"ack" => "3"}}}} = Sub.status(h)
  end

  test "run succeeds when both streams end at the exact shared collection limit" do
    assert {:ok, result, %{stdout: stdout, stderr: stderr}} =
             Sub.run(F.path(), ["flood", "64"], collection_bytes: 128)

    assert {:ok, h} = Sub.lookup(result.id)
    on_exit(fn -> F.cleanup(h) end)
    assert stdout == :binary.copy("o", 64)
    assert stderr == :binary.copy("e", 64)
    assert result.output_complete?
  end

  test "run timeout returns a handle without cancelling unless requested" do
    assert {:error, %Error{code: :timeout, detail: %{handle: h, output: _}}} =
             Sub.run(F.path(), ["hold-no-stdin"], timeout: 50, cancel_plan: [kill: 0])

    on_exit(fn -> F.cleanup(h) end)
    assert {:ok, %{phase: :running}} = Sub.status(h)
    assert {:ok, _} = Sub.cancel(h)
    assert {:ok, %{termination_reason: :cancelled}} = Sub.wait(h, timeout: 10_000)

    id = :crypto.strong_rand_bytes(16)

    assert {:error, %Error{code: :invalid_spec}} =
             Sub.run(F.path(), ["exit", "0"], session_id: id, cancel_on_timeout: :invalid)

    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
  end

  test "cancellation drains a saturated blocking spool without requiring ACK" do
    h =
      F.session(["blocked-output"],
        output: %{bytes: 1, overflow: :block},
        cancel_plan: [kill: 0],
        drain_timeout_ms: 5000
      )

    assert {"R", 1} = F.read_until(h, :stdout, "R")
    assert :ok = await_full_spool(h, System.monotonic_time(:millisecond) + 5000)
    assert {:ok, _} = Sub.cancel(h)
    assert {:ok, result} = Sub.wait(h, timeout: 10_000)
    assert result.termination_reason == :cancelled
    assert {:confirmed, _} = result.cleanup
    refute result.output_complete?
    assert {:ok, %ReadResult{data: prefix}} = Sub.read(h, :stdout, 0)
    assert prefix == "R"
    assert {:ok, %ReadResult{gap: {1, 2, _}}} = Sub.read(h, :stdout, 1)
    assert {:ok, %ReadResult{eof?: true, data: <<>>}} = Sub.read(h, :stdout, 2)
  end

  test "root cancellation resolves writes and drains when a descendant retains pipes" do
    dir = F.state_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    lock = Path.join(dir, "hold.lock")
    holder = F.session(["lock-hold", lock])
    F.read_until(holder, :stdout, "READY")

    h =
      F.session(["inherit-pipes", lock],
        containment: :root,
        cancel_plan: [kill: 0],
        drain_timeout_ms: 250
      )

    try do
      F.read_until(h, :stdout, "INHERITED_READY")
      chunk = :binary.copy(<<0>>, 65_536)

      deadline = System.monotonic_time(:millisecond) + 5000

      receipts =
        for _ <- 1..8 do
          op = :crypto.strong_rand_bytes(16)
          assert {:ok, receipt} = write_when_ready(h, chunk, op, deadline)
          assert receipt.op_id == op
          receipt
        end

      last = List.last(receipts)
      assert {:ok, %{state: :accepted}} = Sub.write_status(h, last.op_id)
      assert {:ok, _} = Sub.kill(h, scope: :root)
      assert {:ok, result} = Sub.wait(h, timeout: 10_000)
      assert result.cleanup == {:confirmed, :root}
      refute result.output_complete?

      written =
        Enum.map(receipts, fn receipt ->
          assert {:ok, status} = Sub.await_write(h, receipt.op_id, 5_000)
          assert status.state in [:written, :partial]
          assert status.written_bytes in 0..byte_size(chunk)
          status.written_bytes
        end)

      assert Enum.sum(written) < 8 * byte_size(chunk)
    after
      # Release the descendant's lock even if an assertion fails.
      Sub.close_stdin(holder)
      Sub.wait(holder, timeout: 10_000)
    end
  end

  defp write_when_ready(h, bytes, op, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    assert remaining > 0, "write admission deadline expired"

    case Sub.write(h, bytes, op_id: op, timeout: remaining) do
      {:error, %Error{code: :busy, stage: :transport, retry: :safe}} ->
        :erlang.yield()
        write_when_ready(h, bytes, op, deadline)

      result ->
        result
    end
  end

  defp await_full_spool(h, deadline) do
    assert System.monotonic_time(:millisecond) < deadline, "spool never saturated"

    case Sub.stats(h) do
      {:ok, %{fields: %{"blocked_output_chunks" => 1, "retained_bytes" => 1}}} ->
        :ok

      {:ok, _} ->
        :erlang.yield()
        await_full_spool(h, deadline)
    end
  end

  test "drop-oldest reports missing prefix, does not fabricate bytes" do
    h = F.session(["flood", "262144"], output: %{bytes: 32768, overflow: :drop_oldest})
    assert {:ok, result} = Sub.wait(h, timeout: 10_000)
    refute result.output_complete?
    assert {:ok, %ReadResult{gap: {0, next, _}}} = Sub.read(h, :stdout, 0)
    assert next > 0
    assert :ok = Sub.ack(h, :stdout, next)
  end

  test "unsupported NIF request happens before touching recovery state" do
    dir =
      Path.join(
        System.tmp_dir!(),
        "sub-absent-" <> Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
      )

    assert {:error, %Error{code: :nif_unavailable, detail: %{reason: :deferred}}} =
             Sub.spawn(F.path(), ["hold"], lifetime: :recover, state_dir: dir, transport: :nif)

    refute File.exists?(dir)
  end
end
