defmodule Sub.TestMutationRecovery do
  @moduledoc false
  import ExUnit.Assertions
  alias Sub.Contract.{Error, ReadResult, Result, Status, WriteReceipt, WriteStatus}
  alias Sub.{Runtime, Transport, Wire}

  @chunk 65_536
  @max_chunks 4
  @registry Sub.Runtime.Registry

  # This module runs only in the two child test VMs. It is not a launcher or
  # a native test mode: all mutations go through the existing Sub interface.
  def run("lose_close", ns, dir, fixture) do
    id = fresh()
    marker = Path.join(dir, "root")

    opts = [
      session_id: id,
      cwd: dir,
      env: %{"SUB_STARTUP_TOKEN" => hex(id)},
      deadline_ms: 45_000,
      drain_timeout_ms: 1000,
      cancel_plan: [kill: 0],
      output: %{bytes: 1_048_576, overflow: :block, retention_ms: 5000}
    ]

    assert {:ok, anchor, raw} =
             Runtime.plan_independent(ns, fixture, ["gated_echo", marker], opts, fresh(), 15_000)

    save(dir, "anchor", anchor)
    assert {:ok, ^anchor} = Runtime.prepare_independent(anchor, timeout: 10_000)
    assert {:ok, h} = Runtime.connect_independent(anchor)

    assert {:ok, %Status{phase: :running, pid: pid, attachment_epoch: 1}} =
             Runtime.start_independent(h, raw)

    assert is_integer(pid) and pid > 0
    assert {:ok, vm} = Transport.vm_identity(self())
    root = identity(pid)
    await_marker(marker, "#{pid} #{hex(id)}\n")

    assert %Status{stdin_closed?: false, stdin_close_requested?: false, accepted_input: 0} =
             status(h)

    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    # Do not assume the kernel pipe capacity. Fill only a bounded amount,
    # requiring an observed accepted-but-not-completed write before CLOSE.
    writes = fill(h, [])
    accepted = length(writes) * @chunk
    accepted_wire = Integer.to_string(accepted)
    assert %Status{accepted_input: ^accepted, written_input: written} = status(h)
    assert written < accepted, "fixture did not establish pending input"

    [{actor, {^h, _, ^anchor}}] = Registry.lookup(@registry, {h.namespace, id})
    worker = :sys.get_state(actor).worker
    observer = self()

    :persistent_term.put({Transport, worker}, fn conn, kind, _deadline ->
      if kind == :close_stdin do
        case queued_reply(conn) do
          :event ->
            # The normal receive path must handle the event and rearm an
            # active-once socket before the following correlated reply can arrive.
            # receive_response invokes this hook again after the event.
            :ok

          {frame, bytes} ->
            send(observer, {:close_reply, self(), conn.port, frame, hash(bytes)})

            # Keep the real executor and its unread native frame parked even
            # after the caller times out. The VM is halted without disconnect.
            receive do
              :release_unexpected -> raise "reply-loss barrier was released"
            after
              15_000 -> raise "reply-loss barrier expired"
            end
        end
      end
    end)

    caller = Task.async(fn -> Sub.close_stdin(h, timeout: 3000) end)

    assert_receive {:close_reply, ^worker, port,
                    %{
                      kind: :reply,
                      request: request,
                      epoch: 1,
                      payload: %{
                        "status" => "ok",
                        "result" => %{
                          "stdin_close_requested" => true,
                          "stdin_closed" => false,
                          "accepted_input" => ^accepted_wire
                        }
                      }
                    } = frame, reply_hash},
                   3000

    assert request > 0

    assert {:error, %Error{code: :timeout, retry: :reconcile, operation_id: nil, session_id: ^id}} =
             Task.await(caller, 5000)

    # Prove the cut is after native acceptance and before BEAM consumption.
    # No synthetic frame, caller alias alone, or post-return hook qualifies.
    assert Process.alive?(actor) and Process.alive?(worker)
    assert {^frame, bytes} = matching_reply(worker, request, 1, port)
    assert hash(bytes) == reply_hash
    assert identity(pid) == root
    refute File.exists?(marker <> ".read-go")

    save(dir, "cut", %{vm: vm, vm_pid: System.pid(), pid: pid, root: root, writes: writes})

    IO.inspect(
      Map.merge(facts(anchor, writes, vm, pid, root), %{
        request: request,
        epoch: 1,
        reply_sha256: reply_hash,
        accepted_input: accepted,
        written_before_close: written,
        stdin_close_requested: true,
        stdin_closed: false,
        caller_retry: :reconcile
      }),
      label: "CLOSE cut"
    )

    # run_vm observes the actual child VM exit before starting recovery.
  end

  def run("recover_close", _ns, dir, _fixture) do
    anchor = load(dir, "anchor")

    %{vm: original_vm, vm_pid: original_vm_pid, pid: pid, root: root, writes: writes} =
      load(dir, "cut")

    h = anchor.handle
    id = h.id
    inc = h.incarnation
    marker = Path.join(dir, "root")
    accepted = length(writes) * @chunk
    accepted_wire = Integer.to_string(accepted)
    assert {:ok, vm} = Transport.vm_identity(self())
    refute vm == original_vm
    refute System.pid() == original_vm_pid
    assert identity(pid) == root
    assert File.read!(marker) == "#{pid} #{hex(id)}\n"
    refute File.exists?(marker <> ".read-go")
    assert {:ok, ^h} = Runtime.reconnect_independent(anchor, timeout: 10_000)
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)

    assert %Status{
             id: ^id,
             incarnation: ^inc,
             pid: ^pid,
             phase: :running,
             attachment_epoch: 2,
             freshness: :authoritative,
             accepted_input: ^accepted,
             written_input: written,
             stdin_close_requested?: true,
             stdin_closed?: false,
             control_request: :none
           } = status(h)

    assert written < accepted

    assert {:ok, %Status{pid: ^pid, incarnation: ^inc, attachment_epoch: 2}} =
             Runtime.reconcile_start(h)

    # The original pending write remains reconcilable by its own ID. Exact
    # replay is legal even though the close barrier now rejects new input.
    {op, offset} = List.last(writes)

    assert {:ok, %WriteStatus{state: :accepted, input_offset: ^offset, accepted_bytes: @chunk}} =
             Sub.write_status(h, op)

    assert {:ok, %WriteReceipt{op_id: ^op, input_offset: ^offset, accepted_bytes: @chunk}} =
             Sub.write(h, data(offset), op_id: op, expected_offset: offset)

    assert {:error, %Error{code: :invalid_spec}} =
             Sub.write(h, :binary.copy(<<0>>, @chunk), op_id: op, expected_offset: offset)

    assert {:error, %Error{code: :stdin_closed}} =
             Sub.write(h, "extra", op_id: fresh(), expected_offset: accepted)

    for _ <- 1..2 do
      assert {:ok,
              %{
                "stdin_close_requested" => true,
                "stdin_closed" => false,
                "accepted_input" => ^accepted_wire
              }} = Sub.close_stdin(h)
    end

    assert %Status{accepted_input: ^accepted, pid: ^pid, stdin_closed?: false} = status(h)
    File.write!(marker <> ".read-go", "", [:exclusive])

    for {op, offset} <- writes do
      assert {:ok,
              %WriteStatus{
                op_id: ^op,
                input_offset: ^offset,
                state: :written,
                accepted_bytes: @chunk,
                written_bytes: @chunk
              }} =
               Sub.await_write(h, op, 5000)
    end

    assert {:ok,
            %Result{
              id: ^id,
              incarnation: ^inc,
              root_exit: exit,
              termination_reason: :natural,
              cleanup: {:confirmed, scope},
              output_complete?: true
            } = final} = Sub.wait(h, timeout: 10_000)

    if match?({:win32, _}, :os.type()) do
      assert exit == {:windows_code, 42} and scope == :strong
    else
      assert exit == {:code, 42} and scope == :root
    end

    expected = IO.iodata_to_binary(Enum.map(writes, fn {_, offset} -> data(offset) end))

    for channel <- [:stdout, :stderr] do
      assert read_all(h, channel, 0, [], accepted) == expected
    end

    assert {:ok,
            %{
              "stdin_close_requested" => true,
              "stdin_closed" => true,
              "accepted_input" => ^accepted_wire
            }} = Sub.close_stdin(h)

    assert %Status{
             pid: ^pid,
             attachment_epoch: 2,
             final: ^final,
             accepted_input: ^accepted,
             written_input: ^accepted,
             stdin_closed?: true,
             stdin_close_requested?: true,
             control_request: :none
           } = status(h)

    assert File.read!(marker) == "#{pid} #{hex(id)}\n"
    assert :ok = Sub.forget(h)

    IO.inspect(
      Map.merge(facts(anchor, writes, vm, pid, root), %{
        original_vm_pid: original_vm_pid,
        epoch: 2,
        accepted_input: accepted,
        written_before_release: written,
        written_input: accepted,
        stdout_bytes: accepted,
        stderr_bytes: accepted,
        each_stream_sha256: hash(expected),
        root_exit: exit,
        cleanup: scope,
        final_elapsed_ms: final.elapsed_ms
      }),
      label: "CLOSE recovered"
    )
  end

  defp fill(h, writes) do
    offset = length(writes) * @chunk
    assert length(writes) < @max_chunks, "fixture could not fill the stdin pipe within bound"
    op = fresh()

    assert {:ok, %WriteReceipt{op_id: ^op, input_offset: ^offset, accepted_bytes: @chunk}} =
             Sub.write(h, data(offset), op_id: op, expected_offset: offset)

    writes = writes ++ [{op, offset}]

    case Sub.await_write(h, op, 300) do
      {:ok, %WriteStatus{state: :written}} ->
        fill(h, writes)

      {:error, %Error{code: :timeout}} ->
        assert {:ok, %WriteStatus{state: :accepted}} = Sub.write_status(h, op)
        writes

      other ->
        flunk("unexpected write result: #{inspect(other)}")
    end
  end

  defp queued_reply(conn) do
    deadline = System.monotonic_time(:millisecond) + 2500

    await(
      fn ->
        case matching_reply(self(), conn.request, conn.epoch, conn.port) do
          nil -> false
          reply -> {:ok, reply}
        end
      end,
      deadline
    )
  end

  defp matching_reply(worker, request, epoch, port) do
    {:messages, messages} = Process.info(worker, :messages)

    # Inspect the first queued data frame, without consuming or rearming it.
    # In particular, do not wait for a reply behind an unsolicited event on
    # an active-once socket, or skip a preceding frame on a relay port.
    bytes =
      Enum.find_value(messages, fn
        {^port, {:data, bytes}} when is_port(port) -> bytes
        {:tcp, ^port, bytes} -> bytes
        _ -> nil
      end)

    if is_binary(bytes) do
      case Wire.decode(bytes) do
        {:ok, %{kind: :reply, request: ^request, epoch: ^epoch} = frame} -> {frame, bytes}
        {:ok, %{kind: :event, request: 0, epoch: ^epoch}} -> :event
        other -> flunk("unexpected frame before CLOSE reply: #{inspect(other)}")
      end
    end
  end

  defp await_marker(path, expected) do
    await(
      fn ->
        case File.read(path) do
          {:ok, ^expected} -> {:ok, :ok}
          _ -> false
        end
      end,
      System.monotonic_time(:millisecond) + 5000
    )
  end

  defp await(fun, deadline) do
    case fun.() do
      {:ok, value} ->
        value

      false ->
        assert System.monotonic_time(:millisecond) < deadline, "native witness timed out"
        Process.sleep(10)
        await(fun, deadline)
    end
  end

  defp read_all(h, channel, cursor, acc, limit) do
    assert {:ok, %ReadResult{gap: nil, data: data, next_cursor: next, eof?: eof}} =
             Sub.read(h, channel, cursor, max_bytes: @chunk, timeout: 5000)

    assert next == cursor + byte_size(data) and next <= limit

    if eof do
      assert next == limit
      IO.iodata_to_binary(Enum.reverse([data | acc]))
    else
      assert next > cursor
      read_all(h, channel, next, [data | acc], limit)
    end
  end

  defp identity(pid) do
    assert {:ok, helper} = Transport.artifact()

    assert {:ok, raw} =
             Sub.NativeCommand.run(helper, ["vm-identity", Integer.to_string(pid)], 5000)

    String.trim(raw)
  end

  defp facts(anchor, writes, vm, pid, root) do
    %{
      vm_pid: System.pid(),
      vm_identity_sha256: hash(vm),
      root_pid: pid,
      root_identity_sha256: hash(root),
      namespace: hex(anchor.handle.namespace),
      session: hex(anchor.handle.id),
      incarnation: hex(anchor.handle.incarnation),
      start_operation: hex(anchor.operation_id),
      artifact: anchor.artifact,
      writes: Enum.map(writes, fn {op, offset} -> {hex(op), offset} end)
    }
  end

  defp hash(bytes), do: hex(:crypto.hash(:sha256, bytes))

  defp status(h) do
    assert {:ok, %Status{} = value} = Sub.status(h)
    value
  end

  # Test-owned private files only. No credentials or raw START spec saved.
  defp save(dir, name, term),
    do: File.write!(Path.join(dir, name), :erlang.term_to_binary(term), [:exclusive])

  defp load(dir, name), do: :erlang.binary_to_term(File.read!(Path.join(dir, name)))
  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
  defp data(offset), do: :binary.copy(<<div(offset, @chunk) + 1, 255, 13, 10>>, div(@chunk, 4))
end
