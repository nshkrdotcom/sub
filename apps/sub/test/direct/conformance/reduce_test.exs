defmodule Sub.ReduceTest do
  use ExUnit.Case, async: true
  alias Sub.TestFixture

  defp run(input, fun, opts \\ []) do
    opts = Keyword.merge([max_stderr_bytes: 300_000, timeout: 15_000], opts)
    Sub.reduce([TestFixture.path(), "run-copy"], 0, fun, [input: input] ++ opts)
  end

  defp count(data, n), do: {:cont, n + byte_size(data)}

  test "single traversal, oversized elements, stderr first, nonzero exit and retirement" do
    parent = self()

    input =
      Stream.map(["", "x", :binary.copy("a", 700_000)], fn x ->
        send(parent, :pull)
        x
      end)

    assert {:ok, %{stdout: 700_001, stderr: err, result: result}} = run(input, &count/2)
    assert err == :binary.copy(<<171>>, 300_000)
    assert result.root_exit in [{:code, 7}, {:windows_code, 7}]
    assert {:confirmed, _} = result.cleanup
    assert {:error, %{code: :not_found}} = Sub.lookup(result.id)
    for _ <- 1..3, do: assert_received(:pull)
    refute_received :pull
  end

  test "halt preserves the caller accumulator and confirmed result" do
    assert {:error,
            %{
              code: :consumer_halted,
              detail: %{stdout: :partial, result: %{cleanup: {:confirmed, _}}}
            }} =
             run(["some data"], fn _, _ -> {:halt, :partial} end)
  end

  test "invalid sources and options fail before launch" do
    for {source, opts} <- [
          {:bad, []},
          {[], [timeout: 0]},
          {[], [max_stderr_bytes: -1]},
          {[], [owner: self()]}
        ] do
      assert {:error, %{code: :invalid_spec}} = run(source, &count/2, opts)
    end
  end

  test "failure modes preserve their cause and original settlement" do
    data = Stream.cycle([:binary.copy("b", 65_536)])

    for {input, reducer, opts, expected} <- [
          {data, &count/2, [max_stderr_bytes: 299_999], :output_limit},
          {[nil], &count/2, [], :invalid_input},
          {Stream.map([1], fn _ -> raise "source" end), &count/2, [], :source_failed},
          {data, fn _, _ -> raise "sink" end, [], :sink_failed},
          {data, fn _, _ -> exit(:normal) end, [], :sink_failed},
          {data, fn _, _ -> {:halt, :done} end, [], :consumer_halted}
        ] do
      assert {:error, %{code: ^expected, detail: %{result: result}}} = run(input, reducer, opts)
      assert {:confirmed, _} = result.cleanup
      assert {:error, %{code: :not_found}} = Sub.lookup(result.id)
    end
  end

  test "blocked user code cannot hold the run deadline" do
    parent = self()

    block = fn role ->
      send(parent, {:blocked, role, self()})

      receive do
        :never -> :ok
      end
    end

    # The fixture writes before reading, so both workers can enter user code
    # independently. Advance the coordinator only when both are held.
    task =
      Task.async(fn ->
        caller = self()

        Process.put({Sub.Runtime.Run, :collection_clock}, fn %{deadline: deadline, h: handle} ->
          send(parent, {:collect, self(), handle.id})

          receive do
            :expire -> deadline
            {:DOWN, _, :process, ^caller, _} -> deadline
          end
        end)

        Sub.reduce([TestFixture.path(), "vm"], 0, fn _, _ -> block.(:stdout) end,
          input: Stream.map([1], fn _ -> block.(:stdin) end)
        )
      end)

    ref = task.ref

    {coordinator, id} =
      receive do
        {:collect, pid, id} -> {pid, id}
        {^ref, result} -> flunk("reduce returned before callback entry: #{inspect(result)}")
      end

    assert_receive {:blocked, :stdin, producer}, 15_000
    assert_receive {:blocked, :stdout, reader}, 15_000
    send(coordinator, :expire)

    assert {:error,
            %{
              code: :timeout,
              stage: :run,
              session_id: ^id,
              detail: %{
                trigger: :coordinator,
                progress: %{
                  stdin: %{operation: :source, offset: 0, status: :running},
                  stdout: %{operation: :reducer, offset: 0, status: :running},
                  stderr: %{offset: 0}
                },
                result: %{id: ^id, cleanup: {:confirmed, _}}
              }
            }} =
             Task.await(task, :infinity)

    refute Process.alive?(producer)
    refute Process.alive?(reader)
    assert {:error, %{code: :not_found}} = Sub.lookup(id)
  end

  test "a stopped reader propagates backpressure and a sibling still runs" do
    parent = self()

    started = System.monotonic_time(:millisecond)

    source =
      Stream.map(1..128, fn n ->
        if n == 128, do: send(parent, :exhausted)
        :binary.copy(<<n>>, 65_536)
      end)

    task =
      Task.async(fn ->
        Process.put({Sub.Runtime.Run, :collection_clock}, fn state ->
          send(parent, {:acquired, state.h.id, state.acquired - state.started, state.progress})
          System.monotonic_time(:millisecond)
        end)

        run(source, fn data, n ->
          if n == 0 do
            send(parent, {:held, self()})

            receive do
              :continue -> :ok
            end
          end

          count(data, n)
        end)
      end)

    # Acquisition and first output share the original five-second budget.
    ref = task.ref
    assert_receive {:acquired, id, setup_ms, progress}, 5000
    remaining = max(0, started + 5000 - System.monotonic_time(:millisecond))

    reader =
      receive do
        {:held, pid} -> pid
        {^ref, result} -> flunk("reduce ended before the first callback: #{inspect(result)}")
      after
        remaining ->
          rows =
            for {role, op, offset, _, _, status} <- :ets.tab2list(progress),
                do: {role, op, offset, status}

          flunk("no stdout callback, setup #{setup_ms}ms, streams #{inspect(rows)}")
      end

    held = System.monotonic_time(:millisecond)
    assert {:ok, handle} = Sub.lookup(id)
    assert {:ok, ref} = Sub.monitor(handle)

    # Observe an actually full retention window before exercising the sibling.
    SubTest.Signals.await_snapshot!(
      &Sub.ack_monitor/2,
      ref,
      id,
      &(&1.retained_bytes == 4 * 65_536)
    )

    full = System.monotonic_time(:millisecond)
    assert :ok = Sub.demonitor(ref)
    assert {:ok, %{stdout: 1}} = run(["s"], &count/2)
    refute_received :exhausted
    resumed = System.monotonic_time(:millisecond)
    send(reader, :continue)
    outcome = Task.await(task, :infinity)

    if TestFixture.evidence?() or match?({:error, _}, outcome) do
      IO.inspect(
        %{
          setup_ms: setup_ms,
          first_chunk_ms: held - started,
          fill_ms: full - held,
          sibling_ms: resumed - full,
          after_resume_ms: System.monotonic_time(:millisecond) - resumed
        },
        label: "Sub.reduce backpressure"
      )
    end

    assert {:ok, %{stdout: 8_388_608, result: result}} = outcome
    assert result.output_complete?
    assert {:confirmed, _} = result.cleanup
    assert_received :exhausted
  end

  test "caller loss terminates a stalled sink and its producer" do
    parent = self()

    source =
      Stream.map(Stream.cycle(["a"]), fn data ->
        send(parent, {:producer, self()})
        data
      end)

    caller =
      spawn(fn ->
        run(source, fn _, _ ->
          send(parent, {:sink, self()})

          receive do
            :never -> :ok
          end
        end)
      end)

    assert_receive {:producer, producer}, 5000
    assert_receive {:sink, sink}, 5000
    refs = Enum.map([producer, sink], &Process.monitor/1)
    Process.exit(caller, :kill)
    for ref <- refs, do: assert_receive({:DOWN, ^ref, :process, _, _}, 5000)
  end
end
