defmodule Sub.Runtime.Run do
  @moduledoc false
  alias Sub.{Core, Runtime}
  alias SubCore.Contract.{Error, Result}
  @block 65_536
  @cleanup 15_000

  def run(exe, args, opts) do
    start = now()

    with {:ok, spec, input, cap, timeout} <- Core.run_options(opts),
         {:ok, at} <- original_end(timeout, start, 60_000) do
      coordinate(exe, args, spec, input, cap, {start, at}, :capture) |> await()
    end
  end

  def run_remote(client, namespace, profile, args, opts) do
    start = now()

    with {:ok, spec, input, cap, timeout} <- Core.run_options(opts),
         {:ok, at} <- original_end(timeout, start, 60_000) do
      coordinate(
        {:remote, client, namespace, profile},
        args,
        spec,
        input,
        cap,
        {start, at},
        :capture
      )
      |> await()
    end
  end

  def reduce(command, acc, fun, opts) do
    with {:ok, worker} <- start(command, opts, fun, acc), do: await(worker)
  end

  defp start([exe | args], opts, fun, acc) when is_binary(exe) and exe != "" and is_list(args) do
    start = now()

    with {:ok, spec, input, cap, timeout} <- Core.reduce_options(opts),
         {:ok, at} <- original_end(timeout, start, 86_400_000),
         true <- is_function(fun, 2) and not is_nil(Enumerable.impl_for(input)),
         true <- String.valid?(exe) and not String.contains?(exe, <<0>>),
         path when is_binary(path) <- resolve(exe) do
      {:ok, coordinate(path, args, spec, input, cap, {start, at}, {fun, acc})}
    else
      {:error, _} = error -> error
      nil -> {:error, Error.new(:not_found, :spawn)}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  defp start(_, _, _, _), do: {:error, Error.new(:invalid_spec, :validation)}

  defp original_end({:deadline, at}, entered, maximum) do
    cond do
      at <= entered -> {:error, Error.new(:timeout, :run, :safe)}
      at > entered + maximum -> {:error, Error.new(:invalid_spec, :validation)}
      true -> {:ok, at}
    end
  end

  defp original_end(timeout, entered, _), do: {:ok, entered + timeout}

  defp resolve(exe) do
    if String.contains?(exe, ["/", "\\", ":"]), do: exe, else: System.find_executable(exe)
  end

  def stream!(command, opts) do
    used = :atomics.new(1, [])
    fn acc, reducer -> demand(acc, reducer, {:new, used, command, opts}) end
  end

  # Even suspension before the first chunk is observable (for example in zip).
  # Tie acquisition to demand, and keep the reader's ACK behind the next demand.
  defp demand({:halt, acc}, _, {:new, _, _, _}), do: {:halted, acc}

  defp demand(_, _, {:live, caller, _, _, _}) when caller != self(),
    do: raise(ArgumentError, "resume the command stream in its original process")

  defp demand({:suspend, acc}, reducer, state),
    do: {:suspended, acc, &demand(&1, reducer, state)}

  defp demand({:cont, acc}, reducer, {:new, used, command, opts}) do
    if :atomics.exchange(used, 1, 1) != 0,
      do: raise(ArgumentError, "command stream already consumed")

    tag = make_ref()
    caller = self()

    deliver = fn data, _ ->
      send(caller, {tag, self(), data})

      receive do
        {^tag, :next} -> {:cont, nil}
        {^tag, :halt} -> {:halt, nil}
      end
    end

    case start(command, opts, deliver, nil) do
      {:ok, worker} -> next(worker, tag, acc, reducer)
      {:error, error} -> raise error
    end
  end

  defp demand({:cont, acc}, reducer, {:live, _, worker, tag, reader}) do
    send(reader, {tag, :next})
    next(worker, tag, acc, reducer)
  end

  defp demand({:halt, acc}, _, state) do
    case halt(state) do
      {:error, %Error{code: :consumer_halted, detail: %{result: _}}} -> :ok
      result -> finish_stream(result)
    end

    {:halted, acc}
  end

  defp halt({:live, _, worker, tag, reader}) do
    send(reader, {tag, :halt})
    await(worker)
  end

  defp next({pid, ref} = worker, tag, acc, reducer) do
    receive do
      {^tag, reader, data} ->
        state = {:live, self(), worker, tag, reader}

        step =
          try do
            reducer.(data, acc)
          catch
            kind, reason ->
              halt(state)
              :erlang.raise(kind, reason, __STACKTRACE__)
          end

        demand(step, reducer, state)

      {^pid, result} ->
        Process.demonitor(ref, [:flush])
        finish_stream(result)
        {:done, acc}

      {:DOWN, ^ref, :process, ^pid, _} ->
        raise Error.new(:worker_failed, :run, :reconcile)
    end
  end

  defp finish_stream({:error, error}), do: raise(error)

  defp finish_stream({:ok, %{result: %{root_exit: exit}}})
       when exit in [{:code, 0}, {:windows_code, 0}], do: :ok

  defp finish_stream({:ok, output}),
    do: raise(Error.new(:nonzero_exit, :run, :never, Map.take(output, [:result, :stderr])))

  defp coordinate(exe, args, spec, input, cap, timing, sink) do
    caller = self()
    clock = collection_clock()

    spawn_monitor(fn ->
      Process.flag(:trap_exit, true)
      monitor = Process.monitor(caller)
      result = execute(exe, args, spec, input, cap, timing, monitor, sink, clock)
      send(caller, {self(), result})
    end)
  end

  defp await({pid, ref}) do
    receive do
      {^pid, result} ->
        Process.demonitor(ref, [:flush])
        result

      {:DOWN, ^ref, :process, ^pid, _} ->
        {:error, Error.new(:worker_failed, :run, :reconcile)}
    end
  end

  defp execute(exe, args, spec, input, cap, {started, deadline}, monitor, sink, clock) do
    left = deadline - now()

    opts =
      [
        owner_death: :terminate,
        timeout: min(left, 60_000),
        deadline_ms: left,
        output: %{bytes: 4 * @block, overflow: :block, retention_ms: 60_000}
      ] ++ spec

    with true <- left > 0,
         {:ok, h} <- acquire(exe, args, opts, min(deadline, now() + 60_000)) do
      acquired = now()
      progress = :ets.new(:run_progress, [:set, :public])
      owner = self()

      readers =
        for role <- [:stdout, :stderr], into: %{} do
          consumer = if role == :stdout, do: sink, else: :capture
          pid = transfer(h, progress, role, fn io -> read(owner, io, 0, deadline, consumer) end)
          {pid, role}
        end

      capture = sink == :capture

      writer =
        transfer(h, progress, :stdin, fn io ->
          advance(io, :source, 0)
          produce(io, input, deadline, capture)
        end)

      state = %{
        h: h,
        started: started,
        acquired: acquired,
        progress: progress,
        monitor: monitor,
        deadline: deadline,
        error: nil,
        left: cap,
        reducing: sink != :capture,
        stdout: {[], [], 0},
        stderr: {[], [], 0},
        workers: Map.put(readers, writer, :stdin)
      }

      collect(state, clock.(deadline))
    else
      false -> {:error, Error.new(:timeout, :run)}
      error -> error
    end
  end

  defp acquire({:remote, client, namespace, profile}, args, opts, deadline),
    do: Runtime.remote_spawn_until(client, namespace, profile, args, opts, deadline)

  defp acquire(exe, args, opts, deadline), do: Runtime.spawn_until(exe, args, opts, deadline)

  # One row per stream, owned by the coordinator. A worker can finish before
  # its EXIT is collected, or while another worker is reporting a timeout.
  defp transfer(h, table, role, fun) do
    at = now()
    :ets.insert(table, {role, :starting, 0, at, at, :running})

    worker(fn ->
      result = fun.({h, table, role})

      status =
        case result do
          :ok -> :completed
          {:error, e} -> {:error, e.code}
        end

      :ets.update_element(table, role, {6, {status, now()}})
      result
    end)
  end

  defp advance({h, table, role}, operation, offset) do
    at = now()
    :proc_lib.set_label({:sub, h.id, role, offset, at})
    :ets.insert(table, {role, operation, offset, at, at, :running})
  end

  defp phase({_, table, role}, operation) do
    :ets.update_element(table, role, [{2, operation}, {5, now()}])
  end

  defp worker(fun) do
    spawn_link(fn ->
      case fun.() do
        :ok -> :ok
        {:error, %Error{} = error} -> exit({:run_error, error})
      end
    end)
  end

  defp produce(io, bytes, deadline, true) do
    with {:ok, _} <- write(io, bytes, 0, deadline), do: close(io, deadline)
  end

  defp produce(io, source, deadline, false) do
    result =
      Enum.reduce_while(source, {:ok, 0}, fn
        bytes, {:ok, offset} when is_binary(bytes) ->
          case write(io, bytes, offset, deadline) do
            {:ok, _} = ok -> {:cont, ok}
            error -> {:halt, error}
          end

        _, _ ->
          {:halt, {:error, Error.new(:invalid_input, :write)}}
      end)

    with {:ok, _} <- result, do: close(io, deadline)
  catch
    _, _ -> {:error, Error.new(:source_failed, :write)}
  end

  defp close(io, deadline) do
    with {:ok, _} <- call(io, {:close_stdin, []}, deadline), do: :ok
  end

  defp write(_, <<>>, offset, _), do: {:ok, offset}

  defp write({h, _, _} = io, input, offset, deadline) do
    size = min(byte_size(input), @block)
    <<chunk::binary-size(^size), rest::binary>> = input
    op = :crypto.strong_rand_bytes(16)

    with {:ok, receipt} <-
           call(io, {:write, chunk, [op_id: op, expected_offset: offset]}, deadline),
         :ok <- delivered(io, receipt, deadline) do
      advance(io, :source, offset + size)
      write(io, rest, offset + size, deadline)
    else
      {:error, e} -> {:error, %{e | operation_id: op, session_id: h.id}}
    end
  end

  defp delivered(_, %{state: :written}, _), do: :ok

  defp delivered(io, %{state: :accepted, op_id: op}, deadline) do
    with {:ok, status} <- call(io, {:await_write, op}, deadline),
         do: delivered(io, status, deadline)
  end

  defp delivered(_, %{state: :unknown}, _),
    do: {:error, Error.new(:outcome_unknown, :write, :reconcile)}

  defp delivered(_, _, _), do: {:error, Error.new(:stdin_closed, :write)}

  # No next read until the coordinator has charged this chunk and ACK has returned.
  defp read(owner, {h, _, ch} = io, cursor, deadline, sink) do
    advance(io, :read, cursor)

    case call(h, {:read, ch, cursor, @block}, deadline) do
      {:ok, %{eof?: true}} ->
        if sink != :capture, do: send(owner, {:reduced, self(), elem(sink, 1)})
        :ok

      {:ok, %{gap: nil, data: data, next_cursor: next}} ->
        phase(io, if(sink == :capture, do: :capture, else: :reducer))

        with {:ok, sink, deadline} <- consume(sink, owner, data, deadline),
             :ok <- call(io, {:ack, ch, next}, deadline),
             do: read(owner, io, next, deadline, sink)

      {:ok, _} ->
        {:error, Error.new(:output_gap, :read)}

      error ->
        error
    end
  end

  defp consume(:capture, owner, data, _) do
    send(owner, {:chunk, self(), data})

    receive do
      {:accepted, deadline} -> {:ok, :capture, deadline}
    end
  end

  defp consume({fun, acc}, _, data, deadline) do
    case fun.(data, acc) do
      {:cont, next} -> {:ok, {fun, next}, deadline}
      {:halt, partial} -> {:error, Error.new(:consumer_halted, :read, :never, %{stdout: partial})}
      _ -> {:error, Error.new(:sink_failed, :read)}
    end
  catch
    _, _ -> {:error, Error.new(:sink_failed, :read)}
  end

  defp call({h, _, _} = io, op, deadline) do
    phase(io, elem(op, 0))
    call(h, op, deadline)
  end

  defp call(h, op, deadline) do
    case deadline - now() do
      ms when ms > 0 -> Runtime.call(h, op, {:deadline, deadline})
      _ -> {:error, Error.new(:timeout, :run, :reconcile)}
    end
  end

  defp collect(s, at \\ now())
  defp collect(%{workers: workers} = s, _) when map_size(workers) == 0, do: finish(s)

  defp collect(s, at) do
    monitor = s.monitor
    left = s.deadline - at

    if left <= 0 do
      expire(s)
    else
      receive do
        {:reduced, pid, value} when :erlang.map_get(pid, s.workers) == :stdout ->
          collect(%{s | stdout: {:reduced, value}})

        {:chunk, pid, data} when is_map_key(s.workers, pid) ->
          next = charge(s, s.workers[pid], data)
          send(pid, {:accepted, next.deadline})
          collect(next)

        {:DOWN, ^monitor, :process, _, _} ->
          collect(fail(s, Error.new(:cancelled, :run)))

        {:EXIT, pid, reason} when is_map_key(s.workers, pid) ->
          {role, workers} = Map.pop!(s.workers, pid)
          s = %{s | workers: workers}

          case reason do
            :normal -> collect(s)
            {:run_error, e} -> collect(fail(s, e, role))
            _ -> collect(fail(s, Error.new(:worker_failed, :run), role))
          end
      after
        left -> expire(s)
      end
    end
  end

  defp charge(%{error: %Error{}} = s, _, _), do: s

  defp charge(s, _, data) when byte_size(data) > s.left,
    do: fail(s, Error.new(:output_limit, :run))

  defp charge(s, ch, data) do
    # Keep at most one partial block of small reads as iodata. Avoid
    # repeatedly copying the accumulated tail for byte-at-a-time producers.
    {blocks, pending, n} = s[ch]
    size = n + byte_size(data)

    buffer =
      cond do
        n == 0 and size >= @block ->
          {[data | blocks], [], 0}

        size >= @block ->
          block = IO.iodata_to_binary(Enum.reverse([data | pending]))
          {[block | blocks], [], 0}

        true ->
          {blocks, [data | pending], size}
      end

    Map.put(%{s | left: s.left - byte_size(data)}, ch, buffer)
  end

  defp expire(%{error: nil} = s), do: collect(fail(s, Error.new(:timeout, :run)))

  defp expire(s) do
    Enum.each(s.workers, fn {pid, _} -> Process.exit(pid, :kill) end)
    unresolved(s, Error.new(:cleanup_unconfirmed, :wait, :reconcile))
  end

  defp run_error(%Error{code: :timeout} = e, s, trigger) do
    rows = :ets.tab2list(s.progress)
    at = now()

    progress =
      for {role, operation, offset, since, entered, status} <- rows, into: %{} do
        {status, ended} = if status == :running, do: {:running, at}, else: status

        {role,
         %{
           operation: operation,
           offset: offset,
           idle_ms: at - since,
           operation_ms: ended - entered,
           status: status
         }}
      end

    detail =
      Map.merge(e.detail, %{
        trigger: trigger,
        setup_ms: s.acquired - s.started,
        elapsed_ms: at - s.started,
        progress: progress
      })

    %{e | session_id: s.h.id, detail: detail}
  end

  defp run_error(e, _, _), do: e

  defp fail(s, e, trigger \\ :coordinator)
  defp fail(%{error: %Error{}} = s, _, _), do: s

  defp fail(s, e, trigger) do
    deadline = now() + @cleanup
    e = run_error(e, s, trigger)

    for {pid, role} <- s.workers,
        role == :stdin or (s.reducing and role == :stdout),
        do: Process.exit(pid, :kill)

    # Stop admission has its own slot. Readers continue while the request runs.
    cancel =
      worker(fn ->
        with {:ok, _} <- call(s.h, {:control, :cancel, []}, deadline), do: :ok
      end)

    %{
      s
      | error: e,
        deadline: deadline,
        workers: Map.put(s.workers, cancel, :cancel),
        stdout: {[], [], 0},
        stderr: {[], [], 0}
    }
  end

  # Session.submit has a reply grace period. Bound the coordinator separately.
  defp bounded(s, op) do
    h = s.h
    deadline = s.deadline
    owner = self()

    {pid, child_ref} =
      spawn_monitor(fn ->
        bounded_observe(:submit, self(), op)
        send(owner, {self(), call(h, op, deadline)})
      end)

    bounded_observe(:before, pid, op)
    monitor = s.monitor

    try do
      receive do
        {^pid, result} ->
          result

        {:DOWN, ^child_ref, :process, ^pid, _} ->
          {:error, Error.new(:worker_failed, :run, :reconcile)}

        {:DOWN, ^monitor, :process, _, _} when is_nil(s.error) and op == {:wait, :final} ->
          {:error, Error.new(:cancelled, :run)}
      after
        max(0, deadline - now()) -> {:error, Error.new(:timeout, :run, :reconcile)}
      end
    after
      termination = Process.monitor(pid)
      Process.exit(pid, :kill)
      # A fresh monitor also covers the branch that consumed child_ref's DOWN.
      # Kill is untrappable; its exact DOWN orders all preceding child replies.
      receive do
        {:DOWN, ^termination, :process, ^pid, _} -> :ok
      end

      Process.demonitor(child_ref, [:flush])

      receive do
        {^pid, _} -> :ok
      after
        0 -> :ok
      end

      bounded_observe(:after, pid, op)
    end
  end

  if Application.compile_env(:sub, :run_cleanup_test_hook, false) do
    # Only the first collection sample is controllable. Startup, the workers
    # and cleanup keep their real clocks and the original ownership rules.
    defp collection_clock, do: Process.get({__MODULE__, :collection_clock}, fn _ -> now() end)

    defp bounded_observe(stage, helper, operation) do
      case :persistent_term.get({__MODULE__, :observer}, nil) do
        nil -> :ok
        observer -> observer.(stage, helper, operation)
      end
    end
  else
    defp collection_clock, do: fn _ -> now() end
    defp bounded_observe(_, _, _), do: :ok
  end

  defp finish(s) do
    case bounded(s, {:wait, :final}) do
      {:ok, %Result{cleanup: {:confirmed, _}} = result} ->
        # The command has settled. Release against the remaining cleanup budget.
        s = if s.error, do: s, else: %{s | deadline: now() + @cleanup}

        case bounded(s, :forget) do
          :ok -> outcome(s, result)
          {:error, e} -> unresolved(s, %{e | stage: :forget})
        end

      {:ok, _} ->
        unresolved(s, Error.new(:cleanup_unconfirmed, :wait))

      {:error, e} when is_nil(s.error) ->
        collect(fail(s, e, :wait))

      {:error, e} ->
        unresolved(s, e)
    end
  end

  defp outcome(
         %{reducing: true, error: %Error{stage: :write, code: code} = e},
         %Result{termination_reason: :natural} = result
       )
       when code in [:stdin_closed, :outcome_unknown] do
    detail = Map.merge(e.detail, %{input_error: code, result: result})
    {:error, %{e | code: :stdin_closed, detail: detail}}
  end

  defp outcome(%{reducing: true, error: %Error{} = e}, result),
    do: {:error, %{e | detail: Map.put(e.detail, :result, result)}}

  defp outcome(%{error: %Error{} = e}, _), do: {:error, e}

  defp outcome(s, %{termination_reason: :deadline} = result) do
    outcome(%{s | error: run_error(Error.new(:timeout, :run), s, :native)}, result)
  end

  defp outcome(_, %{output_complete?: false}), do: {:error, Error.new(:output_gap, :read)}

  defp outcome(%{stdout: {:reduced, acc}} = s, result),
    do: {:ok, %{result: result, stdout: acc, stderr: join(s.stderr)}}

  defp outcome(%{reducing: true}, _), do: {:error, Error.new(:sink_failed, :read)}

  defp outcome(s, result),
    do: {:ok, %{result: result, stdout: join(s.stdout), stderr: join(s.stderr)}}

  defp join({blocks, tail, _}), do: IO.iodata_to_binary(Enum.reverse(blocks, Enum.reverse(tail)))

  defp unresolved(s, e) do
    cause = s.error || e

    {:error,
     %{
       e
       | retry: :reconcile,
         session_id: s.h.id,
         operation_id: cause.operation_id,
         detail:
           Map.merge(
             Map.take(cause.detail, [:trigger, :progress, :elapsed_ms, :setup_ms]),
             %{handle: s.h, cause: cause.code, stage: e.stage}
           )
     }}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
