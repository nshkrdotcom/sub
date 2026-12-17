defmodule Sub do
  @moduledoc """
  Binary-safe subprocess sessions with native process ownership.

  Ordinary sessions are tied to the VM. Recovery is opt-in and requires a private
  local state directory. Handles identify sessions, not operating-system control
  capabilities. Read and acknowledge captured channels independently.
  """
  import Kernel, except: [spawn: 3]

  use Boundary,
    type: :strict,
    deps: [Sub.NativeCommand],
    exports: [
      Contract.Handle,
      Contract.SpawnSpec,
      Contract.Capabilities,
      Contract.Error,
      Contract.Event,
      Contract.Result,
      Contract.Cursor,
      Contract.Transport,
      Contract.ReadResult,
      Contract.WriteReceipt,
      Contract.WriteStatus,
      Contract.Status,
      Contract.RecoveryEntry,
      Contract.RecoveryReport,
      Contract.Stats
    ]

  alias Sub.Contract.{
    Capabilities,
    Error,
    Handle,
    ReadResult,
    Result,
    Status,
    WriteReceipt,
    WriteStatus,
    Stats,
    RecoveryEntry,
    RecoveryReport
  }

  alias Sub.Runtime
  @type handle :: Handle.t()
  @type error :: Error.t()
  @type channel :: :stdout | :stderr | :terminal
  @type session_id :: <<_::128>>
  @type op_id :: <<_::128>>
  @type lifetime :: :terminate_on_vm_exit | :recover
  @type containment :: :root | :group | :strong
  @type transport :: :port | :nif | :auto
  @type scope :: :root | :containment
  @type cursor :: non_neg_integer()
  @type outcome(t) :: {:ok, t} | {:error, error()}
  @doc "Probe the installed native executable and its capabilities."
  @spec capabilities(keyword()) :: outcome(Capabilities.t())
  def capabilities(opts \\ []), do: Runtime.capabilities(opts)
  @doc "Launch an executable with an argument vector, without an implicit shell."
  @spec spawn(binary(), [binary()], keyword()) :: outcome(handle())
  def spawn(executable, args, opts \\ []), do: Runtime.spawn(executable, args, opts)
  @doc "Resolve a session identity in the local runtime or configured recovery namespace."
  @spec lookup(session_id()) :: outcome(handle())
  def lookup(id), do: Runtime.lookup(id)
  @doc "List bounded local and recoverable session observations."
  @spec list(keyword()) :: outcome([RecoveryEntry.t()])
  def list(opts \\ []), do: Runtime.list(opts)
  @doc "Observe native lifecycle, stream cursors and attachment."
  @spec status(handle()) :: outcome(Status.t())
  def status(handle), do: Runtime.call(handle, :status)
  @doc "Return the observed diagnostic root PID; not a control capability."
  @spec os_pid(handle()) :: outcome(non_neg_integer())
  def os_pid(handle) do
    with {:ok, %Status{pid: pid}} <- status(handle) do
      if is_integer(pid), do: {:ok, pid}, else: {:error, Error.new(:not_found, :request)}
    end
  end

  @doc "Attach to an existing incarnation; explicit takeover fences another controller."
  @spec attach(handle(), keyword()) :: outcome(Status.t())
  def attach(handle, opts \\ []), do: Runtime.attach(handle, opts)

  @doc """
  Detach the current owner without implicitly cancelling the process.

  For recoverable sessions the local relay is closed. The guardian observes
  that closure asynchronously; a subsequent local non-takeover reconnect
  briefly retries a busy attachment within its deadline. Another controller
  is never displaced without explicit takeover authorization.
  """
  @spec detach(handle()) :: :ok | {:error, error()}
  def detach(handle), do: Runtime.call(handle, :detach)
  @doc "Submit bounded binary stdin bytes; a receipt means acceptance, not consumption."
  @spec write(handle(), binary(), keyword()) :: outcome(WriteReceipt.t())
  def write(handle, bytes, opts \\ []), do: invoke(handle, {:write, bytes, opts}, opts)
  @doc "Reconcile an input operation ID without sending bytes again."
  @spec write_status(handle(), op_id()) :: outcome(WriteStatus.t())
  def write_status(handle, id), do: Runtime.call(handle, {:op_status, id})
  @doc "Wait for kernel write completion, a partial write or a typed failure."
  @spec await_write(handle(), op_id(), timeout()) :: outcome(WriteStatus.t())
  def await_write(handle, id, timeout),
    do: wait_request(handle, {:await_write, id}, timeout, :write)

  @doc "Queue an ordered stdin close barrier after accepted writes."
  @spec close_stdin(handle(), keyword()) :: outcome(map())
  def close_stdin(handle, opts \\ []), do: invoke(handle, {:close_stdin, opts}, opts)
  @doc "Demand the next bounded bytes, a gap, or EOF at a channel cursor."
  @spec read(handle(), channel(), cursor(), keyword()) :: outcome(ReadResult.t())
  def read(handle, channel, cursor, opts \\ []) do
    wait_request(
      handle,
      {:read, channel, cursor, Keyword.get(opts, :max_bytes, 65_536)},
      Keyword.get(opts, :timeout, 5000),
      :read
    )
  end

  @doc "Acknowledge a delivered contiguous cursor. Durable ACK precedes reclaim."
  @spec ack(handle(), channel(), cursor()) :: :ok | {:error, error()}
  def ack(handle, channel, cursor), do: Runtime.call(handle, {:ack, channel, cursor})
  @doc "Demand-driven enumerable of read results. ACK is explicit unless `ack: :on_next`."
  @spec stream(handle(), channel(), keyword()) :: Enumerable.t()
  def stream(handle, channel, opts \\ []) do
    Stream.resource(
      fn -> {:next, Keyword.get(opts, :cursor, 0), nil} end,
      fn
        :done ->
          {:halt, :done}

        {:next, cursor, previous} ->
          ack_result =
            if previous && Keyword.get(opts, :ack) == :on_next,
              do: ack(handle, channel, previous),
              else: :ok

          case ack_result do
            :ok ->
              case read(handle, channel, cursor, opts) do
                {:ok, %ReadResult{eof?: true} = r} -> {[r], :done}
                {:ok, %ReadResult{next_cursor: next} = r} -> {[r], {:next, next, next}}
                {:error, _} = error -> {[error], :done}
              end

            {:error, _} = error ->
              {[error], :done}
          end
      end,
      fn _ -> :ok end
    )
  end

  @doc "Subscribe to bounded lifecycle snapshots and coalesced notifications."
  @spec monitor(handle()) :: outcome(reference())
  def monitor(handle), do: Runtime.call(handle, :monitor)
  @doc "Acknowledge the outstanding lifecycle event."
  @spec ack_monitor(reference(), non_neg_integer()) :: :ok | {:error, error()}
  def ack_monitor(ref, sequence), do: Runtime.monitor_call(ref, {:ack_monitor, ref, sequence})
  @doc "Cancel a lifecycle monitor; already delivered messages remain in the mailbox."
  @spec demonitor(reference()) :: :ok | {:error, error()}
  def demonitor(ref), do: Runtime.monitor_call(ref, {:demonitor, ref})
  @doc "Wait for root exit or immutable final result. A local timeout does not cancel."
  @spec wait(handle(), keyword()) :: outcome(Result.t() | Result.exit_status())
  def wait(handle, opts \\ []) do
    scope = Keyword.get(opts, :scope, :final)

    if scope in [:root, :final],
      do: wait_request(handle, {:wait, scope}, Keyword.get(opts, :timeout, 5000), :wait),
      else: {:error, Error.new(:invalid_spec, :wait)}
  end

  @doc "Request the supported graceful interrupt primitive."
  @spec interrupt(handle(), keyword()) :: outcome(map())
  def interrupt(handle, opts \\ []), do: invoke(handle, {:control, :interrupt, opts}, opts)
  @doc "Request cooperative termination; never silently substitute force."
  @spec terminate(handle(), keyword()) :: outcome(map())
  def terminate(handle, opts \\ []), do: invoke(handle, {:control, :terminate, opts}, opts)
  @doc "Request forceful termination of the selected scope."
  @spec kill(handle(), keyword()) :: outcome(map())
  def kill(handle, opts \\ []), do: invoke(handle, {:control, :kill, opts}, opts)
  @doc "Request native monotonic cancellation escalation."
  @spec cancel(handle(), keyword()) :: outcome(map())
  def cancel(handle, opts \\ []), do: invoke(handle, {:control, :cancel, opts}, opts)
  @doc "Change the native terminal dimensions."
  @spec resize(handle(), pos_integer(), pos_integer()) :: :ok | {:error, error()}
  def resize(handle, rows, cols), do: Runtime.call(handle, {:resize, rows, cols})
  @doc "Sample available native accounting fields."
  @spec stats(handle()) :: outcome(Stats.t())
  def stats(handle), do: Runtime.call(handle, :stats)
  @doc "Release verified terminal state; never discard a live or unresolved session."
  @spec forget(handle()) :: :ok | {:error, error()}
  def forget(handle), do: Runtime.call(handle, :forget)

  @doc "Reconcile and attach to native recovery records without launching a child; `read_only: true` inspects without attachment or expiry reclamation."
  @spec recover(keyword()) :: outcome(RecoveryReport.t())
  def recover(opts \\ []), do: Runtime.recover(opts)

  @doc """
  Read both captured streams and await finalization with a bounded collection budget.

  Stdin defaults to closed. Use `spawn/3` for interactive input. The collection
  limit is shared by stdout and stderr (16 MiB by default). An exact-limit result
  can succeed; additional output requests cancellation and returns `:quota_exceeded`.
  A collection timeout does not cancel unless `cancel_on_timeout: true` is set.
  Errors after spawn include the handle and partial output in the error's `detail` field.
  A failed ACK can leave some returned bytes unacknowledged; reconcile the native
  cursor before resuming consumption. A nonzero child exit is a result, not an API error.
  """
  @spec run(binary(), [binary()], keyword()) :: {:ok, Result.t(), map()} | {:error, error()}
  def run(executable, args, opts \\ []) do
    {run_opts, spawn_opts} =
      Keyword.split(opts, [:collection_bytes, :cancel_on_timeout, :timeout])

    budget = Keyword.get(run_opts, :collection_bytes, 16 * 1024 * 1024)
    timeout = Keyword.get(run_opts, :timeout, 30_000)

    if is_integer(budget) and budget > 0 and budget <= 64 * 1024 * 1024 and
         valid_timeout?(timeout) and is_boolean(Keyword.get(run_opts, :cancel_on_timeout, false)) and
         Keyword.get(spawn_opts, :io, :pipes) == :pipes do
      with {:ok, h} <- spawn(executable, args, Keyword.put_new(spawn_opts, :stdin, :closed)) do
        channels =
          Enum.filter([:stdout, :stderr], &(Keyword.get(spawn_opts, &1, :capture) == :capture))

        states = Map.new(channels, &{&1, {0, []}})
        d = deadline(timeout)

        case collect(h, states, %{}, 0, budget, d) do
          {:ok, output} ->
            case wait(h, timeout: remaining(d)) do
              {:ok, final} -> {:ok, final, Map.merge(%{stdout: <<>>, stderr: <<>>}, output)}
              {:error, e} -> run_error(h, e, output, run_opts)
            end

          {:error, e, output} ->
            run_error(h, e, output, run_opts)
        end
      end
    else
      {:error, Error.new(:invalid_spec, :run)}
    end
  end

  defp collect(_h, states, out, _, _, _) when map_size(states) == 0, do: {:ok, out}

  defp collect(h, states, out, count, budget, d) do
    if remaining(d) == 0 do
      {:error, Error.new(:timeout, :run, :reconcile), partial(states, out)}
    else
      result =
        Enum.reduce_while(states, {:ok, states, out, count, false}, fn {channel, {cursor, chunks}},
                                                                       {:ok, current, finished, n,
                                                                        progress} ->
          # At the exact budget, probe one byte to distinguish EOF from overflow.
          # Never discard an entire delivered frame merely because it crossed the limit.
          credit = max(1, min(65_536, budget - n))

          case Runtime.call(
                 h,
                 {:read_once, channel, cursor, credit},
                 min(5000, finite_remaining(d))
               ) do
            {:ok, %ReadResult{eof?: true}} ->
              {:cont,
               {:ok, Map.delete(current, channel),
                Map.put(finished, channel, IO.iodata_to_binary(Enum.reverse(chunks))), n, true}}

            {:ok, %ReadResult{gap: gap}} when not is_nil(gap) ->
              {:halt, {:error, Error.new(:output_gap, :run), partial(current, finished)}}

            {:ok, %ReadResult{data: data, next_cursor: next}} ->
              if n + byte_size(data) > budget do
                {:halt, {:error, Error.new(:quota_exceeded, :run), partial(current, finished)}}
              else
                # Keep the bytes even when ACK's outcome is uncertain. The
                # durable cursor may have advanced before the reply was lost.
                updated = Map.put(current, channel, {next, [data | chunks]})

                case collection_ack(h, channel, next, d) do
                  :ok ->
                    {:cont, {:ok, updated, finished, n + byte_size(data), true}}

                  {:error, e} ->
                    {:halt, {:error, e, partial(updated, finished)}}
                end
              end

            {:error, %Error{code: :busy, retry: :safe}} ->
              {:cont, {:ok, current, finished, n, progress}}

            {:error, e} ->
              {:halt, {:error, e, partial(current, finished)}}
          end
        end)

      case result do
        {:ok, current, finished, n, progress} ->
          unless progress, do: poll_delay(d)
          collect(h, current, finished, n, budget, d)

        error ->
          error
      end
    end
  end

  defp collection_ack(h, channel, cursor, d) do
    if remaining(d) == 0,
      do: {:error, Error.new(:timeout, :run, :reconcile)},
      else: Runtime.call(h, {:ack, channel, cursor}, min(5000, finite_remaining(d)))
  end

  defp partial(states, out),
    do:
      Enum.reduce(states, out, fn {ch, {_cursor, chunks}}, acc ->
        Map.put(acc, ch, IO.iodata_to_binary(Enum.reverse(chunks)))
      end)

  defp run_error(h, e, out, opts) do
    if e.code == :quota_exceeded or
         (e.code == :timeout and Keyword.get(opts, :cancel_on_timeout, false)) do
      cancel(h)
    end

    {:error, %{e | session_id: h.id, detail: Map.merge(e.detail, %{handle: h, output: out})}}
  end

  defp invoke(h, op, opts) do
    with {:ok, t} <- Runtime.timeout(opts), do: Runtime.call(h, op, t)
  end

  defp wait_request(handle, operation, timeout, stage) do
    retry(timeout, stage, fn remaining ->
      case Runtime.call(handle, operation, remaining) do
        {:error, %Error{code: :busy, retry: :safe}} -> :pending
        {:error, %Error{code: :timeout, stage: :request}} -> :pending
        result -> result
      end
    end)
  end

  defp retry(t, stage, fun) do
    if valid_timeout?(t),
      do: retry_until(deadline(t), stage, fun),
      else: {:error, Error.new(:invalid_spec, stage)}
  end

  defp retry_until(d, stage, fun) do
    if remaining(d) == 0 do
      {:error, Error.new(:timeout, stage, :reconcile)}
    else
      case fun.(min(5000, finite_remaining(d))) do
        :pending ->
          poll_delay(d)
          retry_until(d, stage, fun)

        result ->
          result
      end
    end
  end

  defp valid_timeout?(:infinity), do: true
  defp valid_timeout?(t), do: is_integer(t) and t >= 0
  defp deadline(:infinity), do: :infinity
  defp deadline(t), do: System.monotonic_time(:millisecond) + t
  defp remaining(:infinity), do: :infinity
  defp remaining(d), do: max(d - System.monotonic_time(:millisecond), 0)
  defp finite_remaining(:infinity), do: 5000
  defp finite_remaining(d), do: max(remaining(d), 1)

  defp poll_delay(d) do
    receive do
    after
      min(10, finite_remaining(d)) -> :ok
    end
  end
end
