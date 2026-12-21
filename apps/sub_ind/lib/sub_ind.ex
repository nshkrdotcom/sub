defmodule SubInd do
  @moduledoc """
  Local custody across controller restarts. Configure trusted installations
  under :independent_namespaces. Persist the complete anchor before prepare.
  Treat raw START bytes as sensitive and never replay an uncertain START.
  """

  use Boundary,
    type: :strict,
    deps: [SubCore, SubCore.NativeCommand, SubCore.Artifact, SubCore.Slots, SubCore.Tickets],
    exports: [
      Contract.RecoveryAnchor,
      Contract.Handle,
      Contract.SpawnSpec,
      Contract.Capabilities,
      Contract.Status
    ]

  alias SubCore.Contract.{Error, ReadResult, Result, WriteReceipt, WriteStatus}
  alias SubInd.Contract.{RecoveryAnchor, Handle, Status}

  alias SubInd.{Core, Runtime}
  @type handle :: Handle.t()
  @type error :: Error.t()
  @type channel :: :stdout | :stderr
  @type session_id :: <<_::128>>
  @type op_id :: <<_::128>>
  @type scope :: :containment
  @type cursor :: non_neg_integer()
  @type outcome(t) :: {:ok, t} | {:error, error()}
  @type id :: <<_::128>>
  @doc "Plan a bounded reservation. Planning may advance the namespace fence."
  @spec plan(id(), binary(), [binary()], keyword()) ::
          {:ok, RecoveryAnchor.t(), binary()} | {:error, Error.t()}
  def plan(namespace, executable, args, opts) do
    with true <- unique?(opts),
         {:ok, %{path: path}} <- Runtime.binding_for(namespace, :current) do
      Runtime.plan_independent(
        path,
        executable,
        args,
        Keyword.drop(opts, [:operation_id, :claim_ms]),
        opts[:operation_id],
        Keyword.get(opts, :claim_ms, 10_000)
      )
    else
      false -> invalid()
      error -> error
    end
  end

  @doc "Prepare only after the anchor is durable."
  @spec prepare(RecoveryAnchor.t(), keyword()) :: outcome(RecoveryAnchor.t())
  def prepare(anchor, opts \\ []), do: Runtime.prepare_independent(anchor, opts)

  @doc "Acquire the initial attachment for START."
  @spec connect(RecoveryAnchor.t(), keyword()) :: outcome(Handle.t())
  def connect(anchor, opts \\ []), do: Runtime.connect_independent(anchor, opts)

  @doc "Submit the exact bytes returned by plan on the initial attachment."
  @spec start(Handle.t(), binary(), keyword()) :: outcome(Status.t())
  def start(handle, raw, opts \\ [])

  def start(%Handle{namespace: namespace} = h, raw, opts) do
    with {:ok, _} <- Runtime.binding_for(namespace, :current),
         do: Runtime.start_independent(h, raw, opts)
  end

  def start(_, _, _), do: invalid()

  @doc "Authenticate a takeover. Prior attachment rights expire. START is disabled."
  @spec reconnect(RecoveryAnchor.t(), keyword()) :: outcome(Handle.t())
  def reconnect(anchor, opts \\ []), do: Runtime.reconnect_independent(anchor, opts)

  @doc "Resolve the original startup operation without launching again."
  @spec reconcile_start(Handle.t(), keyword()) :: outcome(Status.t())
  def reconcile_start(handle, opts \\ []), do: Runtime.reconcile_start(handle, opts)

  @doc "Release the local attachment while leaving the native owner running."
  @spec disconnect(Handle.t()) :: :ok | {:error, Error.t()}
  def disconnect(handle), do: Runtime.disconnect_independent(handle)

  @doc "Read a single bounded redacted inventory snapshot."
  @spec list(id()) :: outcome(map())
  def list(namespace), do: Runtime.manage(namespace, :list)
  @doc "Read one session's record and lifetime evidence."
  @spec inspect(id(), id()) :: outcome(map())
  def inspect(namespace, session), do: Runtime.manage(namespace, {:inspect, session})
  @doc "Read capacity and turnover state without performing maintenance."
  @spec admission(id()) :: outcome(map())
  def admission(namespace), do: Runtime.manage(namespace, :admission)

  @doc "Finish only the inventory already fenced for deletion."
  @spec resume_maintenance(id(), id()) :: outcome(id())
  def resume_maintenance(namespace, incarnation),
    do: Runtime.manage(namespace, {:resume, incarnation})

  @doc "Retire an exactly identified, quiescent namespace generation."
  @spec retire_namespace(id(), id()) :: outcome(id())
  def retire_namespace(namespace, incarnation) do
    with {:ok, %{path: path}} <- Runtime.binding_for(namespace, :recover),
         do: Runtime.retire_independent_namespace(path, incarnation)
  end

  @doc "Audited local operator stop after loss of an anchor. Supply :operation_id and :reason."
  @spec reclaim(id(), id(), id(), keyword()) :: outcome(map())
  def reclaim(namespace, session, incarnation, opts) do
    if unique?(opts) and length(opts) == 2 and match?(<<_::128>>, opts[:operation_id]) and
         match?(<<_::128>>, session) and is_binary(opts[:reason]) do
      op = opts[:operation_id]

      case Runtime.manage(namespace, {:reclaim, session, incarnation, op, opts[:reason]}) do
        {:error, %Error{} = error} -> {:error, %{error | operation_id: op, session_id: session}}
        result -> result
      end
    else
      invalid()
    end
  end

  defp unique?(opts),
    do: Keyword.keyword?(opts) and Enum.uniq(Keyword.keys(opts)) == Keyword.keys(opts)

  defp invalid, do: {:error, Error.new(:invalid_spec, :validation)}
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

  @doc "Request a monotonic stdin close barrier. Observe stdin_close_requested? and stdin_closed? via status; no operation ID."
  @spec close_stdin(handle(), keyword()) :: outcome(map())
  def close_stdin(handle, opts \\ []), do: invoke(handle, {:close_stdin, opts}, opts)
  @doc "Demand the next bounded bytes, a gap, or EOF at a channel cursor."
  @spec read(handle(), channel(), cursor(), keyword()) :: outcome(ReadResult.t())
  def read(handle, channel, cursor, opts \\ []) do
    with {:ok, opts} <- Core.options(:read, opts) do
      Runtime.call(
        handle,
        {:read, channel, cursor, Keyword.get(opts, :max_bytes, 65_536)},
        Keyword.get(opts, :timeout, 5000)
      )
    end
  end

  @doc "Acknowledge a delivered contiguous cursor. Acknowledgement permits memory reclamation."
  @spec ack(handle(), channel(), cursor()) :: :ok | {:error, error()}
  def ack(handle, channel, cursor), do: Runtime.call(handle, {:ack, channel, cursor})

  @doc """
  Read lazily from :cursor (default zero) with optional :max_bytes and :timeout.
  ACK is manual by default. With :on_next, demanding another result acknowledges
  the preceding data or gap. Halting early leaves the last item unacknowledged.
  An invalid option or failed operation emits one error and stops.
  """
  @spec stream(handle(), channel(), keyword()) :: Enumerable.t()
  def stream(handle, channel, opts \\ []) do
    case Core.options(:stream, opts) do
      {:ok, opts} ->
        demand(
          handle,
          channel,
          Keyword.get(opts, :cursor, 0),
          Keyword.get(opts, :ack, :manual),
          Keyword.take(opts, [:max_bytes, :timeout])
        )

      {:error, _} = error ->
        [error]
    end
  end

  defp demand(handle, channel, start, policy, opts) do
    Stream.resource(
      fn -> {:next, start, nil} end,
      fn
        :done ->
          {:halt, :done}

        {:next, cursor, previous} ->
          ack_result =
            if previous && policy == :on_next,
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
    with {:ok, opts} <- Core.options(:wait, opts) do
      Runtime.call(
        handle,
        {:wait, Keyword.get(opts, :scope, :final)},
        Keyword.get(opts, :timeout, 5000)
      )
    end
  end

  @doc """
  Send one SIGINT to the live Linux root or owned group without starting cancellation.
  Success means signal submission only. Never automatically replay a lost reply.
  Windows pipe sessions return :unsupported_capability.
  """
  @spec interrupt(handle(), keyword()) :: :ok | {:error, error()}
  def interrupt(handle, opts \\ []), do: invoke(handle, {:control, :interrupt, opts}, opts)

  @doc "Request forceful termination of the owned scope. Observe control_request and cleanup via status; no operation ID."
  @spec kill(handle(), keyword()) :: outcome(map())
  def kill(handle, opts \\ []), do: invoke(handle, {:control, :kill, opts}, opts)

  @doc "Request native monotonic cancellation. Repeating it does not escalate or restart grace; use kill to force. No operation ID."
  @spec cancel(handle(), keyword()) :: outcome(map())
  def cancel(handle, opts \\ []), do: invoke(handle, {:control, :cancel, opts}, opts)
  @doc "Release verified terminal state; never discard a live or unresolved session."
  @spec forget(handle()) :: :ok | {:error, error()}
  def forget(handle), do: Runtime.call(handle, :forget)

  defp invoke(h, op, opts) do
    with {:ok, t} <- Runtime.timeout(opts), do: Runtime.call(h, op, t)
  end

  defp wait_request(handle, operation, timeout, stage) do
    if is_integer(timeout) and timeout > 0 and timeout <= 60_000,
      do: Runtime.call(handle, operation, timeout),
      else: {:error, Error.new(:invalid_spec, stage)}
  end
end
