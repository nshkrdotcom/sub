defmodule SubInd do
  @moduledoc """
  Local and remote custody across controller restarts. Configure trusted installations
  under :independent_namespaces. Persist the complete anchor before prepare.
  Treat raw START bytes as sensitive and never replay an uncertain START.
  """

  use Boundary,
    type: :strict,
    deps: [
      SubCore,
      SubCore.NativeCommand,
      SubCore.Artifact,
      SubCore.Session,
      SubCore.Slots,
      SubCore.Tickets
    ],
    exports: [
      Client,
      Contract.RecoveryAnchor,
      Contract.Handle,
      Contract.SpawnSpec
    ]

  alias SubCore.Contract.{Error, ReadResult, Result, WriteReceipt, WriteStatus}
  alias SubCore.Contract.{Status}
  alias SubInd.Contract.{Handle}

  alias SubInd.{Core, Runtime}
  @doc "Current local admission charges. Lost evidence fences only this product."
  @doc "Bounded local admission diagnostics; this never clears original custody debt."
  defdelegate reconcile(), to: SubInd.Runtime

  defdelegate local_admission(), to: Runtime

  @opaque binding_ref :: tuple()
  @opaque ticket :: {:sub_ticket, pid(), pid(), term(), integer()}
  @spec bind(handle()) :: outcome(binding_ref())
  @doc "Resolve the current session once. The opaque reference is local to this VM."
  defdelegate bind(handle), to: Runtime

  @doc "Stop monitoring this local binding. Does not stop or release the process."
  @spec unbind(binding_ref()) :: :ok | {:error, term()}
  defdelegate unbind(binding), to: Runtime

  @spec submit(binding_ref() | SubInd.Client.t(), atom() | tuple(), keyword()) ::
          outcome(ticket())
  @doc "Submit without waiting for I/O. Receive {:sub_reply, ticket, result} in this process."
  def submit(%SubInd.Client{} = c, cmd, opts), do: Runtime.bootstrap(c, cmd, opts, :async)
  def submit(ref, cmd, opts), do: Runtime.submit(ref, cmd, opts)
  @spec await(ticket(), non_neg_integer()) :: term()
  @doc "Wait for a ticket within its original budget."
  defdelegate await(ticket, timeout_ms), to: SubCore.Slots

  @type handle :: Handle.t()
  @type error :: Error.t()
  @type channel :: :stdout | :stderr
  @type session_id :: <<_::128>>
  @type op_id :: <<_::128>>
  @type scope :: :containment
  @type cursor :: non_neg_integer()
  @type outcome(t) :: {:ok, t} | {:error, error()}
  @type id :: <<_::128>>
  @type client :: SubInd.Client.t()
  @type anchor :: SubInd.Contract.RecoveryAnchor.t()

  @spec plan(client(), id(), binary() | {:profile, binary()}, [binary()], keyword()) ::
          {:ok, anchor(), binary()} | {:error, error()}
  def plan(c, ns, exe, args, opts), do: bootstrap(c, {:plan, ns, exe, args}, opts)
  @spec prepare(client(), anchor(), binary(), keyword()) :: outcome(anchor())
  def prepare(c, a, raw, opts \\ []), do: bootstrap(c, {:prepare, a, raw}, opts)
  @spec connect(client(), anchor(), keyword()) :: outcome(handle())
  def connect(c, a, opts), do: bootstrap(c, {:connect, a}, opts)
  @spec reconnect(client(), anchor(), keyword()) :: outcome(handle())
  def reconnect(c, a, opts), do: bootstrap(c, {:reconnect, a}, opts)
  @spec capabilities(client(), id(), keyword()) :: outcome(map())
  def capabilities(c, ns, opts \\ []), do: bootstrap(c, {:capabilities, ns}, opts)
  @spec list(client(), id(), keyword()) :: outcome(map())
  def list(c, ns, opts \\ []), do: bootstrap(c, {:list, ns}, opts)
  @spec admission(client(), id(), keyword()) :: outcome(map())
  def admission(c, ns, opts \\ []), do: bootstrap(c, {:admission, ns}, opts)
  @spec inspect(client(), id(), id(), keyword()) :: outcome(map())
  def inspect(c, ns, id, opts \\ []), do: bootstrap(c, {:inspect, ns, id}, opts)

  @spec resume_maintenance(client(), id(), id(), keyword()) :: outcome(map())
  def resume_maintenance(c, ns, gen, opts \\ []),
    do: bootstrap(c, {:resume_maintenance, ns, gen}, opts)

  @spec retire_namespace(client(), id(), id(), keyword()) :: outcome(map())
  def retire_namespace(c, ns, gen, opts), do: bootstrap(c, {:retire_namespace, ns, gen}, opts)
  @spec reclaim(client(), id(), id(), id(), keyword()) :: outcome(map())
  def reclaim(c, ns, id, gen, opts), do: bootstrap(c, {:reclaim, ns, id, gen}, opts)

  defp bootstrap(%SubInd.Client{} = client, cmd, opts),
    do: Runtime.bootstrap(client, cmd, opts, :sync)

  defp bootstrap(_, _, _), do: {:error, Error.new(:invalid_spec, :route)}

  @spec start(handle(), binary(), keyword()) :: outcome(Status.t())
  def start(handle, raw, opts \\ []), do: Runtime.start_independent(handle, raw, opts)
  @spec reconcile_start(handle(), keyword()) :: outcome(Status.t())
  def reconcile_start(handle, opts \\ []), do: Runtime.reconcile_start(handle, opts)
  @spec disconnect(handle()) :: :ok | {:error, error()}
  def disconnect(handle), do: Runtime.disconnect_independent(handle)

  @spec renew(handle(), pos_integer(), keyword()) :: outcome(map())
  def renew(handle, n, opts \\ []) do
    Runtime.renew(handle, n, opts)
  end

  @doc "Observe native lifecycle, stream cursors and attachment."
  @spec status(handle()) :: outcome(Status.t())
  def status(handle), do: Runtime.call(handle, :status)
  @doc "Read native custody facts with lease, revision and cleanup scope separated."
  @spec observation(handle()) :: outcome(map())
  def observation(handle) do
    with {:ok, s} <- status(handle), do: {:ok, SubCore.Observation.custody(handle, s)}
  end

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
