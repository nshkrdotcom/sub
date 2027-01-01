defmodule Sub do
  @moduledoc """
  Run local programs with Direct custody.


  Use `run/3` for a bounded result, `stream!/2` for a single pass over stdout,
  or `reduce/4` to keep an accumulator and the exit status. For two-way I/O,
  use `spawn/3` and read each captured channel with `stream/3` or `read/4`.

  Linux tracks the root by default and also supports an explicit process
  group. Windows uses a private Job. Check the final cleanup scope before
  reusing resources.
  """
  import Kernel, except: [spawn: 3]

  use Boundary,
    type: :strict,
    deps: [
      SubCore,
      SubCore.Host,
      SubAgent,
      SubCore.Effects,
      SubCore.Context
    ],
    exports: [
      Channel,
      Contract.Handle,
      Contract.SpawnSpec
    ]

  alias Sub.Contract.Handle

  alias SubCore.Contract.{
    Capabilities,
    Error,
    ReadResult,
    Result,
    Status,
    WriteReceipt,
    WriteStatus
  }

  alias Sub.{Core, Runtime}
  @doc false
  defdelegate remote_spawn_async(client, namespace, profile, args, opts), to: Sub.Runtime
  @doc false
  defdelegate remote_spawn_until(client, namespace, profile, args, opts), to: Sub.Runtime
  @doc false
  defdelegate run_remote(client, namespace, profile, args, opts), to: Sub.Runtime
  @doc false
  defdelegate lookup_remote(host, namespace, session), to: Sub.Runtime

  @doc "Bounded local admission diagnostics. This never clears original custody debt."
  defdelegate reconcile(), to: Sub.Runtime

  @doc "Current local admission charges. Lost evidence fences only this product."
  defdelegate local_admission(), to: Runtime

  @opaque binding_ref :: tuple()
  @opaque ticket :: {:sub_ticket, pid(), pid(), term(), integer()}
  @spec bind(handle()) :: outcome(binding_ref())
  @doc "Resolve the current session once. The opaque reference is local to this VM."
  defdelegate bind(handle), to: Runtime

  @doc "Stop monitoring this local binding. Does not stop or release the process."
  @spec unbind(binding_ref()) :: :ok | {:error, term()}
  defdelegate unbind(binding), to: Runtime
  @spec submit(binding_ref(), atom() | tuple(), keyword()) :: outcome(ticket())
  @doc "Submit without waiting for I/O. Receive {:sub_reply, ticket, result} in this process."
  defdelegate submit(ref, command, opts), to: Runtime
  @spec await(ticket(), non_neg_integer()) :: term()
  @doc "Wait for a ticket within its original budget."
  defdelegate await(ticket, timeout_ms), to: Sub.Runtime

  @type handle :: Handle.t()
  @type error :: Error.t()
  @type channel :: :stdout | :stderr
  @type session_id :: <<_::128>>
  @type op_id :: <<_::128>>
  @type lifetime :: :terminate_on_vm_exit
  @type containment :: :root | :group | :strong
  @type transport :: :port
  @type scope :: :containment
  @type cursor :: non_neg_integer()
  @type outcome(t) :: {:ok, t} | {:error, error()}
  @doc "Probe the installed native executable and its capabilities."
  @spec capabilities(keyword()) :: outcome(Capabilities.t())
  def capabilities(opts \\ []), do: Runtime.capabilities(opts)

  @doc """
  Run one Direct command. Supply :timeout, :max_input_bytes and :max_output_bytes.
  Optional binary :input is followed by EOF. Both captured channels share the
  return cap. Nonzero exit is a result. No partial bytes are returned on error.
  """
  @spec run(binary(), [binary()], keyword()) ::
          outcome(%{result: Result.t(), stdout: binary(), stderr: binary()})
  defdelegate run(executable, args, opts), to: Runtime

  @doc """
  Stream a command's stdout as binary chunks. Starts on first demand and runs once.

      Sub.stream!(["git", "--version"]) |> Enum.join()

  A bare name uses the caller's PATH. Prefer absolute paths outside trusted
  environments. No shell is involved. Pass a binary or an enumerable of binaries
  as `:input`. Input ends at exhaustion. Stderr drains concurrently with a
  default `:max_stderr_bytes` of 1 MiB. The default `:timeout` is 60 seconds
  including consumption, adjustable up to 24 hours. Startup is limited to the
  first 60 seconds or the remaining budget, whichever is shorter. The launch
  options of `run/3` also apply.

  If a child exits naturally before all input is delivered, a failed write
  raises `:stdin_closed` with the original write status in `detail.input_error`
  and the final result in `detail.result`. An unknown delivery must not be replayed.
  A downstream exception is re-raised after settlement.

  Consume in one process. Early halt cancels and waits for cleanup. Full
  consumption raises on nonzero exit (see exception detail for result and
  stderr). Output already consumed cannot be rolled back. Use `reduce/4`
  for an explicit final result, or `stream/3` to read an existing session.
  """
  @spec stream!([binary()], keyword()) :: Enumerable.t()
  def stream!(command, opts \\ []), do: Runtime.stream!(command, opts)

  @doc """
  Process stdout one chunk at a time. Returns the accumulator as `:stdout`
  together with stderr and the final result, even for a nonzero exit.

      Sub.reduce(["git", "--version"], 0, fn bytes, n -> {:cont, n + byte_size(bytes)} end)

  Options match `stream!/2`. Return `{:cont, next}` to accept a chunk or
  `{:halt, partial}` to cancel. A deliberate halt returns a `:consumer_halted`
  error with the partial accumulator in detail.stdout and the settled result
  in detail.result when confirmed. Unconfirmed cleanup takes precedence.
  The producer and reducer run in separate workers. Forced cancellation can
  terminate them without running finalizers. Keep resource ownership outside
  those workers where necessary.
  """
  @spec reduce([binary()], term(), (binary(), term() -> {:cont | :halt, term()}), keyword()) ::
          outcome(%{result: Result.t(), stdout: term(), stderr: binary()})
  def reduce(command, acc, fun, opts \\ []), do: Runtime.reduce(command, acc, fun, opts)

  @doc "Admit startup and deliver the spawn result to the submitting process."
  @spec spawn_async(binary(), [binary()], keyword()) :: outcome(ticket())
  defdelegate spawn_async(executable, args, opts), to: Runtime

  @doc """
  Launch an executable with an argument vector, without an implicit shell.

  Select managed pipes or close stdin and discard both outputs to retain only
  custody while the worker uses its own application channel. Capturing only
  diagnostics is supported. A valid `terminal: %{rows: 24, cols: 80}`
  request returns `:unsupported_capability` before the target starts.
  """
  @spec spawn(binary(), [binary()], keyword()) :: outcome(handle())
  def spawn(executable, args, opts \\ []), do: Runtime.spawn(executable, args, opts)

  @doc "Resolve a direct session identity in this VM."
  @spec lookup(session_id()) :: outcome(handle())
  def lookup(id), do: Runtime.lookup(id)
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

  @doc "Adopt ownership of a local session; no controller reconnection."
  @spec attach(handle(), keyword()) :: outcome(Status.t())
  def attach(handle, opts \\ []), do: Runtime.attach(handle, opts)

  @doc "Remove local owner monitoring without closing the session."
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

  @doc """
  Release delivered bytes through a contiguous channel cursor.

  Repeating the current cursor succeeds without a new event. A cursor
  behind the acknowledgement or beyond delivery is rejected.
  """
  @spec ack(handle(), channel(), cursor()) :: :ok | {:error, error()}
  def ack(handle, channel, cursor), do: Runtime.call(handle, {:ack, channel, cursor})

  @doc """
  Read an existing session from `:cursor` (default zero) with optional `:max_bytes` and `:timeout`.
  ACK is manual by default. With `ack: :on_next`, demanding another result acknowledges
  the preceding data or gap. Halting early leaves the last item unacknowledged.
  Halting this reader never cancels the session. Inspect `truncation` at EOF.
  An invalid option or failed operation emits one error and stops.
  """
  @spec stream(handle(), channel(), keyword()) :: Enumerable.t()
  def stream(handle, channel, opts \\ []) do
    Sub.Runtime.stream(
      Core.options(:stream, opts),
      &read(handle, channel, &1, &2),
      &ack(handle, channel, &1)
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
