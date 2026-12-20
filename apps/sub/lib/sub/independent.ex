defmodule Sub.Independent do
  @moduledoc """
  Local custody across controller restarts. Configure trusted installations
  under :independent_namespaces. Persist the complete anchor before prepare.
  Treat raw START bytes as sensitive and never replay an uncertain START.
  """

  alias Sub.Contract.{Error, Handle, RecoveryAnchor, Status}
  alias Sub.Runtime

  @type id :: <<_::128>>
  @type outcome(value) :: {:ok, value} | {:error, Error.t()}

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
end
