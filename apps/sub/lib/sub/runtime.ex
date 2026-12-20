defmodule Sub.Runtime do
  import Kernel, except: [spawn: 3]
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract, Sub.Core, Sub.Transport], exports: []
  alias Sub.Contract.{Capabilities, Error, Handle, RecoveryAnchor}
  alias Sub.Runtime.{Namespace, Session}
  alias Sub.{Core, Transport}
  @registry Sub.Runtime.Registry
  @supervisor Sub.Runtime.SessionSupervisor
  @timeout 5000
  def start_link(_) do
    children = [
      Supervisor.child_spec({Registry, keys: :unique, name: @registry},
        start: {__MODULE__, :start_registry, []}
      ),
      Namespace,
      {DynamicSupervisor, strategy: :one_for_one, name: @supervisor}
    ]

    # Registry, admission and sessions are one failure domain. A fresh
    # registry or admission ledger must never coexist with old session actors.
    Supervisor.start_link(children, strategy: :one_for_all, name: Sub.Runtime.Supervisor)
  end

  # On an abrupt Registry supervisor death its named partition can still be
  # processing the parent EXIT. Wait for that exact owner to relinquish its
  # name before restarting. Never kill, adopt or bypass a conflicting process.
  def start_registry do
    opts = [keys: :unique, name: @registry]

    case Registry.start_link(opts) do
      {:error, {:shutdown, {:failed_to_start_child, _, {:already_started, pid}}}} = conflict
      when is_pid(pid) ->
        ref = Process.monitor(pid)

        receive do
          {:DOWN, ^ref, :process, ^pid, _} -> Registry.start_link(opts)
        after
          @timeout ->
            Process.demonitor(ref, [:flush])
            conflict
        end

      result ->
        result
    end
  end

  def capabilities(opts) do
    with {:ok, opts} <- Core.options(:capabilities, opts),
         :port <- Keyword.get(opts, :transport, Application.get_env(:sub, :transport, :port)),
         {:ok, m} <- Transport.probe() do
      {:ok, Capabilities.from_wire(m)}
    else
      {:error, %Error{}} = error -> error
      _ -> {:error, Error.new(:invalid_spec, :transport_selection)}
    end
  end

  def spawn(exe, args, opts), do: spawn_until(exe, args, opts, nil)

  def spawn_until(exe, args, opts, absolute) do
    started = System.monotonic_time()

    result =
      with {:ok, timeout} <- timeout(opts) do
        deadline = absolute || System.monotonic_time(:millisecond) + timeout
        Namespace.with_start(&prepare_start(&1, exe, args, opts, deadline))
      end

    {outcome, stage} =
      case result do
        {:ok, _} -> {:ok, :spawn}
        {:error, %Error{code: code, stage: stage}} -> {code, stage}
      end

    :telemetry.execute([:sub, :spawn, :stop], %{duration: System.monotonic_time() - started}, %{
      platform: if(match?({:win32, _}, :os.type()), do: :windows, else: :linux),
      outcome: outcome,
      stage: stage
    })

    result
  end

  defdelegate manage(namespace, action), to: Transport
  defdelegate binding_for(namespace, access), to: Transport
  defdelegate run(exe, args, opts), to: Sub.Runtime.Run

  defdelegate plan_independent(path, exe, args, opts, operation, claim_ms),
    to: Sub.Runtime.Independent,
    as: :plan

  def retire_independent_namespace(path, incarnation),
    do: Transport.retire_independent_namespace(path, incarnation)

  def prepare_independent(anchor, opts \\ []) do
    with true <- RecoveryAnchor.valid?(anchor), {:ok, timeout} <- independent_timeout(opts) do
      Namespace.with_start(fn _ -> Transport.prepare_independent(anchor, timeout) end)
    else
      {:error, _} = e -> e
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  def connect_independent(anchor, opts \\ []), do: independent_connect(anchor, :initial, opts)
  def reconnect_independent(anchor, opts \\ []), do: independent_connect(anchor, :recover, opts)

  def start_independent(handle, raw, opts \\ []) do
    with {:ok, timeout} <- independent_timeout(opts),
         do: independent_operation(handle, {:independent_start, raw}, timeout)
  end

  def reconcile_start(handle, opts \\ []) do
    with {:ok, timeout} <- independent_timeout(opts),
         do: independent_operation(handle, :reconcile_start, timeout)
  end

  defp independent_operation(%Handle{} = h, op, timeout) do
    case Registry.lookup(@registry, {h.namespace, h.id}) do
      [{_, {^h, _, anchor}}] ->
        case call(h, op, timeout) do
          {:error, %Error{code: code} = e}
          when code in [:timeout, :guardian_lost, :not_found, :transport_down] ->
            if e.operation_id do
              {:error, e}
            else
              {:error,
               %{
                 Error.new(:outcome_unknown, :start, :reconcile)
                 | session_id: h.id,
                   operation_id: anchor.operation_id
               }}
            end

          result ->
            result
        end

      _ ->
        {:error, Error.new(:not_found, :request)}
    end
  rescue
    ArgumentError -> unavailable()
  catch
    :exit, _ -> unavailable()
  end

  defp independent_operation(_, _, _), do: {:error, Error.new(:invalid_spec, :validation)}

  def disconnect_independent(handle), do: call(handle, :disconnect_independent)

  defp independent_connect(anchor, mode, opts) do
    with true <- RecoveryAnchor.valid?(anchor), {:ok, timeout} <- independent_timeout(opts) do
      h = anchor.handle
      deadline = System.monotonic_time(:millisecond) + timeout

      case Registry.lookup(@registry, {h.namespace, h.id}) do
        [{pid, {^h, slots, ^anchor}}] when mode == :recover ->
          Session.submit(pid, slots, {:independent_connect, mode}, timeout)

        [] ->
          Namespace.with_start(fn ticket ->
            config = %{
              handle: h,
              anchor: anchor,
              lifetime: :independent,
              owner_death: :detach,
              spec_digest: anchor.digest,
              start_deadline: deadline
            }

            with :ok <- Namespace.put_start(ticket, config),
                 {:ok, pid} <- start_session(ticket) do
              left = deadline - System.monotonic_time(:millisecond)

              case Registry.lookup(@registry, {h.namespace, h.id}) do
                [{^pid, {^h, slots, ^anchor}}] when left > 0 ->
                  Session.submit(pid, slots, {:independent_connect, mode}, left)

                _ ->
                  {:error, Error.new(:timeout, :attach, :reconcile)}
              end
            end
          end)

        _ ->
          {:error, Error.new(:session_exists, :attach, :reconcile)}
      end
    else
      {:error, _} = e -> e
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  rescue
    ArgumentError -> unavailable()
  catch
    :exit, _ -> unavailable()
  end

  defp prepare_start(ticket, exe, args, opts, deadline) do
    with {:ok, spec, digest} <- Core.validate(exe, args, opts, context()),
         {:ok, config} <- config(spec, digest, deadline),
         :ok <- Namespace.put_start(ticket, config),
         {:ok, _pid} <- start_session(ticket) do
      remaining = deadline - System.monotonic_time(:millisecond)

      if remaining > 0,
        do: call(config.handle, :start, {:deadline, deadline}),
        else: {:error, Error.new(:timeout, :spawn, :safe)}
    end
  end

  defp context do
    %{
      owner: self(),
      id: :crypto.strong_rand_bytes(16),
      cwd: File.cwd!(),
      env: System.get_env(),
      windows: match?({:win32, _}, :os.type()),
      transport: Application.get_env(:sub, :transport, :port)
    }
  end

  defp config(%{lifetime: :terminate_on_vm_exit} = spec, digest, deadline) do
    handle = %Handle{
      namespace: Namespace.id(),
      id: spec.session_id,
      incarnation: :crypto.strong_rand_bytes(16)
    }

    {:ok,
     %{
       handle: handle,
       lifetime: spec.lifetime,
       spec: spec,
       spec_digest: digest,
       owner_death: spec.owner_death,
       start_deadline: deadline
     }}
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :spawn, :reconcile)}
  end

  defp start_session(ticket) do
    case DynamicSupervisor.start_child(@supervisor, {Session, ticket}) do
      {:ok, p} when is_pid(p) -> {:ok, p}
      {:ok, :undefined} -> {:error, Error.new(:timeout, :spawn, :safe)}
      :ignore -> {:error, Error.new(:timeout, :spawn, :safe)}
      {:error, %Error{} = e} -> {:error, e}
      {:error, _} -> {:error, Error.new(:busy, :spawn, :safe)}
    end
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :spawn, :reconcile)}
  end

  def call(handle, op, timeout \\ @timeout)

  def call(
        %Handle{namespace: <<_::128>>, id: <<_::128>>, incarnation: <<_::128>>} = h,
        op,
        timeout
      ) do
    with {:ok, op} <- Core.operation(op) do
      case Registry.lookup(@registry, {h.namespace, h.id}) do
        [{pid, {^h, slots, _anchor}}] ->
          Session.submit(pid, slots, op, timeout)

        [{pid, {^h, slots}}] ->
          Session.submit(pid, slots, op, timeout)

        [{_, _}] ->
          {:error, Error.new(:outcome_unknown, :attach, :never, %{reason: :incarnation_mismatch})}

        [] ->
          {:error, Error.new(:not_found, :request)}
      end
    end
  rescue
    ArgumentError -> unavailable()
  catch
    :exit, _ -> unavailable()
  end

  def call(_, _, _), do: {:error, Error.new(:invalid_spec, :request)}

  defp unavailable, do: {:error, Error.new(:guardian_lost, :request, :reconcile)}

  def lookup(<<_::128>> = id) do
    namespace = Namespace.id()

    case Registry.lookup(@registry, {namespace, id}) do
      [{_, {%Handle{namespace: ^namespace, id: ^id, incarnation: <<_::128>>} = handle, _}}] ->
        {:ok, handle}

      _ ->
        {:error, Error.new(:not_found, :request)}
    end
  rescue
    ArgumentError -> unavailable()
  catch
    :exit, _ -> unavailable()
  end

  def lookup(_), do: {:error, Error.new(:invalid_spec, :request)}

  def attach(%Handle{} = h, opts) do
    with {:ok, timeout} <- timeout(opts), do: call(h, {:attach, opts}, timeout)
  end

  def monitor_call(ref, op) when is_reference(ref) do
    case Registry.lookup(@registry, {:monitor, ref}) do
      [{_, h}] -> call(h, op)
      [] -> :ok
    end
  rescue
    ArgumentError -> unavailable()
  catch
    :exit, _ -> unavailable()
  end

  def monitor_call(_, _), do: {:error, Error.new(:invalid_spec, :monitor)}

  # Only a request budget is meaningful here. Ownership is adopted from
  # the connection caller; none of these operations accepts spawn options.
  defp independent_timeout([]), do: timeout([])
  defp independent_timeout([timeout: _] = opts), do: timeout(opts)
  defp independent_timeout(_), do: {:error, Error.new(:invalid_spec, :validation)}

  def timeout(opts) when is_list(opts) do
    t = if Keyword.keyword?(opts), do: Keyword.get(opts, :timeout, @timeout)

    if is_integer(t) and t > 0 and t <= 60_000,
      do: {:ok, t},
      else: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :timeout})}
  end

  def timeout(_), do: {:error, Error.new(:invalid_spec, :validation)}
end
