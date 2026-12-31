defmodule Sub.Runtime do
  import Kernel, except: [spawn: 3]
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [
      SubCore.Tickets,
      SubCore.Session,
      SubCore.Slots,
      SubCore,
      SubCore.Host,
      SubAgent,
      Sub.Contract,
      Sub.Core,
      Sub.Transport
    ],
    exports: []

  alias Sub.Contract.Handle
  alias Sub.{Core, Transport}
  alias Sub.Runtime.{Namespace, Session}
  alias SubCore.Contract.{Capabilities, Error}
  @registry Sub.Runtime.Registry
  @supervisor Sub.Runtime.SessionSupervisor
  @timeout 5000
  def start_link(_) do
    Supervisor.start_link(
      [
        Sub.Runtime.Ledger,
        %{id: Sub.Runtime.Supervisor, type: :supervisor, start: {__MODULE__, :start_sessions, []}}
      ],
      strategy: :one_for_one,
      name: Sub.Runtime.Root
    )
  end

  def start_sessions do
    children = [
      Supervisor.child_spec({Registry, keys: :unique, name: @registry},
        start: {__MODULE__, :start_registry, []}
      ),
      Namespace,
      {DynamicSupervisor, strategy: :one_for_one, name: @supervisor}
    ]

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

  def spawn_async(exe, args, opts) do
    with {:ok, at} <- SubCore.Slots.deadline(opts),
         {:ok, _} <- SubCore.Slots.trace(opts[:trace]) do
      Namespace.async(at, fn ticket, caller ->
        prepare_start(ticket, exe, args, Keyword.drop(opts, [:deadline]), at, caller)
      end)
    end
  end

  def spawn(exe, args, opts), do: spawn_until(exe, args, opts, nil)

  if Application.compile_env(:sub, :foundation_probes, false) do
    def foundation_probe(%Handle{mode: :remote_direct} = handle, observer) when observer == self() do
      case Registry.lookup(@registry, Sub.Contract.Handle.key(handle)) do
        [{pid, {^handle, _}}] ->
          with {:ok, grant} <- GenServer.call(pid, {:foundation_probe, observer}, 5000), do: {:ok, pid, grant}
        _ -> {:error, :original_session_absent}
      end
    end
    def foundation_probe(_, _), do: {:error, :not_original_remote_controller}
    def foundation_probe_ack(pid, grant), do: GenServer.call(pid, {:foundation_probe_ack, grant}, 5000)
  end

  def spawn_remote_async(client, namespace, profile, args, opts) do
    with {:ok, at} <- SubCore.Slots.deadline(opts),
         {:ok, _} <- SubCore.Slots.trace(opts[:trace]) do
      Namespace.async(at, fn ticket, caller ->
        prepare_remote_start(ticket, client, namespace, profile, args, Keyword.drop(opts, [:deadline]), at, caller)
      end)
    end
  end

  def spawn_remote_until(client, namespace, profile, args, opts, absolute \\ nil) do
    with {:ok, _} <- timeout(opts),
         {:ok, at} <- SubCore.Slots.deadline(opts),
         {:ok, _} <- SubCore.Slots.trace(opts[:trace]) do
      deadline = absolute || at
      Namespace.wait(deadline, fn ticket, caller ->
        prepare_remote_start(ticket, client, namespace, profile, args, Keyword.drop(opts, [:deadline]), deadline, caller)
      end)
    end
  end

  def spawn_until(exe, args, opts, absolute) do
    started = System.monotonic_time()

    result =
      with {:ok, _} <- timeout(opts),
           {:ok, at} <- SubCore.Slots.deadline(opts),
           {:ok, _} <- SubCore.Slots.trace(opts[:trace]) do
        deadline = absolute || at

        Namespace.wait(
          deadline,
          &prepare_start(&1, exe, args, Keyword.drop(opts, [:deadline]), deadline, &2)
        )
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

  defdelegate stream!(command, opts), to: Sub.Runtime.Run
  defdelegate reduce(command, acc, fun, opts), to: Sub.Runtime.Run
  defdelegate run(exe, args, opts), to: Sub.Runtime.Run
  defdelegate run_remote(client, namespace, profile, args, opts), to: Sub.Runtime.Run

  defp prepare_remote_start(ticket, client, namespace, profile, args, opts, deadline, caller) do
    session = opts[:session_id] || :crypto.strong_rand_bytes(16)
    incarnation = :crypto.strong_rand_bytes(16)
    with true <- match?(<<_::128>>, namespace) and namespace != <<0::128>> and
           match?(<<_::128>>, session) and session != <<0::128>>,
         {:ok, ctx} <- SubCore.Slots.trace(opts[:trace]),
         {:ok, plan} <- SubAgent.Direct.plan(client, namespace, profile, args, opts, session, incarnation, deadline),
         native = plan.native,
         scope when scope in [:root, :group, :strong] <- %{"root" => :root, "group" => :group, "strong" => :strong}[native["containment"]],
         context = %{owner: caller, id: session, cwd: native["cwd"], env: %{}, windows: scope == :strong, transport: :port},
         local_options = opts |> Keyword.drop([:trace, :containment]) |> Keyword.merge(
           cwd: native["cwd"], env: Map.new(native["env"], fn [key, value] -> {key, value} end), env_mode: :replace, containment: scope),
         {:ok, spec, digest} <- Core.validate(native["executable"], args, local_options, context),
         true <- digest == plan.digest,
         handle = %Handle{host: client.host, mode: :remote_direct, namespace: namespace, id: session, incarnation: incarnation},
         config = %{handle: handle, lifetime: :terminate_on_vm_exit, spec: spec, spec_digest: digest,
           owner_death: spec.owner_death, start_deadline: deadline, endpoint: caller, trace: ctx,
           platform: if(scope == :strong, do: "windows", else: "linux"), artifact: %{remote: plan}},
         :ok <- Namespace.put_start(ticket, config),
         {:ok, _} <- start_session(ticket) do
      if deadline > System.monotonic_time(:millisecond) and Process.alive?(caller),
        do: call(handle, :start, {:deadline, deadline}),
        else: {:error, Error.new(:timeout, :spawn, :safe)}
    else
      {:error, _} = error -> error
      _ -> {:error, Error.new(:invalid_spec, :route)}
    end
  end

  defp prepare_start(ticket, exe, args, opts, deadline, caller) do
    with {:ok, ctx} <- SubCore.Slots.trace(opts[:trace]),
         {:ok, spec, digest} <-
           Core.validate(exe, args, Keyword.delete(opts, :trace), %{context() | owner: caller}),
         {:ok, config} <- config(spec, digest, deadline),
         {:ok, binding, identity} <- Transport.direct(self(), deadline),
         :ok <-
           Namespace.put_start(
             ticket,
             Map.merge(config, %{artifact: %{binding: binding, vm_identity: identity}, endpoint: caller, trace: ctx})
           ),
         {:ok, _pid} <- start_session(ticket) do
      remaining = deadline - System.monotonic_time(:millisecond)

      if remaining > 0 and Process.alive?(caller),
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
      :ignore -> {:error, Error.new(:timeout, :spawn, :safe)}
      {:error, %Error{} = e} -> {:error, e}
      {:error, _} -> {:error, Error.new(:busy, :spawn, :safe)}
    end
  catch
    :exit, _ -> {:error, Error.new(:guardian_lost, :spawn, :reconcile)}
  end

  def reconcile, do: GenServer.call(Sub.Runtime.Ledger, :admission)

  def local_admission, do: GenServer.call(Sub.Runtime.Ledger, :admission)

  def unbind({__MODULE__, _, _, {owner, ref}}) when owner == self() and is_reference(ref) do
    Process.demonitor(ref, [:flush])
    :ok
  end

  def unbind(_), do: {:error, Error.new(:invalid_spec, :request)}

  def bind(%Handle{} = h) do
    case Registry.lookup(@registry, Sub.Contract.Handle.key(h)) do
      [{pid, {^h, table}}] -> {:ok, {__MODULE__, pid, table, {self(), Process.monitor(pid)}}}
      _ -> {:error, Error.new(:stale_attachment, :request, :safe)}
    end
  rescue
    ArgumentError -> unavailable()
  end

  def bind(_), do: {:error, Error.new(:invalid_spec, :request)}

  def submit({__MODULE__, pid, table, {owner, monitor}}, command, opts)
      when owner == self() and is_reference(monitor) do
    with {:ok, op} <- Core.operation(SubCore.Slots.normalize(command)),
         do: SubCore.Slots.async({pid, table}, op, opts)
  end

  def submit(_, _, _), do: {:error, Error.new(:invalid_spec, :request)}

  def call(handle, op, timeout \\ @timeout)

  def call(
        %Handle{namespace: <<_::128>>, id: <<_::128>>, incarnation: <<_::128>>} = h,
        op,
        timeout
      ) do
    with {:ok, op} <- Core.operation(op) do
      case Registry.lookup(@registry, Sub.Contract.Handle.key(h)) do
        [{pid, {^h, slots}}] ->
          Session.submit(pid, slots, identify_write(op), timeout)

        [{_, _}] ->
          {:error, Error.new(:outcome_unknown, :attach, :never, %{reason: :incarnation_mismatch})}

        [] ->
          if registrations(h.host, h.mode, h.namespace, h.id) == [],
            do: {:error, Error.new(:not_found, :request)},
            else: {:error, Error.new(:outcome_unknown, :attach, :never, %{reason: :incarnation_mismatch})}
      end
    end
  rescue
    ArgumentError -> unavailable()
  catch
    :exit, _ -> unavailable()
  end

  def call(_, _, _), do: {:error, Error.new(:invalid_spec, :request)}

  defp identify_write({:write, bytes, opts}) do
    {:write, bytes, Keyword.put_new_lazy(opts, :op_id, fn -> :crypto.strong_rand_bytes(16) end)}
  end

  defp identify_write(op), do: op

  defp unavailable, do: {:error, Error.new(:guardian_lost, :request, :reconcile)}

  def lookup(<<_::128>> = id) do
    namespace = Namespace.id()

    case registrations("local", :local_direct, namespace, id) do
      [{incarnation, _, {%Handle{host: "local", mode: :local_direct, namespace: ^namespace, id: ^id,
              incarnation: incarnation} = handle, _}}] when is_binary(incarnation) and byte_size(incarnation) == 16 ->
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

  def lookup_remote(host, <<_::128>> = namespace, <<_::128>> = id) when is_binary(host) do
    case registrations(host, :remote_direct, namespace, id) do
      [{incarnation, _, {%Handle{host: ^host, mode: :remote_direct, namespace: ^namespace,
          id: ^id, incarnation: incarnation} = handle, _}}]
          when is_binary(incarnation) and byte_size(incarnation) == 16 -> {:ok, handle}
      _ -> {:error, Error.new(:not_found, :request)}
    end
  rescue
    ArgumentError -> unavailable()
  end

  def lookup_remote(_, _, _), do: {:error, Error.new(:invalid_spec, :request)}

  defp registrations(host, mode, namespace, id) do
    Registry.select(@registry, [
      {{{host, mode, namespace, id, :"$1"}, :"$2", :"$3"}, [], [{{:"$1", :"$2", :"$3"}}]}
    ])
  end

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

  def timeout(opts) when is_list(opts) do
    t = if Keyword.keyword?(opts), do: Keyword.get(opts, :timeout, @timeout)

    if is_integer(t) and t > 0 and t <= 60_000,
      do: {:ok, t},
      else: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :timeout})}
  end

  def timeout(_), do: {:error, Error.new(:invalid_spec, :validation)}
end
