defmodule SubInd.Runtime do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [
      SubCore.Tickets,
      SubCore.Session,
      SubCore.Slots,
      SubCore,
      SubInd.Contract,
      SubInd.Core,
      SubInd.Transport
    ],
    exports: []

  alias SubCore.Contract.Error
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubInd.{Core, Transport}
  alias SubInd.Runtime.{Independent, Namespace, Session}
  @registry SubInd.Runtime.Registry
  @supervisor SubInd.Runtime.SessionSupervisor
  @timeout 5000
  def start_link(_) do
    Supervisor.start_link(
      [
        SubInd.Runtime.Ledger,
        %{
          id: SubInd.Runtime.Supervisor,
          type: :supervisor,
          start: {__MODULE__, :start_sessions, []}
        }
      ],
      strategy: :one_for_one,
      name: SubInd.Runtime.Root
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

    Supervisor.start_link(children, strategy: :one_for_all, name: SubInd.Runtime.Supervisor)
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

  def bootstrap(client, cmd, opts, mode) do
    with {:ok, at} <- SubCore.Slots.deadline(opts),
         :ok <- if(at - System.monotonic_time(:millisecond) > 60_000, do: invalid(), else: :ok),
         {:ok, _} <- SubCore.Slots.trace(opts[:trace]),
         :ok <- validate_command(client, cmd, opts),
         :ok <- route_matches(client, cmd) do
      run = fn reservation, endpoint ->
        execute(client, cmd, Keyword.drop(opts, [:deadline, :timeout]), at, reservation, endpoint)
        |> bind_bootstrap_error(cmd, opts)
      end

      if mode == :async,
        do: Namespace.async(at, run),
        else: Namespace.wait(at, run)
    end
  end

  defp bind_bootstrap_error({:error, %Error{} = error}, cmd, opts) do
    {session, operation} =
      case cmd do
        {_, %RecoveryAnchor{} = anchor} -> {anchor.handle.id, anchor.operation_id}
        {:prepare, %RecoveryAnchor{} = anchor, _} -> {anchor.handle.id, anchor.operation_id}
        {:reclaim, _, session, _} -> {session, opts[:operation_id]}
        {:inspect, _, session} -> {session, nil}
        _ -> {opts[:session_id], opts[:operation_id]}
      end

    {:error, %{error | session_id: session, operation_id: operation}}
  end

  defp bind_bootstrap_error(result, _, _), do: result

  defp route_matches(c, cmd) do
    case elem(cmd, 1) do
      %RecoveryAnchor{} = anchor ->
        valid =
          if c.route == :local,
            do: anchor.profile_id == "local-explicit",
            else: c.route.profiles[anchor.profile_id] == anchor.profile_sha256

        if valid, do: :ok, else: {:error, Error.new(:profile_mismatch, :validation)}

      _ ->
        :ok
    end
  end

  defp validate_command(
         %{host: host},
         {:prepare, %RecoveryAnchor{handle: %{host: host}} = a, raw},
         opts
       ) do
    if RecoveryAnchor.matches?(a, raw) and
         Keyword.keys(opts) -- [:deadline, :timeout, :trace] == [], do: :ok, else: invalid()
  end

  defp validate_command(%{host: host}, {k, %RecoveryAnchor{handle: %{host: host}} = a}, opts)
       when k in [:connect, :reconnect] do
    epoch = opts[:expected_epoch]

    if RecoveryAnchor.valid?(a) and match?(<<_::128>>, opts[:attach_id]) and
         opts[:attach_id] != <<0::128>> and
         ((k == :connect and is_nil(epoch)) or
            (k == :reconnect and epoch in 1..18_446_744_073_709_551_614)) and
         Keyword.keys(opts) -- [:deadline, :timeout, :trace, :expected_epoch, :attach_id] == [],
       do: :ok,
       else: invalid()
  end

  @common [:timeout, :deadline, :trace]
  defp validate_command(c, {:plan, ns, launch, args}, opts) do
    local = c.route == :local

    keys =
      if local,
        do: SubCore.Parameters.keys(),
        else: ~w(session_id deadline_ms drain_timeout_ms stdout stderr output containment)a

    policy = Keyword.get(opts, :detach_policy, :retain)

    valid =
      valid_launch?(c, local, launch, args) and
        Enum.all?([ns, opts[:session_id], opts[:operation_id]], &id?/1) and
        Keyword.get(opts, :claim_ms, 10_000) in 100..30_000 and
        detach_policy?(policy, opts) and
        (local or remote_options?(opts)) and
        Keyword.keys(opts) --
          (@common ++ keys ++ [:operation_id, :claim_ms, :detach_policy, :lease_ms]) == []

    if valid, do: :ok, else: invalid()
  end

  defp validate_command(_, cmd, opts) do
    extra = Keyword.keys(opts) -- @common

    valid =
      management_command?(cmd, opts, extra)

    if valid, do: :ok, else: invalid()
  end

  defp valid_launch?(_, true, path, args), do: is_binary(path) and is_list(args)

  defp valid_launch?(c, false, {:profile, name}, args) do
    Map.has_key?(c.route.profiles, name) and is_list(args) and length(args) <= 256 and
      Enum.all?(
        args,
        &(is_binary(&1) and byte_size(&1) <= 65_536 and String.valid?(&1) and
            not String.contains?(&1, <<0>>))
      )
  end

  defp valid_launch?(_, _, _, _), do: false

  defp detach_policy?(policy, opts) do
    (policy == :retain and is_nil(opts[:lease_ms])) or
      (policy == :terminate_on_lease_expiry and opts[:lease_ms] in 300..300_000)
  end

  defp management_command?({k, ns}, _, []) when k in [:capabilities, :list, :admission],
    do: id?(ns)

  defp management_command?({:inspect, ns, id}, _, []), do: id?(ns) and id?(id)
  defp management_command?({:resume_maintenance, ns, <<_::128>>}, _, []), do: id?(ns)

  defp management_command?({:retire_namespace, ns, <<_::128>>}, opts, [:operation_id]),
    do: id?(ns) and id?(opts[:operation_id])

  defp management_command?({:reclaim, ns, id, <<_::128>>}, opts, extra),
    do: reclaim?(ns, id, opts, extra)

  defp management_command?(_, _, _), do: false

  defp reclaim?(ns, id, opts, extra) do
    reason = opts[:reason]

    id?(ns) and id?(id) and id?(opts[:operation_id]) and is_binary(reason) and
      byte_size(reason) in 1..256 and String.valid?(reason) and
      not String.contains?(reason, <<0>>) and extra -- [:reason, :operation_id] == []
  end

  defp id?(v), do: match?(<<_::128>>, v) and v != <<0::128>>

  defp remote_options?(opts) do
    out = opts[:output]

    (opts[:deadline_ms] in 1..86_400_000 or opts[:deadline_ms] == :infinity) and
      opts[:drain_timeout_ms] in 1..60_000 and
      opts[:containment] in [:strong, :root, :group] and
      Keyword.get(opts, :stdout, :capture) in [:capture, :discard] and
      Keyword.get(opts, :stderr, :capture) in [:capture, :discard] and
      remote_output?(out)
  end

  defp remote_output?(out) do
    is_map(out) and map_size(out) == 3 and out[:bytes] in 0..67_108_864 and
      out[:overflow] in [:drop_oldest, :block] and out[:retention_ms] in 1..60_000
  end

  defp invalid, do: {:error, Error.new(:invalid_spec, :validation)}

  defp execute(c, {k, a}, opts, at, ticket, endpoint) when k in [:connect, :reconnect] do
    mode = if k == :connect, do: :initial, else: :recover

    claim = %{
      mode: if(k == :connect, do: "connect", else: "takeover"),
      expected_epoch: opts[:expected_epoch] && Integer.to_string(opts[:expected_epoch]),
      attach_id: Base.encode16(opts[:attach_id], case: :lower),
      client: c,
      trace: opts[:trace],
      endpoint: endpoint
    }

    independent_connect(a, mode, claim, at, ticket)
  end

  defp execute(%{route: route} = client, cmd, opts, at, _, _) when route != :local,
    do: Transport.remote(client, cmd, opts, at)

  defp execute(c, {:plan, ns, exe, args}, opts, at, _, _) do
    with {:ok, %{path: path}} <- Transport.binding_for(ns, :current) do
      Independent.plan(
        path,
        exe,
        args,
        Keyword.drop(opts, [:operation_id, :claim_ms, :trace]),
        opts[:operation_id],
        Keyword.get(opts, :claim_ms, 10_000),
        c.host,
        at
      )
    end
  end

  defp execute(_, {:prepare, a, raw}, _, at, _, _) do
    with :ok <- Independent.validate_local(a, raw),
         do: Transport.prepare_independent(a, at)
  end

  defp execute(c, {:capabilities, ns}, _, at, _, _) do
    with {:ok, %{sha256: digest}} <- Transport.binding_for(ns, :recover),
         {:ok, %{"generation" => gen}} <- Transport.manage(c.host, ns, :admission, at) do
      {:ok,
       %{
         "host_id" => c.host,
         "namespace_id" => hex(ns),
         "generation" => gen,
         "sp_major" => 2,
         "recoverable" => true,
         "native_artifacts" => [digest],
         "max_frame_bytes" => SubCore.Wire.Frame.packet_limit(),
         "containment_available" =>
           if(match?({:win32, _}, :os.type()), do: ["strong"], else: ["root", "group"]),
         "limits" => %{
           "resident" => 32,
           "records" => 256,
           "retained_bytes" => 2_147_483_648,
           "relay_slots" => 0
         }
       }}
    end
  end

  defp execute(c, {:retire_namespace, ns, gen}, opts, at, _, _) do
    with {:ok, %{path: dir, audit_dir: audit}} <- Transport.binding_for(ns, :current),
         {:ok, next} <-
           Transport.retire_independent_namespace(dir, gen, audit, opts[:operation_id], at) do
      {:ok,
       %{
         "host_id" => c.host,
         "namespace_id" => hex(ns),
         "generation" => gen,
         "operation_id" => hex(opts[:operation_id]),
         "successor_generation" => hex(next)
       }}
    else
      {:error, _} = e -> e
      _ -> invalid()
    end
  end

  defp execute(c, cmd, opts, at, _, _) do
    {ns, action} =
      case cmd do
        {:reclaim, ns, sid, gen} -> {ns, {:reclaim, sid, gen, opts[:operation_id], opts[:reason]}}
        {:resume_maintenance, ns, gen} -> {ns, {:resume, gen}}
        {:inspect, ns, id} -> {ns, {:inspect, id}}
        {action, ns} -> {ns, action}
      end

    Transport.manage(c.host, ns, action, at)
  end

  defp hex(b), do: Base.encode16(b, case: :lower)

  def start_independent(handle, raw, opts \\ []) do
    with {:ok, timeout} <- independent_timeout(opts),
         do: independent_operation(handle, {:independent_start, raw}, timeout)
  end

  def reconcile_start(handle, opts \\ []) do
    with {:ok, timeout} <- independent_timeout(opts),
         do: independent_operation(handle, :reconcile_start, timeout)
  end

  defp independent_operation(%Handle{} = h, op, timeout) do
    case Registry.lookup(@registry, Handle.key(h)) do
      [{_, {^h, _, anchor}}] ->
        case call(h, op, timeout) do
          {:error, %Error{code: code} = e}
          when code in [:timeout, :guardian_lost, :not_found, :transport_down] and
                 e.operation_id in [nil, false] ->
            {:error,
             %{
               Error.new(:outcome_unknown, :start, :reconcile)
               | session_id: h.id,
                 operation_id: anchor.operation_id
             }}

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

  def renew(handle, n, opts) do
    with {:ok, timeout} <- independent_timeout(opts), do: call(handle, {:renew, n}, timeout)
  end

  def disconnect_independent(handle), do: call(handle, :disconnect_independent)

  defp independent_connect(anchor, mode, claim, deadline, ticket) do
    h = anchor.handle
    key = Handle.key(h)
    op = {:claim, mode, claim}

    case Registry.lookup(@registry, key) do
      [{pid, {^h, slots, ^anchor}}] when mode == :recover ->
        Session.submit(pid, slots, op, {:deadline, deadline})

      [] ->
        config = %{
          handle: h,
          anchor: anchor,
          lifetime: :independent,
          owner_death: :detach,
          spec_digest: anchor.digest,
          start_deadline: deadline,
          endpoint: claim.endpoint,
          remote: claim.client.route != :local
        }

        with :ok <- Namespace.put_start(ticket, config),
             {:ok, pid} <- start_session(ticket),
             [{^pid, {^h, slots, ^anchor}}] <- Registry.lookup(@registry, key) do
          Session.submit(pid, slots, op, {:deadline, deadline})
        else
          {:error, _} = e -> e
          _ -> unavailable()
        end

      _ ->
        {:error, Error.new(:session_exists, :attach, :reconcile)}
    end
  rescue
    ArgumentError -> unavailable()
  catch
    :exit, _ -> unavailable()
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

  def reconcile, do: GenServer.call(SubInd.Runtime.Ledger, :admission)

  def local_admission, do: GenServer.call(SubInd.Runtime.Ledger, :admission)

  def unbind({__MODULE__, _, _, _binding, {owner, ref}})
      when owner == self() and is_reference(ref) do
    Process.demonitor(ref, [:flush])
    :ok
  end

  def unbind(_), do: {:error, Error.new(:invalid_spec, :request)}

  def bind(%Handle{} = h) do
    case Registry.lookup(@registry, Handle.key(h)) do
      [{pid, {^h, table, anchor}}] ->
        case :ets.lookup(table, :generation) do
          [{_, gen}] ->
            {:ok,
             {__MODULE__, pid, table, {gen, anchor.operation_id}, {self(), Process.monitor(pid)}}}

          _ ->
            unavailable()
        end

      _ ->
        {:error, Error.new(:stale_attachment, :request, :safe)}
    end
  rescue
    ArgumentError -> unavailable()
  end

  def bind(_), do: {:error, Error.new(:invalid_spec, :request)}

  def submit({__MODULE__, pid, table, {_gen, _} = binding, {owner, monitor}}, command, opts)
      when owner == self() and is_reference(monitor) do
    command =
      case command do
        {:start, raw} -> {:independent_start, raw}
        :disconnect -> :disconnect_independent
        :reconcile_start -> :reconcile_start
        {:renew, _} = op -> op
        op -> SubCore.Slots.normalize(op)
      end

    with {:ok, op} <- Core.operation(command),
         do: SubCore.Slots.async({pid, table}, {:bound, binding, op}, opts)
  end

  def submit(_, _, _), do: {:error, Error.new(:invalid_spec, :request)}

  def call(handle, op, timeout \\ @timeout)

  def call(
        %Handle{namespace: <<_::128>>, id: <<_::128>>, incarnation: <<_::128>>} = h,
        op,
        timeout
      ) do
    with {:ok, op} <- Core.operation(op) do
      case Registry.lookup(@registry, Handle.key(h)) do
        [{pid, {^h, slots, _anchor}}] ->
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
  defp independent_timeout([deadline: _] = opts) do
    with {:ok, at} <- SubCore.Slots.deadline(opts),
         :ok <- if(at - System.monotonic_time(:millisecond) > 60_000, do: invalid(), else: :ok),
         do: {:ok, {:deadline, at}}
  end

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
