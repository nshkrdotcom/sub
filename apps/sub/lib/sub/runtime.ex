defmodule Sub.Runtime do
  import Kernel, except: [spawn: 3]
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract, Sub.Core, Sub.Transport], exports: []
  alias Sub.Contract.{Capabilities, Error, Handle, RecoveryEntry}
  alias Sub.Runtime.{Namespace, Session, Recover, RecoveryCoordinator}
  alias Sub.{Core, Transport}
  @registry Sub.Runtime.Registry
  @supervisor Sub.Runtime.SessionSupervisor
  @timeout 5000
  def start_link(_) do
    children = [
      {Registry, keys: :unique, name: @registry},
      Namespace,
      {DynamicSupervisor, strategy: :one_for_one, name: @supervisor},
      {Task.Supervisor, name: Sub.Runtime.TaskSupervisor, max_children: 64},
      {RecoveryCoordinator, Application.get_env(:sub, :state_dir)}
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: Sub.Runtime.Supervisor)
  end

  def capabilities(opts) do
    case Keyword.get(opts, :transport, Application.get_env(:sub, :transport, :port)) do
      :nif ->
        {:error, Error.new(:nif_unavailable, :transport_selection, :never, %{reason: :deferred})}

      v when v in [:port, :auto] ->
        with {:ok, m} <- Transport.probe(), do: {:ok, Capabilities.from_wire(m)}

      _ ->
        {:error, Error.new(:invalid_spec, :transport_selection)}
    end
  end

  def spawn(exe, args, opts) do
    started = System.monotonic_time()

    result =
      with {:ok, timeout} <- timeout(opts),
           {:ok, spec} <- Core.validate(exe, args, opts, context()),
           {:ok, config} <- config(spec, timeout),
           {:ok, _pid} <- start_session(config) do
        call(config.handle, :start, timeout)
      end

    {outcome, stage} =
      case result do
        {:ok, _} -> {:ok, :spawn}
        {:error, %Error{code: code, stage: stage}} -> {code, stage}
      end

    :telemetry.execute([:sub, :spawn, :stop], %{duration: System.monotonic_time() - started}, %{
      platform: if(match?({:win32, _}, :os.type()), do: :windows, else: :linux),
      outcome: outcome,
      stage: stage,
      credential_mode: credential_mode(opts)
    })

    result
  end

  defp credential_mode(opts) do
    if Keyword.keyword?(opts) do
      case Keyword.get(opts, :credentials, :current) do
        :current -> :current
        {:unix, _, _} -> :unix
        {:windows, _} -> :windows_token
        _ -> :invalid
      end
    else
      :invalid
    end
  end

  defp context do
    %{
      owner: self(),
      id: :crypto.strong_rand_bytes(16),
      cwd: File.cwd!(),
      env: System.get_env(),
      windows: match?({:win32, _}, :os.type()),
      state_dir: Application.get_env(:sub, :state_dir),
      recovery_capacity: Application.get_env(:sub, :recovery_capacity),
      unix_credentials: Application.get_env(:sub, :unix_credentials, []),
      windows_credentials: Application.get_env(:sub, :windows_credentials, []),
      transport: Application.get_env(:sub, :transport, :port)
    }
  end

  defp config(%{lifetime: :terminate_on_vm_exit} = spec, _) do
    handle = %Handle{
      namespace: Namespace.id(),
      id: spec.session_id,
      incarnation: :crypto.strong_rand_bytes(16)
    }

    {:ok,
     %{
       handle: handle,
       lifetime: spec.lifetime,
       state_dir: nil,
       spec: spec,
       owner_death: spec.owner_death
     }}
  end

  defp config(%{lifetime: :recover} = spec, timeout) do
    with {:ok, h, secret} <-
           Recover.launch(spec.state_dir, spec.session_id, timeout, spec.namespace_capacity) do
      {:ok,
       %{
         handle: h,
         lifetime: :recover,
         state_dir: spec.state_dir,
         secret: secret,
         spec: spec,
         owner_death: spec.owner_death
       }}
    end
  end

  defp start_session(config) do
    case DynamicSupervisor.start_child(@supervisor, {Session, config}) do
      {:ok, p} -> {:ok, p}
      {:error, %Error{} = e} -> {:error, e}
      {:error, _} -> {:error, Error.new(:busy, :spawn, :safe)}
    end
  end

  def call(%Handle{} = h, op, timeout \\ @timeout) do
    case Registry.lookup(@registry, {h.namespace, h.id}) do
      [{pid, {^h, slots}}] ->
        bounded_call(pid, slots, op, timeout)

      [{_, _}] ->
        {:error, Error.new(:outcome_unknown, :attach, :never, %{reason: :incarnation_mismatch})}

      [] ->
        {:error, Error.new(:not_found, :request)}
    end
  end

  defp bounded_call(pid, slots, op, timeout) do
    if :atomics.add_get(slots, 1, 1) > 64 do
      :atomics.sub(slots, 1, 1)
      {:error, Error.new(:busy, :request, :safe)}
    else
      deadline = System.monotonic_time(:millisecond) + timeout

      try do
        GenServer.call(pid, {:admitted, op, deadline}, timeout + 1000)
      catch
        :exit, {:timeout, _} -> {:error, Error.new(:timeout, :request, :reconcile)}
        :exit, _ -> {:error, Error.new(:guardian_lost, :request, :reconcile)}
      end
    end
  end

  def lookup(<<_::128>> = id) do
    local = Enum.find(local_handles(), &(&1.id == id))
    dir = Application.get_env(:sub, :state_dir)

    cond do
      local ->
        {:ok, local}

      is_binary(dir) ->
        with {:ok, %{"entries" => [e]}} <- Recover.inspect(dir, id),
             {:ok, h, _secret} <- Recover.identity(e),
             do: {:ok, h}

      true ->
        {:error, Error.new(:not_found, :recover)}
    end
  end

  def lookup(_), do: {:error, Error.new(:invalid_spec, :recover)}

  def attach(%Handle{} = h, opts) do
    with {:ok, timeout} <- timeout(opts) do
      deadline = System.monotonic_time(:millisecond) + timeout

      case call(h, {:attach, opts}, timeout) do
        {:error, %Error{code: :not_found}} ->
          # The direct namespace is VM-local. A forgotten or expired direct
          # handle must never enter discovery, even with a configured state dir.
          if h.namespace == Namespace.id() do
            {:error, Error.new(:not_found, :attach)}
          else
            attach_recovered(h, opts, deadline)
          end

        result ->
          result
      end
    end
  end

  defp attach_recovered(h, opts, deadline) do
    dir = Keyword.get(opts, :state_dir, Application.get_env(:sub, :state_dir))

    with {:ok, remaining} <- remaining(deadline),
         {:ok, %{"entries" => [e]}} <- Recover.inspect(dir, h.id, remaining),
         {:ok, ^h, secret} <- Recover.identity(e),
         :ok <- ensure_session(h, dir, secret),
         {:ok, remaining} <- remaining(deadline) do
      call(h, {:attach, opts}, remaining)
    else
      {:ok, _, _} ->
        {:error, Error.new(:outcome_unknown, :attach, :never, %{reason: :incarnation_mismatch})}

      {:error, _} = e ->
        e

      _ ->
        {:error, Error.new(:not_found, :attach)}
    end
  end

  defp ensure_session(h, dir, secret) do
    case start_session(%{handle: h, lifetime: :recover, state_dir: dir, secret: secret}) do
      {:ok, _} ->
        :ok

      {:error, %Error{code: :session_exists}} = error ->
        case Registry.lookup(@registry, {h.namespace, h.id}) do
          [{_, {^h, _}}] -> :ok
          _ -> error
        end

      error ->
        error
    end
  end

  defp remaining(deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :recover, :safe)}
    end
  end

  def local_handles do
    Registry.select(@registry, [{{{:"$1", :"$2"}, :_, {:"$3", :_}}, [], [:"$3"]}])
    |> Enum.filter(&is_struct(&1, Handle))
  end

  def list(opts) do
    dir = Keyword.get(opts, :state_dir, Application.get_env(:sub, :state_dir))

    read_only = Keyword.get(opts, :read_only, false)

    with {:ok, timeout} <- timeout(opts),
         true <- is_boolean(read_only) || {:error, Error.new(:invalid_spec, :validation)},
         {:ok, report} <- if(dir, do: Recover.report(dir, timeout, read_only), else: {:ok, nil}) do
      if read_only do
        {:ok, if(report, do: report.entries, else: [])}
      else
        list_local(report, timeout)
      end
    end
  end

  defp list_local(report, timeout) do
    direct = Namespace.id()
    native = if report, do: report.namespace, else: nil

    local =
      local_handles()
      |> Enum.filter(&(&1.namespace == direct or &1.namespace == native))
      |> Enum.map(fn h ->
        case call(h, :list_observation, timeout) do
          {:ok, s} ->
            outcome =
              cond do
                s.phase == :finalized and s.final != nil -> :finished
                s.phase in [:running, :finalizing] -> :running
                true -> :outcome_unknown
              end

            %RecoveryEntry{
              id: h.id,
              incarnation: h.incarnation,
              outcome: outcome,
              snapshot: s,
              result: s.final,
              cleanup: s.cleanup,
              freshness: s.freshness,
              attachment: if(s.attached?, do: :attached, else: :detached)
            }

          {:error, e} ->
            %RecoveryEntry{
              id: h.id,
              incarnation: h.incarnation,
              outcome: :unreachable,
              reason: e.code,
              freshness: :stale,
              attachment: :unknown
            }
        end
      end)

    {current, stale} = Enum.split_with(local, &(&1.freshness == :authoritative))
    entries = if report, do: report.entries, else: []

    {:ok,
     Enum.uniq_by(current ++ entries ++ stale, fn entry ->
       if entry.id, do: {entry.id, entry.incarnation}, else: entry.record_key
     end)}
  end

  def recover(opts) do
    started = System.monotonic_time()

    result =
      with {:ok, timeout} <- timeout(opts),
           read_only = Keyword.get(opts, :read_only, false),
           true <-
             (is_boolean(read_only) and is_boolean(Keyword.get(opts, :takeover, false))) ||
               {:error, Error.new(:invalid_spec, :recover)},
           dir = Keyword.get(opts, :state_dir, Application.get_env(:sub, :state_dir)),
           deadline = System.monotonic_time(:millisecond) + timeout,
           {:ok, report} <- Recover.report(dir, timeout, read_only) do
        if read_only do
          {:ok, report}
        else
          entries = recover_entries(report, dir, opts, deadline)
          {:ok, %{report | entries: entries}}
        end
      end

    counts =
      case result do
        {:ok, report} -> Enum.frequencies_by(report.entries, & &1.outcome)
        {:error, _} -> %{}
      end

    :telemetry.execute(
      [:sub, :recovery, :stop],
      Map.put(counts, :duration, System.monotonic_time() - started),
      %{outcome: if(match?({:ok, _}, result), do: :ok, else: :error)}
    )

    result
  end

  # Discovery and attachment share a deadline. Do not use a new full timeout
  # per record or let a large retained namespace create unbounded tasks.
  defp recover_entries(report, dir, opts, deadline) do
    stream =
      Task.Supervisor.async_stream_nolink(
        Sub.Runtime.TaskSupervisor,
        report.entries,
        fn entry ->
          remaining = deadline - System.monotonic_time(:millisecond)

          if remaining > 0 do
            recover_entry(entry, report.namespace, dir, opts, remaining)
          else
            recovery_timeout(entry)
          end
        end,
        max_concurrency: 8,
        timeout: max(1, deadline - System.monotonic_time(:millisecond)),
        on_timeout: :kill_task
      )

    Enum.zip_with(report.entries, stream, fn
      _entry, {:ok, observed} -> observed
      entry, {:exit, _} -> recovery_timeout(entry)
    end)
  end

  defp recovery_timeout(%RecoveryEntry{outcome: outcome} = entry)
       when outcome in [:running, :finished, :unreachable],
       do: %{entry | reason: :timeout}

  defp recovery_timeout(entry), do: entry

  defp recover_entry(
         %RecoveryEntry{outcome: outcome, id: id, incarnation: inc} = entry,
         namespace,
         dir,
         opts,
         timeout
       )
       when outcome in [:running, :finished, :unreachable] and is_binary(id) and is_binary(inc) do
    h = %Handle{namespace: namespace, id: id, incarnation: inc}
    deadline = System.monotonic_time(:millisecond) + timeout

    # A local controller or retained reader may itself hold the session lock.
    # Query its authenticated connection before attempting any replacement attach.
    case call(h, :recovery_observation, timeout) do
      {:ok, status} ->
        recover_observed(entry, status)

      {:error, _}
      when outcome in [:running, :finished] or entry.reason == "compatible_helper_required" ->
        if entry.attachment == :attached and not Keyword.get(opts, :takeover, false) do
          %{entry | reason: :attachment_busy}
        else
          remaining = deadline - System.monotonic_time(:millisecond)

          if remaining > 0 do
            case attach(h, Keyword.merge(opts, state_dir: dir, owner: nil, timeout: remaining)) do
              {:ok, status} -> recover_observed(entry, status)
              {:error, e} -> %{entry | reason: e.code}
            end
          else
            recovery_timeout(entry)
          end
        end

      {:error, _} ->
        entry
    end
  end

  defp recover_entry(entry, _namespace, _dir, _opts, _timeout), do: entry

  defp recover_observed(entry, %Sub.Contract.Status{} = status) do
    {outcome, reason} =
      case status do
        %{phase: :finalized, final: %Sub.Contract.Result{}} -> {:finished, nil}
        %{phase: phase} when phase in [:running, :finalizing] -> {:running, nil}
        _ -> {:outcome_unknown, :preparing}
      end

    %{
      entry
      | outcome: outcome,
        reason: if(status.maintenance_only?, do: :maintenance_only, else: reason),
        snapshot: status,
        result: status.final,
        freshness: status.freshness,
        cleanup: status.cleanup,
        attachment: :attached
    }
  end

  def monitor_call(ref, op) do
    case Registry.lookup(@registry, {:monitor, ref}) do
      [{_, h}] -> call(h, op)
      [] -> :ok
    end
  end

  def timeout(opts) when is_list(opts) do
    t = Keyword.get(opts, :timeout, @timeout)

    if is_integer(t) and t > 0 and t <= 60_000,
      do: {:ok, t},
      else: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :timeout})}
  end

  def timeout(_), do: {:error, Error.new(:invalid_spec, :validation)}
end
