defmodule Sub.Core.Validate do
  @moduledoc false
  alias Sub.Contract.{Error, SpawnSpec}

  @options ~w(session_id cwd env env_mode launcher io stdin stdout stderr lifetime state_dir namespace_capacity owner owner_death containment on_root_exit deadline_ms idle_timeout_ms cancel_plan drain_timeout_ms limits credentials output transport required_capabilities metadata cgroup_dir timeout)a
  def validate(executable, args, opts, ctx) do
    with true <- Keyword.keyword?(opts),
         true <- Enum.all?(Keyword.keys(opts), &(&1 in @options)),
         true <-
           text?(executable) and executable != "" and is_list(args) and length(args) <= 4096 and
             Enum.all?(args, &text?/1),
         {:ok, transport} <- transport(Keyword.get(opts, :transport, ctx.transport)),
         {:ok, lifetime} <-
           choice(Keyword.get(opts, :lifetime, :terminate_on_vm_exit), [
             :terminate_on_vm_exit,
             :recover
           ]),
         {:ok, dir} <- state_dir(lifetime, Keyword.get(opts, :state_dir, ctx.state_dir)),
         {:ok, capacity} <- namespace_capacity(lifetime, opts, ctx),
         {:ok, env} <-
           environment(
             Keyword.get(opts, :env_mode, :overlay),
             Keyword.get(opts, :env, %{}),
             ctx.env,
             ctx.windows
           ),
         {:ok, executable, args} <-
           launcher(Keyword.get(opts, :launcher, :direct), executable, args, ctx),
         {:ok, cwd} <- absolute(Keyword.get(opts, :cwd, ctx.cwd) || ctx.cwd, ctx),
         {:ok, containment} <-
           choice(Keyword.get(opts, :containment, :group), [:root, :group, :strong]),
         {:ok, policy} <-
           choice(Keyword.get(opts, :on_root_exit, :terminate_containment), [
             :terminate_containment,
             :wait_containment
           ]),
         {:ok, owner_death} <-
           choice(
             Keyword.get(
               opts,
               :owner_death,
               if(lifetime == :recover, do: :detach, else: :terminate)
             ),
             [:detach, :terminate]
           ),
         {:ok, io} <- io_options(opts),
         {:ok, deadline} <- duration(Keyword.get(opts, :deadline_ms, :infinity)),
         {:ok, idle} <- duration(Keyword.get(opts, :idle_timeout_ms, :infinity)),
         {:ok, drain} <- duration(Keyword.get(opts, :drain_timeout_ms, 5000), 60_000),
         {:ok, plan} <-
           cancel_plan(Keyword.get(opts, :cancel_plan, interrupt: 2000, terminate: 5000, kill: 0)),
         {:ok, output} <- output(Keyword.get(opts, :output, %{})),
         {:ok, credentials} <- credentials(Keyword.get(opts, :credentials, :current), ctx),
         :ok <- credential_io(credentials, io, opts),
         {:ok, limits} <- limits(Keyword.get(opts, :limits, %{})),
         true <-
           is_nil(Keyword.get(opts, :session_id)) or
             match?(<<_::128>>, Keyword.get(opts, :session_id)),
         true <-
           is_pid(Keyword.get(opts, :owner, ctx.owner)) or
             is_nil(Keyword.get(opts, :owner, ctx.owner)),
         {:ok, required} <- required_capabilities(Keyword.get(opts, :required_capabilities, [])),
         true <- metadata?(Keyword.get(opts, :metadata, %{})),
         true <-
           is_nil(Keyword.get(opts, :cgroup_dir)) or
             match?({:ok, _}, absolute(Keyword.get(opts, :cgroup_dir), ctx)) do
      native =
        Map.merge(io, %{
          executable: executable,
          args: args,
          cwd: cwd,
          env: wire_environment(env),
          containment: containment,
          on_root_exit: policy,
          deadline_ms: deadline,
          idle_timeout_ms: idle,
          drain_timeout_ms: drain,
          cancel_plan: plan,
          output_bytes: output.bytes,
          retention_ms: output.retention_ms,
          overflow: output.overflow,
          credentials: credentials,
          required_capabilities: required,
          limits: limits,
          cgroup_dir: Keyword.get(opts, :cgroup_dir),
          metadata: Keyword.get(opts, :metadata, %{})
        })

      {:ok,
       %SpawnSpec{
         executable: executable,
         args: args,
         cwd: cwd,
         env: env,
         session_id: Keyword.get(opts, :session_id, ctx.id) || ctx.id,
         lifetime: lifetime,
         state_dir: dir,
         namespace_capacity: capacity,
         transport: transport,
         owner: Keyword.get(opts, :owner, ctx.owner),
         owner_death: owner_death,
         native: native,
         required_capabilities: Keyword.get(opts, :required_capabilities, []),
         metadata: Keyword.get(opts, :metadata, %{})
       }}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  defp text?(s), do: is_binary(s) and String.valid?(s) and :binary.match(s, <<0>>) == :nomatch
  defp choice(v, set), do: if(v in set, do: {:ok, v}, else: :error)

  defp transport(:nif),
    do: {:error, Error.new(:nif_unavailable, :transport_selection, :never, %{reason: :deferred})}

  defp transport(v) when v in [:port, :auto], do: {:ok, :port}
  defp transport(_), do: {:error, Error.new(:invalid_spec, :transport_selection)}
  defp state_dir(:terminate_on_vm_exit, _), do: {:ok, nil}

  defp state_dir(:recover, s) when is_binary(s) do
    if text?(s) and absolute_path?(s),
      do: {:ok, s},
      else: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :state_dir})}
  end

  defp state_dir(:recover, _),
    do:
      {:error,
       Error.new(:invalid_spec, :validation, :never, %{field: :state_dir, reason: :required})}

  defp absolute_path?(s), do: String.starts_with?(s, "/") or Regex.match?(~r/^[A-Za-z]:[\\\/]/, s)
  defp absolute(s, _ctx), do: if(text?(s) and absolute_path?(s), do: {:ok, s}, else: :error)

  defp launcher(:direct, exe, args, ctx) do
    if ctx.windows and String.downcase(Path.extname(exe)) in [".cmd", ".bat", ".ps1"],
      do: {:error, Error.new(:unsupported_launcher, :validation)},
      else: {:ok, exe, args}
  end

  defp launcher({:interpreter, path, template}, exe, args, ctx) when is_list(template) do
    with {:ok, path} <- absolute(path, ctx),
         true <- Enum.all?(template, &(text?(&1) or &1 in [:executable, :args])) do
      {:ok, path,
       Enum.flat_map(template, fn
         :executable -> [exe]
         :args -> args
         s -> [s]
       end)}
    end
  end

  defp launcher(_, _, _, _), do: :error

  defp environment(mode, env, inherited, windows)
       when is_map(env) and mode in [:inherit, :overlay, :replace] do
    norm = fn k -> if windows, do: String.upcase(k), else: k end

    valid =
      Enum.all?(env, fn {k, v} ->
        environment_key?(k) and (is_nil(v) or text?(v))
      end)

    if valid and length(Enum.uniq(Enum.map(Map.keys(env), norm))) == map_size(env) and
         (mode != :inherit or map_size(env) == 0) do
      base =
        cond do
          mode == :replace -> %{}
          windows -> Map.reject(inherited, fn {k, _} -> k == "" or String.contains?(k, "=") end)
          true -> inherited
        end

      result =
        Enum.reduce(env, base, fn {k, v}, acc ->
          acc = Map.reject(acc, fn {key, _} -> norm.(key) == norm.(k) end)
          if is_nil(v), do: acc, else: Map.put(acc, k, v)
        end)

      if map_size(result) <= 4096 and
           Enum.all?(result, fn {k, v} -> environment_key?(k) and text?(v) end) do
        {:ok, result}
      else
        {:error, Error.new(:invalid_spec, :validation, :never, %{field: :env})}
      end
    else
      :error
    end
  end

  defp environment(_, _, _, _), do: :error
  defp environment_key?(k), do: text?(k) and k != "" and not String.contains?(k, "=")

  # Preserve small v1 maps; use ordered pairs for larger snapshots so the
  # JSON object's 128-key bound is not an accidental environment limit.
  defp wire_environment(env) when map_size(env) <= 128, do: env
  defp wire_environment(env), do: Enum.map(Enum.sort(env), fn {k, v} -> [k, v] end)
  defp duration(:infinity), do: {:ok, nil}
  defp duration(n), do: duration(n, 9_007_199_254_740_991)
  defp duration(n, max) when is_integer(n) and n > 0 and n <= max, do: {:ok, n}
  defp duration(_, _), do: :error

  defp io_options(opts) do
    with {:ok, stdin} <- choice(Keyword.get(opts, :stdin, :pipe), [:pipe, :closed]),
         {:ok, stdout} <- choice(Keyword.get(opts, :stdout, :capture), [:capture, :discard]),
         {:ok, stderr} <-
           choice(Keyword.get(opts, :stderr, :capture), [:capture, :discard, :merge]),
         true <- stderr != :merge or stdout == :capture do
      case Keyword.get(opts, :io, :pipes) do
        :pipes ->
          {:ok, %{stdin: stdin, stdout: stdout, stderr: stderr, terminal: nil}}

        {:terminal, %{rows: r, columns: c, echo: e}}
        when is_integer(r) and r in 1..32767 and is_integer(c) and c in 1..32767 and is_boolean(e) and
               stdin == :pipe and stdout == :capture and stderr == :capture ->
          {:ok,
           %{
             stdin: stdin,
             stdout: stdout,
             stderr: stderr,
             terminal: %{rows: r, columns: c, echo: e}
           }}

        _ ->
          :error
      end
    end
  end

  defp cancel_plan(plan) when is_list(plan) and length(plan) in 1..3 do
    if Enum.all?(plan, fn
         {s, n} -> s in [:interrupt, :terminate, :kill] and is_integer(n) and n in 0..60_000
         _ -> false
       end) and elem(List.last(plan), 0) == :kill do
      {:ok, Enum.map(plan, fn {s, n} -> [s, n] end)}
    else
      :error
    end
  end

  defp cancel_plan(_), do: :error

  @default_capacity %{bytes: 2 * 1024 * 1024 * 1024, max_active: 32, max_records: 256}
  @reservation 64 * 1024 * 1024

  def capacity(nil), do: {:ok, @default_capacity}

  def capacity(m) when is_map(m) do
    with true <- Enum.all?(Map.keys(m), &(&1 in [:bytes, :max_active, :max_records])),
         %{bytes: bytes, max_active: active, max_records: records} = policy <-
           Map.merge(@default_capacity, m),
         true <- is_integer(active) and is_integer(records) and is_integer(bytes),
         true <- active >= 1 and active <= records and records <= 1024,
         true <- bytes >= active * @reservation and bytes <= records * @reservation do
      {:ok, policy}
    else
      _ -> {:error, Error.new(:invalid_spec, :validation, :never, %{field: :namespace_capacity})}
    end
  end

  def capacity(_),
    do: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :namespace_capacity})}

  defp namespace_capacity(:terminate_on_vm_exit, opts, _ctx) do
    if Keyword.has_key?(opts, :namespace_capacity),
      do: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :namespace_capacity})},
      else: {:ok, nil}
  end

  defp namespace_capacity(:recover, opts, ctx),
    do: capacity(Keyword.get(opts, :namespace_capacity, Map.get(ctx, :recovery_capacity)))

  defp output(m) when is_map(m) do
    bytes = Map.get(m, :bytes, @reservation)
    overflow = Map.get(m, :overflow, :terminate)
    retention_ms = Map.get(m, :retention_ms, 86_400_000)

    if Enum.all?(Map.keys(m), &(&1 in [:bytes, :overflow, :retention_ms])) and
         is_integer(bytes) and bytes in 1..@reservation and
         overflow in [:terminate, :block, :drop_oldest] and
         is_integer(retention_ms) and retention_ms in 1..2_592_000_000,
       do: {:ok, %{bytes: bytes, overflow: overflow, retention_ms: retention_ms}},
       else: :error
  end

  defp output(_), do: :error
  defp credentials(:current, _ctx), do: {:ok, :current}

  defp credentials({:unix, %{uid: uid, gid: gid}, groups} = request, ctx)
       when is_integer(uid) and uid in 0..4_294_967_294 and is_integer(gid) and
              gid in 0..4_294_967_294 and is_list(groups) and length(groups) <= 65_536 do
    cond do
      not Enum.all?(groups, &(is_integer(&1) and &1 in 0..4_294_967_294)) ->
        :error

      ctx.windows or not is_list(Map.get(ctx, :unix_credentials, [])) or
          request not in Map.get(ctx, :unix_credentials, []) ->
        {:error, Error.new(:unsupported_capability, :validation, :never, %{field: :credentials})}

      true ->
        {:ok, %{uid: uid, gid: gid, groups: groups}}
    end
  end

  defp credentials(
         {:windows, %{pid: pid, creation_time: created, sid: sid} = identity} = request,
         ctx
       )
       when map_size(identity) == 3 and is_integer(pid) and pid in 1..4_294_967_295 and
              is_binary(created) and byte_size(created) in 1..20 and is_binary(sid) do
    valid_creation =
      case Integer.parse(created) do
        {n, ""} when n in 1..18_446_744_073_709_551_615 -> Integer.to_string(n) == created
        _ -> false
      end

    cond do
      not valid_creation or byte_size(sid) > 184 or not String.valid?(sid) or
          not Regex.match?(~r/\AS-1-[0-9]+(?:-[0-9]+){1,15}\z/, sid) ->
        :error

      not ctx.windows or not is_list(Map.get(ctx, :windows_credentials, [])) or
          request not in Map.get(ctx, :windows_credentials, []) ->
        {:error, Error.new(:unsupported_capability, :validation, :never, %{field: :credentials})}

      true ->
        {:ok, identity}
    end
  end

  defp credentials(_, _ctx),
    do: {:error, Error.new(:unsupported_capability, :validation, :never, %{field: :credentials})}

  defp credential_io(%{pid: _}, io, opts) do
    if is_nil(io.terminal) and Keyword.get(opts, :env_mode) == :replace,
      do: :ok,
      else:
        {:error,
         Error.new(:unsupported_capability, :validation, :never, %{
           field: :credentials,
           reason: :windows_token_requires_pipes_and_explicit_environment
         })}
  end

  defp credential_io(_, _, _), do: :ok

  defp required_capabilities(entries) when is_list(entries) and length(entries) <= 32 do
    Enum.reduce_while(entries, {:ok, []}, fn
      {key, value}, {:ok, acc}
      when is_atom(key) and (is_atom(value) or is_binary(value) or is_integer(value)) ->
        {:cont, {:ok, [[key, value] | acc]}}

      key, {:ok, acc} when is_atom(key) ->
        {:cont, {:ok, [[key, true] | acc]}}

      _, _ ->
        {:halt, :error}
    end)
  end

  defp required_capabilities(_), do: :error

  defp limits(m) when is_map(m) do
    if Enum.all?(m, fn {k, v} ->
         k in [:memory_bytes, :cpu_seconds, :pids] and is_integer(v) and
           v in 1..9_007_199_254_740_991
       end) do
      {:ok, m}
    else
      :error
    end
  end

  defp limits(_), do: :error

  defp metadata?(m) when is_map(m) do
    try do
      byte_size(JSON.encode!(m)) <= 4096
    rescue
      _ -> false
    end
  end

  defp metadata?(_), do: false
end
