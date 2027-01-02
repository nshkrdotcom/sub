defmodule SubCore.Parameters do
  @moduledoc false
  alias SubCore.Contract.Error
  require SubCore.Contract.Cursor, as: Cursor
  alias SubCore.Wire.Codec

  @common_options ~w(session_id cwd env env_mode launcher stdin stdout stderr containment deadline_ms idle_timeout_ms cancel_plan drain_timeout_ms output required_capabilities bootstrap)a
  def keys, do: @common_options

  @remote_options ~w(session_id stdin stdout stderr containment deadline_ms idle_timeout_ms cancel_plan drain_timeout_ms output required_capabilities bootstrap owner owner_death timeout trace)a
  @native_keys ~w(executable args cwd env containment stdin stdout stderr deadline_ms idle_timeout_ms drain_timeout_ms cancel_plan output_bytes retention_ms overflow required_capabilities bootstrap)
  @doc false
  def remote_options(opts) do
    with true <- valid_keys?(opts, @remote_options),
         {:ok, io} <- io_options(opts),
         {:ok, bootstrap} <- bootstrap(opts[:bootstrap]),
         {:ok, deadline} <- workload_duration(Keyword.get(opts, :deadline_ms, :infinity)),
         {:ok, idle} <- duration(Keyword.get(opts, :idle_timeout_ms, :infinity)),
         {:ok, drain} <- duration(Keyword.get(opts, :drain_timeout_ms, 5000), 60_000),
         {:ok, plan} <-
           cancel_plan(Keyword.get(opts, :cancel_plan, interrupt: 2000, terminate: 5000, kill: 0)),
         {:ok, output} <- output(Keyword.get(opts, :output, %{}), io),
         {:ok, required} <- required_capabilities(Keyword.get(opts, :required_capabilities, [])),
         true <- opts[:containment] in [nil, :root, :group, :strong],
         true <-
           is_nil(opts[:session_id]) or
             (match?(<<_::128>>, opts[:session_id]) and opts[:session_id] != <<0::128>>) do
      {:ok,
       Map.merge(io, %{
         containment: opts[:containment],
         bootstrap: bootstrap,
         deadline_ms: deadline,
         idle_timeout_ms: idle,
         drain_timeout_ms: drain,
         cancel_plan: plan,
         output_bytes: output.bytes,
         retention_ms: output.retention_ms,
         overflow: output.overflow,
         required_capabilities: required
       })}
    else
      {:error, %Error{}} = error -> error
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  @doc false
  def remote_native(value, args, opts) when is_map(value) do
    with true <- Enum.sort(Map.keys(value)) == Enum.sort(@native_keys),
         {:ok, requested} <- remote_options(opts),
         {:ok, encoded} <- Codec.encode(requested),
         {:ok, requested} <- Codec.decode(encoded),
         true <-
           Enum.all?(requested, fn {key, selected} ->
             (key == "containment" and is_nil(selected)) or value[key] == selected
           end),
         true <- value["args"] == args,
         env when is_list(env) <- value["env"],
         true <- Enum.all?(env, &match?([key, item] when is_binary(key) and is_binary(item), &1)),
         true <- length(env) == map_size(Map.new(env, fn [key, item] -> {key, item} end)),
         scope when scope in [:root, :group, :strong] <- scope_atom(value["containment"]),
         native_opts =
           Keyword.take(opts, @common_options)
           |> Keyword.put(:containment, scope)
           |> Keyword.put(:cwd, value["cwd"])
           |> Keyword.put(:env_mode, :replace)
           |> Keyword.put(:env, Map.new(env, fn [key, item] -> {key, item} end)),
         {:ok, native, digest, raw} <-
           native(value["executable"], args, native_opts, %{
             cwd: value["cwd"],
             env: %{},
             windows: scope == :strong
           }),
         {:ok, ^value} <- Codec.decode(raw) do
      {:ok, native, digest}
    else
      _ -> {:error, Error.new(:protocol_mismatch, :agent, :never)}
    end
  rescue
    _ -> {:error, Error.new(:protocol_mismatch, :agent, :never)}
  end

  def remote_native(_, _, _), do: {:error, Error.new(:protocol_mismatch, :agent, :never)}
  defp scope_atom("root"), do: :root
  defp scope_atom("group"), do: :group
  defp scope_atom("strong"), do: :strong
  defp scope_atom(_), do: nil

  # Each allowed key is consumed once. A repeated or unknown key remains.
  def valid_keys?(opts, allowed) do
    Keyword.keyword?(opts) and length(opts) <= length(allowed) and
      Keyword.keys(opts) -- allowed == []
  end

  def native(executable, args, opts, ctx) do
    with true <-
           text?(executable) and executable != "" and is_list(args) and length(args) <= 4096 and
             Enum.all?(args, &text?/1),
         {:ok, env} <-
           environment(
             Keyword.get(opts, :env_mode, :overlay),
             Keyword.get(opts, :env, %{}),
             ctx.env,
             ctx.windows
           ),
         {:ok, executable, args} <-
           launcher(Keyword.get(opts, :launcher, :direct), executable, args, ctx),
         {:ok, cwd} <- absolute(Keyword.get(opts, :cwd, ctx.cwd), ctx),
         {:ok, containment} <-
           choice(
             Keyword.get(opts, :containment, if(ctx.windows, do: :strong, else: :root)),
             if(ctx.windows, do: [:strong], else: [:root, :group])
           ),
         {:ok, io} <- io_options(opts),
         {:ok, bootstrap} <- bootstrap(Keyword.get(opts, :bootstrap)),
         {:ok, deadline} <- workload_duration(Keyword.get(opts, :deadline_ms, :infinity)),
         {:ok, idle} <- duration(Keyword.get(opts, :idle_timeout_ms, :infinity)),
         {:ok, drain} <- duration(Keyword.get(opts, :drain_timeout_ms, 5000), 60_000),
         {:ok, plan} <-
           cancel_plan(Keyword.get(opts, :cancel_plan, interrupt: 2000, terminate: 5000, kill: 0)),
         {:ok, output} <- output(Keyword.get(opts, :output, %{}), io),
         true <-
           is_nil(Keyword.get(opts, :session_id)) or
             match?(<<_::128>>, Keyword.get(opts, :session_id)),
         {:ok, required} <- required_capabilities(Keyword.get(opts, :required_capabilities, [])) do
      native =
        Map.merge(io, %{
          executable: executable,
          args: args,
          cwd: cwd,
          env: wire_environment(env),
          containment: containment,
          deadline_ms: deadline,
          idle_timeout_ms: idle,
          drain_timeout_ms: drain,
          cancel_plan: plan,
          output_bytes: output.bytes,
          retention_ms: output.retention_ms,
          overflow: output.overflow,
          required_capabilities: required,
          bootstrap: bootstrap
        })

      bounded_native(Map.merge(native, Map.get(ctx, :native_fields, %{})))
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  # Leave space for the START envelope. Count raw strings before encoding,
  # then reject the actual encoded size. Compact accepted sub-binaries so an
  # admitted config cannot retain an arbitrarily large caller allocation.
  @max_start_bytes 245_504
  defp bounded_native(native) do
    if text_bytes(native) <= @max_start_bytes do
      case Codec.encode(native) do
        {:ok, encoded} when byte_size(encoded) <= @max_start_bytes ->
          digest = :crypto.hash(:sha256, encoded) |> Base.encode16(case: :lower)
          {:ok, compact(native), digest, encoded}

        _ ->
          start_size_error()
      end
    else
      start_size_error()
    end
  end

  defp start_size_error,
    do: {:error, Error.new(:invalid_spec, :validation, :never, %{field: :start_size})}

  defp text_bytes(value) when is_binary(value), do: byte_size(value)
  defp text_bytes(value) when is_map(value), do: text_bytes(Map.values(value))
  defp text_bytes(value) when is_list(value), do: Enum.reduce(value, 0, &(&2 + text_bytes(&1)))
  defp text_bytes(_), do: 0

  # Validate the bounded request representation before placing it in ETS.
  # In particular do not retain arbitrary keyword values, or tiny sub-binaries
  # referencing a caller's large allocation.
  @max_cursor 18_446_744_073_709_551_615
  def operation(op) when op in [:status, :forget, :monitor], do: {:ok, op}
  def operation({:wait, scope} = op) when scope in [:root, :final], do: {:ok, op}

  def operation({kind, <<_::128>> = id}) when kind in [:op_status, :await_write],
    do: {:ok, {kind, :binary.copy(id)}}

  def operation({:read, channel, cursor, size} = op)
      when channel in [:stdout, :stderr] and Cursor.credit(cursor, size),
      do: {:ok, op}

  def operation({:ack, channel, cursor} = op)
      when channel in [:stdout, :stderr] and is_integer(cursor) and cursor in 0..@max_cursor,
      do: {:ok, op}

  def operation({:ack_monitor, ref, seq} = op)
      when is_reference(ref) and is_integer(seq) and seq in 0..@max_cursor,
      do: {:ok, op}

  def operation({:demonitor, ref} = op) when is_reference(ref), do: {:ok, op}

  def operation({:write, bytes, opts})
      when is_binary(bytes) do
    with {:ok, opts} <- request_options(opts, [:op_id, :expected_offset, :timeout]),
         true <- Cursor.chunk(Keyword.get(opts, :expected_offset, 0), byte_size(bytes)) do
      {:ok, {:write, compact(bytes), opts}}
    else
      false -> {:error, Error.new(:invalid_spec, :write)}
      error -> error
    end
  end

  def operation({:write, _, _}), do: {:error, Error.new(:invalid_spec, :write)}

  def operation({:close_stdin, opts}) do
    with {:ok, opts} <- request_options(opts, [:timeout]), do: {:ok, {:close_stdin, opts}}
  end

  def operation({:control, kind, opts}) when kind in [:kill, :cancel, :interrupt] do
    with {:ok, opts} <- request_options(opts, [:scope, :timeout]),
         do: {:ok, {:control, kind, opts}}
  end

  def operation(_), do: {:error, Error.new(:invalid_spec, :request)}

  def options(:read, opts), do: request_options(opts, [:timeout, :max_bytes], :read)

  def options(:stream, opts),
    do: request_options(opts, [:timeout, :max_bytes, :cursor, :ack], :stream)

  def options(:wait, opts), do: request_options(opts, [:timeout, :scope], :wait)

  def request_options(opts, keys, stage \\ :request) do
    if valid_keys?(opts, keys) and
         Enum.all?(opts, fn
           {:scope, value} when stage == :wait -> value in [:root, :final]
           {key, value} -> request_value?(key, value)
         end) do
      {:ok,
       Enum.map(opts, fn
         {:op_id, id} -> {:op_id, :binary.copy(id)}
         pair -> pair
       end)}
    else
      {:error, Error.new(:invalid_spec, stage)}
    end
  end

  defp request_value?(:max_bytes, v), do: Cursor.credit(0, v)
  defp request_value?(:cursor, v), do: is_integer(v) and v in 0..@max_cursor
  defp request_value?(:ack, v), do: v in [:manual, :on_next]
  defp request_value?(:owner, v), do: is_pid(v) or is_nil(v)
  defp request_value?(:op_id, value), do: match?(<<_::128>>, value)
  defp request_value?(:expected_offset, value), do: is_integer(value) and value in 0..@max_cursor
  defp request_value?(:scope, value), do: value == :containment
  defp request_value?(:timeout, value), do: is_integer(value) and value in 1..60_000

  def compact(bytes) when is_binary(bytes) do
    if :binary.referenced_byte_size(bytes) > byte_size(bytes),
      do: :binary.copy(bytes),
      else: bytes
  end

  def compact(value) when is_map(value), do: Map.new(value, fn {k, v} -> {k, compact(v)} end)
  def compact(value) when is_list(value), do: Enum.map(value, &compact/1)
  def compact(value), do: value

  defp text?(s), do: is_binary(s) and String.valid?(s) and :binary.match(s, <<0>>) == :nomatch
  defp choice(v, set), do: if(v in set, do: {:ok, v}, else: :error)

  defp absolute(path, ctx) do
    if text?(path) and absolute_path?(path, ctx.windows), do: {:ok, path}, else: :error
  end

  defp absolute_path?(path, false), do: String.starts_with?(path, "/")

  defp absolute_path?(path, true) do
    # Fully qualified drive or ordinary UNC share. Exclude device namespaces.
    Regex.match?(~r"\A(?:[A-Za-z]:[\\/]|[\\/]{2}(?![.?][\\/])[^\\/]+[\\/][^\\/]+)", path)
  end

  defp launcher(:direct, exe, args, ctx) do
    with {:ok, path} <- absolute(exe, ctx) do
      if ctx.windows and Regex.match?(~r/\.(?:cmd|bat|ps1)[. ]*\z/i, path),
        do: {:error, Error.new(:unsupported_launcher, :validation)},
        else: {:ok, path, args}
    end
  end

  defp launcher({:interpreter, path, template}, exe, args, ctx)
       when is_list(template) and length(template) <= 4096 do
    arg_count = length(args)

    expanded =
      Enum.reduce(template, 0, fn item, n -> n + if(item == :args, do: arg_count, else: 1) end)

    with true <- expanded <= 4096,
         {:ok, path, _} <- launcher(:direct, path, [], ctx),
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
       when is_map(env) and map_size(env) <= 4096 and mode in [:inherit, :overlay, :replace] do
    norm = fn k -> if windows, do: String.upcase(k), else: k end

    valid =
      valid_environment?(env)

    if valid and length(Enum.uniq_by(Map.keys(env), norm)) == map_size(env) and
         (mode != :inherit or map_size(env) == 0) do
      build_environment(mode, env, inherited, windows, norm)
    else
      :error
    end
  end

  defp environment(_, _, _, _), do: :error

  defp build_environment(mode, env, inherited, windows, norm) do
    base = base_environment(mode, inherited, windows)

    result =
      if windows do
        indexed = Map.new(base, fn {k, v} -> {String.upcase(k), {k, v}} end)

        env
        |> Enum.reduce(indexed, fn {k, v}, acc ->
          key = String.upcase(k)
          if is_nil(v), do: Map.delete(acc, key), else: Map.put(acc, key, {k, v})
        end)
        |> Map.values()
        |> Map.new()
      else
        Enum.reduce(env, base, fn {k, v}, acc ->
          if is_nil(v), do: Map.delete(acc, k), else: Map.put(acc, k, v)
        end)
      end

    if map_size(result) <= 4096 and
         Enum.all?(
           Map.keys(result),
           &(norm.(&1) not in ["SUB_BOOTSTRAP_FD", "SUB_BOOTSTRAP_HANDLE"])
         ) and
         Enum.all?(result, fn {k, v} -> environment_key?(k) and text?(v) end) do
      {:ok, result}
    else
      {:error, Error.new(:invalid_spec, :validation, :never, %{field: :env})}
    end
  end

  defp base_environment(:replace, _inherited, _windows), do: %{}

  defp base_environment(_mode, inherited, windows) do
    map = if is_function(inherited, 0), do: inherited.(), else: inherited

    if windows,
      do: Map.reject(map, fn {k, _} -> k == "" or String.contains?(k, "=") end),
      else: map
  end

  defp valid_environment?(env) do
    Enum.all?(env, fn {k, v} ->
      environment_key?(k) and (is_nil(v) or text?(v))
    end)
  end

  defp environment_key?(k), do: text?(k) and k != "" and not String.contains?(k, "=")

  # One ordered representation, independent of the control object key limit.
  defp wire_environment(env), do: Enum.map(Enum.sort(env), fn {k, v} -> [k, v] end)
  defp workload_duration(:infinity), do: {:ok, nil}
  defp workload_duration(n), do: duration(n, 86_400_000)
  defp bootstrap(nil), do: {:ok, nil}

  defp bootstrap(bytes) when is_binary(bytes) and byte_size(bytes) <= 4096,
    do: {:ok, %{bytes_hex: Base.encode16(bytes, case: :lower)}}

  defp bootstrap(_), do: :error
  defp duration(:infinity), do: {:ok, nil}
  defp duration(n), do: duration(n, 9_007_199_254_740_991)
  defp duration(n, max) when is_integer(n) and n > 0 and n <= max, do: {:ok, n}
  defp duration(_, _), do: :error

  defp io_options(opts) do
    case Keyword.fetch(opts, :terminal) do
      :error ->
        pipe_options(opts)

      {:ok, %{rows: rows, cols: cols} = grid}
      when map_size(grid) == 2 and rows in 1..32_767 and cols in 1..32_767 ->
        layout = %{stdin: :pipe, stdout: :capture, stderr: :merge}

        if Enum.all?(layout, &layout_match?(&1, opts)) do
          {:ok, Map.put(layout, :terminal, Map.put(grid, :revision, 1))}
        else
          :error
        end

      _ ->
        :error
    end
  end

  defp layout_match?({key, value}, opts), do: Keyword.get(opts, key, value) == value

  @doc false
  def pipe_output(opts) do
    with {:ok, io} <- pipe_options(opts), do: output(opts[:output], io)
  end

  defp pipe_options(opts) do
    with {:ok, stdin} <- choice(Keyword.get(opts, :stdin, :pipe), [:pipe, :closed]),
         {:ok, stdout} <- choice(Keyword.get(opts, :stdout, :capture), [:capture, :discard]),
         {:ok, stderr} <-
           choice(Keyword.get(opts, :stderr, :capture), [:capture, :discard, :merge]),
         true <- stderr != :merge or stdout == :capture do
      {:ok, %{stdin: stdin, stdout: stdout, stderr: stderr}}
    end
  end

  defp cancel_plan(plan) when is_list(plan) and length(plan) in 1..3 do
    if Enum.all?(plan, fn
         {s, n} -> s in [:interrupt, :terminate, :kill] and is_integer(n) and n in 0..60_000
         _ -> false
       end) and List.last(plan) == {:kill, 0} and
         Keyword.keys(plan) in [
           [:kill],
           [:interrupt, :kill],
           [:terminate, :kill],
           [:interrupt, :terminate, :kill]
         ] do
      {:ok, Enum.map(plan, fn {s, n} -> [s, n] end)}
    else
      :error
    end
  end

  defp cancel_plan(_), do: :error

  @reservation 64 * 1024 * 1024
  defp output(m, io) when is_map(m) do
    discard = io.stdout == :discard and io.stderr == :discard
    bytes = Map.get(m, :bytes, @reservation)
    overflow = Map.get(m, :overflow, :terminate)
    retention_ms = Map.get(m, :retention_ms, 86_400_000)

    if Enum.all?(Map.keys(m), &(&1 in [:bytes, :overflow, :retention_ms])) and
         bytes in 0..@reservation and (bytes > 0 or discard) and
         overflow in [:terminate, :block, :drop_oldest] and
         retention_ms in 1..2_592_000_000,
       do:
         {:ok,
          %{
            bytes: if(discard, do: 0, else: bytes),
            overflow: overflow,
            retention_ms: retention_ms
          }},
       else: :error
  end

  defp output(_, _), do: :error

  defp required_capabilities(entries) when is_list(entries) and length(entries) <= 32 do
    Enum.reduce_while(entries, {:ok, []}, fn
      {key, value}, {:ok, acc} when is_atom(key) ->
        if is_atom(value) or text?(value) or
             (is_integer(value) and value in -9_223_372_036_854_775_808..@max_cursor),
           do: {:cont, {:ok, [[key, value] | acc]}},
           else: {:halt, :error}

      key, {:ok, acc} when is_atom(key) ->
        {:cont, {:ok, [[key, true] | acc]}}

      _, _ ->
        {:halt, :error}
    end)
  end

  defp required_capabilities(_), do: :error
end
