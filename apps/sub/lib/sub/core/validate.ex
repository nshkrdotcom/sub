defmodule Sub.Core.Validate do
  @moduledoc false
  alias Sub.Contract.{Error, SpawnSpec}

  @common_options ~w(session_id cwd env env_mode launcher stdin stdout stderr containment deadline_ms idle_timeout_ms cancel_plan drain_timeout_ms output required_capabilities)a
  @direct_options @common_options ++ ~w(owner owner_death transport timeout)a
  @run_keys ~w(cwd env env_mode launcher containment)a
  def run_options(opts) do
    with true <- Keyword.keyword?(opts),
         keys = Keyword.keys(opts),
         true <- Enum.uniq(keys) == keys,
         [] <- keys -- (@run_keys ++ [:input, :timeout, :max_input_bytes, :max_output_bytes]),
         limit when limit in 0..67_108_864 <- opts[:max_input_bytes],
         cap when cap in 0..67_108_864 <- opts[:max_output_bytes],
         timeout when timeout in 1..60_000 <- opts[:timeout],
         bytes when is_binary(bytes) and byte_size(bytes) <= limit <-
           Keyword.get(opts, :input, <<>>) do
      {:ok, Keyword.take(opts, @run_keys), compact(bytes), cap, timeout}
    else
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  def validate(executable, args, opts, ctx) do
    with {:ok, spec, digest, _} <- encode_spec(executable, args, opts, ctx),
         do: {:ok, spec, digest}
  end

  def encode_spec(executable, args, opts, ctx) do
    lifetime = Map.get(ctx, :lifetime, :terminate_on_vm_exit)
    keys = if lifetime == :independent, do: @common_options, else: @direct_options
    owner = if lifetime == :independent, do: nil, else: ctx.owner

    with true <- lifetime in [:terminate_on_vm_exit, :independent],
         true <- Keyword.keyword?(opts) and length(opts) <= length(keys),
         true <- Enum.uniq(Keyword.keys(opts)) == Keyword.keys(opts),
         true <- Enum.all?(Keyword.keys(opts), &(&1 in keys)),
         true <-
           text?(executable) and executable != "" and is_list(args) and length(args) <= 4096 and
             Enum.all?(args, &text?/1),
         {:ok, :port} <- transport(Keyword.get(opts, :transport, ctx.transport)),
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
         {:ok, owner_death} <-
           choice(
             Keyword.get(
               opts,
               :owner_death,
               if(lifetime == :independent, do: :detach, else: :terminate)
             ),
             if(lifetime == :independent, do: [:detach], else: [:detach, :terminate])
           ),
         {:ok, io} <- io_options(opts),
         {:ok, deadline} <- duration(Keyword.get(opts, :deadline_ms, :infinity)),
         {:ok, idle} <- duration(Keyword.get(opts, :idle_timeout_ms, :infinity)),
         {:ok, drain} <- duration(Keyword.get(opts, :drain_timeout_ms, 5000), 60_000),
         {:ok, plan} <-
           cancel_plan(Keyword.get(opts, :cancel_plan, interrupt: 2000, terminate: 5000, kill: 0)),
         {:ok, output} <- output(Keyword.get(opts, :output, %{}), io),
         true <-
           is_nil(Keyword.get(opts, :session_id)) or
             match?(<<_::128>>, Keyword.get(opts, :session_id)),
         true <-
           is_pid(Keyword.get(opts, :owner, owner)) or
             is_nil(Keyword.get(opts, :owner, owner)),
         {:ok, required} <- required_capabilities(Keyword.get(opts, :required_capabilities, [])),
         true <- independent_policy?(lifetime, opts, deadline, output, io, required) do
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
          required_capabilities: required
        })

      with {:ok, native, digest, encoded} <- bounded_native(native) do
        {:ok,
         %SpawnSpec{
           session_id: compact(Keyword.get(opts, :session_id, ctx.id) || ctx.id),
           lifetime: lifetime,
           owner: Keyword.get(opts, :owner, owner),
           owner_death: owner_death,
           native: native
         }, digest, encoded}
      end
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  defp independent_policy?(:terminate_on_vm_exit, _, _, _, _, _), do: true

  defp independent_policy?(:independent, opts, deadline, output, io, required) do
    layout =
      case {io.stdout, io.stderr, output.overflow} do
        {:discard, :discard, :block} -> true
        {:discard, :capture, :drop_oldest} -> true
        {_, _, :block} -> is_integer(deadline)
        _ -> false
      end

    layout and Keyword.has_key?(opts, :deadline_ms) and
      (is_nil(deadline) or deadline <= 86_400_000) and required == [] and
      match?(<<_::128>>, Keyword.get(opts, :session_id)) and
      Keyword.has_key?(opts, :drain_timeout_ms) and
      match?(%{bytes: _, overflow: _, retention_ms: _}, Keyword.get(opts, :output)) and
      output.retention_ms <= 60_000
  end

  # Leave space for the START envelope. Count raw strings before encoding,
  # then reject the actual encoded size. Compact accepted sub-binaries so an
  # admitted config cannot retain an arbitrarily large caller allocation.
  @max_start_bytes 245_504
  defp bounded_native(native) do
    if text_bytes(native) <= @max_start_bytes do
      encoded = JSON.encode!(native)

      if byte_size(encoded) <= @max_start_bytes do
        digest = :crypto.hash(:sha256, encoded) |> Base.encode16(case: :lower)
        {:ok, compact(native), digest, encoded}
      else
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
  def operation(op) when op in [:start, :status, :detach, :forget, :monitor],
    do: {:ok, op}

  # Private commands are still admitted through the bounded Session slots.
  def operation({:independent_connect, mode} = op) when mode in [:initial, :recover],
    do: {:ok, op}

  def operation(:reconcile_start), do: {:ok, :reconcile_start}

  def operation({:independent_start, raw})
      when is_binary(raw) and byte_size(raw) in 1..@max_start_bytes,
      do: {:ok, {:independent_start, compact(raw)}}

  def operation(:disconnect_independent), do: {:ok, :disconnect_independent}

  def operation({:wait, scope} = op) when scope in [:root, :final], do: {:ok, op}

  def operation({kind, <<_::128>> = id}) when kind in [:op_status, :await_write],
    do: {:ok, {kind, :binary.copy(id)}}

  def operation({:read, channel, cursor, size} = op)
      when channel in [:stdout, :stderr] and is_integer(cursor) and cursor in 0..@max_cursor and
             is_integer(size) and size in 1..131_072,
      do: {:ok, op}

  def operation({:ack, channel, cursor} = op)
      when channel in [:stdout, :stderr] and is_integer(cursor) and cursor in 0..@max_cursor,
      do: {:ok, op}

  def operation({:ack_monitor, ref, seq} = op)
      when is_reference(ref) and is_integer(seq) and seq in 0..@max_cursor,
      do: {:ok, op}

  def operation({:demonitor, ref} = op) when is_reference(ref), do: {:ok, op}

  def operation({:attach, opts}) do
    with {:ok, opts} <- request_options(opts, [:owner, :timeout]), do: {:ok, {:attach, opts}}
  end

  def operation({:write, bytes, opts})
      when is_binary(bytes) and byte_size(bytes) in 1..65_536 do
    with {:ok, opts} <- request_options(opts, [:op_id, :expected_offset, :timeout]),
         do: {:ok, {:write, compact(bytes), opts}}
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
  def options(:capabilities, opts), do: request_options(opts, [:transport], :transport_selection)

  defp request_options(opts, keys, stage \\ :request) do
    if Keyword.keyword?(opts) and length(opts) <= length(keys) and
         Enum.uniq(Keyword.keys(opts)) == Keyword.keys(opts) and
         Enum.all?(opts, fn
           {:scope, value} when stage == :wait -> value in [:root, :final]
           {key, value} -> key in keys and request_value?(key, value)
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

  defp request_value?(:max_bytes, v), do: is_integer(v) and v in 1..131_072
  defp request_value?(:cursor, v), do: is_integer(v) and v in 0..@max_cursor
  defp request_value?(:ack, v), do: v in [:manual, :on_next]
  defp request_value?(:transport, v), do: v == :port
  defp request_value?(:owner, value), do: is_pid(value) or is_nil(value)
  defp request_value?(:op_id, value), do: match?(<<_::128>>, value)
  defp request_value?(:expected_offset, value), do: is_integer(value) and value in 0..@max_cursor
  defp request_value?(:scope, value), do: value == :containment
  defp request_value?(:timeout, value), do: is_integer(value) and value in 1..60_000

  defp compact(bytes) when is_binary(bytes) do
    if :binary.referenced_byte_size(bytes) > byte_size(bytes),
      do: :binary.copy(bytes),
      else: bytes
  end

  defp compact(value) when is_map(value), do: Map.new(value, fn {k, v} -> {k, compact(v)} end)
  defp compact(value) when is_list(value), do: Enum.map(value, &compact/1)
  defp compact(value), do: value

  defp text?(s), do: is_binary(s) and String.valid?(s) and :binary.match(s, <<0>>) == :nomatch
  defp choice(v, set), do: if(v in set, do: {:ok, v}, else: :error)

  defp transport(:port), do: {:ok, :port}
  defp transport(_), do: {:error, Error.new(:invalid_spec, :transport_selection)}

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

  # One ordered representation, independent of the control object key limit.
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

  defp output(m, io) when is_map(m) do
    discard = io.stdout == :discard and io.stderr == :discard
    bytes = Map.get(m, :bytes, @reservation)
    overflow = Map.get(m, :overflow, :terminate)
    retention_ms = Map.get(m, :retention_ms, 86_400_000)

    if Enum.all?(Map.keys(m), &(&1 in [:bytes, :overflow, :retention_ms])) and
         is_integer(bytes) and bytes in 0..@reservation and (bytes > 0 or discard) and
         overflow in [:terminate, :block, :drop_oldest] and
         is_integer(retention_ms) and retention_ms in 1..2_592_000_000,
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
