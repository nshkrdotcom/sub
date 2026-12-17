defmodule Sub.Runtime.Recover do
  import Kernel, except: [inspect: 1, inspect: 2]
  @moduledoc false
  alias Sub.Contract.{Error, Handle, RecoveryReport}
  alias Sub.{Core, Transport}

  def launch(state_dir, id, timeout, capacity) do
    with {:ok, entry} <-
           Transport.admin(
             "launch",
             %{state_dir: state_dir, session_id: hex(id), capacity: capacity},
             timeout
           ),
         {:ok, handle, secret} <- identity(entry) do
      {:ok, handle, secret}
    end
  end

  def inspect(dir, id \\ nil, timeout \\ 5000)

  def inspect(dir, id, timeout) when is_binary(dir) do
    args = %{state_dir: dir, timeout_ms: timeout}
    args = if id, do: Map.merge(args, %{session_id: hex(id), read_only: true}), else: args
    Transport.admin("inspect", args, timeout)
  end

  def inspect(_, _, _),
    do:
      {:error,
       Error.new(:invalid_spec, :recover, :never, %{field: :state_dir, reason: :required})}

  # A targeted native reply contains bootstrap material. Only the validated
  # handle may leave this lookup, including on malformed or missing entries.
  def lookup(dir, id) do
    with {:ok, %{"entries" => [entry]}} when is_map(entry) <- inspect(dir, id),
         {:ok, %Handle{id: ^id} = handle, _secret} <- identity(entry) do
      {:ok, handle}
    else
      {:ok, %{"entries" => []}} -> {:error, Error.new(:not_found, :recover)}
      {:error, _} = error -> error
      _ -> {:error, Error.new(:protocol_mismatch, :recover, :never)}
    end
  end

  def identity(e) do
    with {:ok, <<_::128>> = namespace} <- decode(e["namespace_id"]),
         {:ok, <<_::128>> = id} <- decode(e["session_id"]),
         {:ok, <<_::128>> = incarnation} <- decode(e["incarnation"]),
         {:ok, <<_::256>> = secret} <- decode(e["secret"]) do
      {:ok, %Handle{namespace: namespace, id: id, incarnation: incarnation}, secret}
    else
      _ -> {:error, Error.new(:outcome_unknown, :recover, :reconcile)}
    end
  end

  def report(dir, timeout, read_only \\ false) do
    deadline = System.monotonic_time(:millisecond) + timeout

    with {:ok, diagnostics} when is_map(diagnostics) <- maintenance(dir, timeout, read_only),
         {:ok, <<_::128>> = ns} <- decode(diagnostics["namespace_id"]),
         {:ok, ^ns, entries} <- pages(dir, deadline, true, ns, nil, [], 0) do
      counts = Enum.frequencies_by(entries, & &1.outcome)
      outcomes = [:running, :finished, :never_started, :outcome_unknown, :lost, :unreachable]

      :telemetry.execute(
        [:sub, :recovery, :classify],
        Map.merge(Map.new(outcomes, &{&1, 0}), counts),
        %{}
      )

      {:ok, %RecoveryReport{namespace: ns, entries: entries, diagnostics: diagnostics}}
    else
      {:error, _} = error -> error
      _ -> {:error, Error.new(:protocol_mismatch, :recover, :never)}
    end
  end

  defp maintenance(dir, timeout, read_only) when is_binary(dir) do
    Transport.admin(
      "maintenance",
      %{state_dir: dir, timeout_ms: timeout, read_only: read_only},
      timeout
    )
  end

  defp maintenance(_, _, _),
    do: {:error, Error.new(:invalid_spec, :recover, :never, %{field: :state_dir})}

  # Native pages are lexically ordered by opaque record key, including
  # quarantine evidence. A single caller deadline covers the whole scan.
  # Never return a successful truncated report on timeout or malformed progress.
  defp pages(dir, deadline, read_only, namespace, continuation, acc, count) when is_binary(dir) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, Error.new(:timeout, :recover, :safe)}
    else
      args = %{
        state_dir: dir,
        timeout_ms: remaining,
        read_only: read_only,
        continuation: continuation
      }

      with {:ok, page} <- Transport.admin("inspect", args, remaining),
           {:ok, <<_::128>> = ns} <- decode(page["namespace_id"]),
           true <- is_nil(namespace) or ns == namespace,
           entries when is_list(entries) <- page["entries"],
           true <- length(entries) <= 16,
           true <- count + length(entries) <= 2048,
           true <- valid_page?(entries, continuation, page["continuation"], page["namespace_id"]) do
        acc = Enum.reduce(entries, acc, fn entry, prior -> [Core.classify(entry) | prior] end)

        case page["continuation"] do
          nil -> {:ok, ns, Enum.reverse(acc)}
          next -> pages(dir, deadline, read_only, ns, next, acc, count + length(entries))
        end
      else
        {:error, _} = error -> error
        _ -> {:error, Error.new(:protocol_mismatch, :recover, :never)}
      end
    end
  end

  defp pages(_, _, _, _, _, _, _),
    do:
      {:error,
       Error.new(:invalid_spec, :recover, :never, %{field: :state_dir, reason: :required})}

  defp valid_page?(entries, previous, next, namespace) do
    keys = Enum.map(entries, fn entry -> if is_map(entry), do: entry["record_key"] end)
    prior = if previous, do: previous["after"], else: ""

    Enum.all?(keys, &(is_binary(&1) and &1 > prior)) and
      keys == Enum.sort(Enum.uniq(keys)) and
      (is_nil(next) or
         (keys != [] and next == %{"namespace_id" => namespace, "after" => List.last(keys)}))
  end

  def forget(h, dir, timeout) do
    forget_until(h, dir, System.monotonic_time(:millisecond) + timeout)
  end

  defp forget_until(h, dir, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, Error.new(:namespace_busy, :forget, :safe)}
    else
      case Transport.admin(
             "forget",
             %{
               state_dir: dir,
               namespace_id: hex(h.namespace),
               session_id: hex(h.id),
               incarnation: hex(h.incarnation)
             },
             remaining
           ) do
        {:ok, _} ->
          :ok

        {:error, %Error{code: :namespace_busy}} ->
          receive do
          after
            min(10, max(0, deadline - System.monotonic_time(:millisecond))) -> :ok
          end

          forget_until(h, dir, deadline)

        e ->
          e
      end
    end
  end

  defp decode(s) when is_binary(s), do: Base.decode16(s, case: :lower)
  defp decode(_), do: :error
  defp hex(b), do: Base.encode16(b, case: :lower)
end
