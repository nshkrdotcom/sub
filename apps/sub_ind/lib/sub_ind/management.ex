defmodule SubInd.Local.Management do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Local.Artifacts
  alias SubInd.Core.Management, as: Evidence

  # Same byte ceiling as bootstrap/management.rs, including the response envelope.
  @list_bytes 1024 + 256 * (256 + 1)
  def manage(host, <<_::128>> = namespace, action, deadline) do
    with {:ok, _} <- budget(deadline),
         {:ok, %{path: exe, sha256: digest, binding: binding}} <-
           Artifacts.for_namespace(
             namespace,
             if(match?({:reclaim, _, _, _, _}, action), do: :current, else: :recover)
           ),
         {:ok, args} <- arguments(action, binding),
         ns = hex(namespace),
         {:ok, _} <- budget(deadline),
         {:ok, raw} <-
           SubCore.Host.NativeCommand.run(
             exe,
             ["independent-manage", binding.path, ns | args],
             deadline,
             max_bytes: if(action == :list, do: @list_bytes, else: 8192)
           ),
         {:ok, %{"namespace" => ^ns, "schema" => 1, "artifact" => ^digest, "body" => body}} <-
           JSON.decode(raw) do
      with {:ok, result} <- decode(action, body),
           {:ok, value} <- project(action, result, exe, binding, host, ns, digest, deadline) do
        Evidence.validate(action, Map.merge(value, %{"host_id" => host, "namespace_id" => ns}))
      end
    else
      {:error, %Error{}} = error ->
        error

      {:error, %{reason: :probe_timeout, effect: :not_applied}} ->
        {:error, Error.new(:timeout, :recover, :safe, %{effect: :not_applied})}

      _ ->
        failure(action)
    end
    |> bind(action)
  rescue
    _ -> failure(action) |> bind(action)
  end

  def manage(_, _, _, _), do: invalid()

  defp bind({:error, %Error{} = error}, {:reclaim, sid, _, operation, _}),
    do: {:error, %{error | session_id: sid, operation_id: operation}}

  defp bind({:error, %Error{} = error}, {:inspect, sid}),
    do: {:error, %{error | session_id: sid}}

  defp bind(result, _), do: result

  defp arguments(action, _) when action in [:list, :admission],
    do: {:ok, [Atom.to_string(action)]}

  defp arguments({action, <<_::128>> = id}, _) when action in [:inspect, :resume],
    do: {:ok, [Atom.to_string(action), hex(id)]}

  defp arguments({:reclaim, <<_::128>> = sid, <<_::128>> = inc, <<_::128>> = op, reason}, %{
         audit_dir: dir
       })
       when is_binary(reason) and byte_size(reason) in 1..256 do
    if String.valid?(reason) and not String.contains?(reason, <<0>>),
      do: {:ok, ["reclaim", hex(sid), hex(inc), dir, hex(op), reason]},
      else: invalid()
  end

  defp arguments(_, _), do: invalid()

  defp project(
         {:inspect, id} = action,
         %{"generation" => gen, "rows" => rows} = inv,
         exe,
         binding,
         host,
         ns,
         digest,
         deadline
       ) do
    sid = hex(id)
    base = %{"generation" => gen, "session_id" => sid, "record" => List.first(rows)}

    case {Evidence.inventory?(inv), rows} do
      {true, []} ->
        {:ok,
         Map.merge(base, %{
           "anchor" => nil,
           "lease_ms" => nil,
           "attachment_epoch" => nil,
           "attach_id" => nil
         })}

      {true, [%{"locked" => true, "session" => ^sid, "incarnation" => inc}]} ->
        with {:ok, _} <- budget(deadline),
             {:ok, raw} <-
               SubCore.Host.NativeCommand.run(
                 exe,
                 ["independent-claim", binding.path, ns, sid],
                 deadline,
                 max_bytes: 8192
               ),
             {:ok,
              %{
                "attachment_epoch" => epoch,
                "attach_id" => claim,
                "anchor" =>
                  %{
                    "ids" => [^ns, ^sid, ^inc],
                    "host" => ^host,
                    "artifact" => ^digest,
                    "principal" => "local",
                    "profile_id" => "local-explicit",
                    "lease_ms" => _
                  } = a
              } = proof} <- JSON.decode(raw),
             true <- map_size(proof) == 3 do
          {:ok, inspection(base, a, epoch, claim)}
        else
          {:ok, %{"error" => "busy"} = error} -> decode(action, error)
          _ -> failure(action)
        end

      {true,
       [
         %{
           "locked" => false,
           "session" => ^sid,
           "incarnation" => inc,
           "phase" => phase,
           "scope" => scope,
           "bytes" => bytes
         }
       ]}
      when phase in ["settled", "never_started"] ->
        # Inventory is only a census. Re-read and authorize the original record
        # under the native guard before projecting terminal cleanup evidence.
        with {:ok, _} <- budget(deadline),
             {:ok, raw} <-
               SubCore.Host.NativeCommand.run(
                 exe,
                 ["independent-inspect", binding.path, ns, sid],
                 deadline,
                 max_bytes: 8192
               ),
             {:ok,
              %{
                "lifetime_locked" => false,
                "record" => %{
                  "phase" => ^phase,
                  "containment" => ^scope,
                  "anchor" =>
                    %{
                      "ids" => [^ns, ^sid, ^inc],
                      "bytes" => ^bytes,
                      "host" => ^host,
                      "artifact" => ^digest,
                      "principal" => "local",
                      "profile_id" => "local-explicit",
                      "lease_ms" => _
                    } = anchor
                }
              }} <- JSON.decode(raw) do
          {:ok, inspection(base, anchor, nil, nil)}
        else
          {:error, %Error{} = error} -> {:error, error}
          _ -> failure(action)
        end

      _ ->
        failure(action)
    end
  end

  defp project({:resume, _}, value, _, _, _, _, _, _),
    do: {:ok, Map.put(value, "disposition", "resumed")}

  defp project(_, value, _, _, _, _, _, _), do: {:ok, value}

  defp inspection(base, %{"ids" => [ns, sid, inc], "lease_ms" => lease} = a, epoch, claim) do
    portable = %{
      "v" => 2,
      "host_id" => a["host"],
      "namespace_id" => ns,
      "generation" => inc,
      "session_id" => sid,
      "operation_id" => a["operation"],
      "intent_sha256" => a["digest"],
      "artifact_sha256" => a["artifact"],
      "profile_id" => a["profile_id"],
      "profile_sha256" => a["profile_sha256"],
      "retained_bytes" => a["bytes"],
      "claim_ms" => a["claim_ms"]
    }

    Map.merge(base, %{
      "anchor" => portable,
      "lease_ms" => lease,
      "attachment_epoch" => epoch,
      "attach_id" => claim
    })
  end

  defp decode(_, %{"ok" => v}) when is_map(v), do: {:ok, v}
  defp decode(_, %{"error" => "busy"}), do: {:error, Error.new(:namespace_busy, :recover, :safe)}
  defp decode(_, %{"error" => "conflict"}), do: {:error, Error.new(:capacity_conflict, :recover)}

  defp decode({:inspect, _}, %{"error" => "not_found"}),
    do: {:error, Error.new(:not_found, :recover)}

  defp decode(action, _), do: failure(action)

  defp hex(id), do: Base.encode16(id, case: :lower)

  defp budget(deadline) do
    case SubCore.Deadline.remaining(deadline, System.monotonic_time(:millisecond)) do
      {:ok, left} -> {:ok, left}
      :expired -> {:error, Error.new(:timeout, :recover, :safe, %{effect: :not_applied})}
    end
  end

  defp invalid, do: {:error, Error.new(:invalid_spec, :validation)}

  defp failure({:reclaim, _, _, _, _}),
    do: {:error, Error.new(:outcome_unknown, :recover, :reconcile)}

  defp failure(_), do: {:error, Error.new(:namespace_unverifiable, :recover, :reconcile)}
end
