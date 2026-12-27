defmodule SubInd.Transport.Management do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Transport.Artifacts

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
           SubCore.NativeCommand.run(
             exe,
             ["independent-manage", binding.path, ns | args],
             deadline,
             max_bytes: if(action == :list, do: @list_bytes, else: 8192)
           ),
         {:ok, %{"namespace" => ^ns, "schema" => 1, "artifact" => ^digest, "body" => body}} <-
           JSON.decode(raw) do
      with {:ok, result} <- decode(action, body),
           {:ok, value} <- project(action, result, exe, binding, host, ns, digest, deadline) do
        validate(action, Map.merge(value, %{"host_id" => host, "namespace_id" => ns}))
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

    case {inventory?(inv), rows} do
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
               SubCore.NativeCommand.run(
                 exe,
                 ["independent-claim", binding.path, ns, sid],
                 deadline,
                 max_bytes: 8192
               ),
             {:ok,
              %{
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
             true <- a["profile_sha256"] == a["digest"] do
          {:ok, inspection(base, a, proof["attachment_epoch"], proof["attach_id"])}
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
               SubCore.NativeCommand.run(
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
              }} <- JSON.decode(raw),
             true <- anchor["profile_sha256"] == anchor["digest"] do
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

  # Local CLI and SA1 have different envelopes but the same evidence.
  def validate(action, b) do
    ok =
      valid_reply?(action, b)

    if ok, do: {:ok, b}, else: failure(action)
  rescue
    _ -> failure(action)
  end

  defp valid_reply?(k, b) when k in [:list, :admission] do
    map_size(b) == 10 and inventory?(b) and
      if(k == :list, do: census?(b), else: b["count"] == 0)
  end

  defp valid_reply?({:inspect, id}, b) do
    map_size(b) == 9 and valid_id?(b["generation"]) and b["session_id"] == hex(id) and
      inspection?(b)
  end

  defp valid_reply?({:reclaim, sid, gen, op, _}, b) do
    map_size(b) == 9 and b["session_id"] == hex(sid) and b["generation"] == hex(gen) and
      b["operation_id"] == hex(op) and
      b["disposition"] in ["settled", "never_started"] and is_boolean(b["resident_held"]) and
      b["record_held"] == true and decimal?(b["observed_at"], 0)
  end

  defp valid_reply?({:resume, gen}, b) do
    map_size(b) == 4 and b["generation"] == hex(gen) and b["disposition"] == "resumed"
  end

  defp inspection?(%{
         "anchor" => nil,
         "record" => nil,
         "lease_ms" => nil,
         "attachment_epoch" => nil,
         "attach_id" => nil
       }),
       do: true

  defp inspection?(
         %{
           "anchor" => a,
           "record" => row,
           "lease_ms" => lease,
           "attachment_epoch" => epoch,
           "attach_id" => claim
         } = b
       ) do
    valid_row?(row) and row["session"] == b["session_id"] and
      anchor_identity?(a, row, b) and anchor_policy?(a) and
      (is_nil(lease) or lease in 300..300_000) and
      if row["locked"] do
        attachment?(epoch, claim)
      else
        row["phase"] in ["settled", "never_started"] and is_nil(epoch) and is_nil(claim)
      end
  end

  defp inspection?(_), do: false

  defp attachment?(nil, nil), do: true

  defp attachment?(epoch, claim),
    do: decimal?(epoch, 1) and valid_id?(claim) and claim != String.duplicate("0", 32)

  defp anchor_identity?(a, row, b) do
    map_size(a) == 12 and a["v"] == 2 and valid_id?(a["operation_id"]) and
      a["operation_id"] != String.duplicate("0", 32) and
      Enum.all?(~w(host_id namespace_id session_id), &(a[&1] == b[&1])) and
      a["generation"] == row["incarnation"] and a["retained_bytes"] == row["bytes"]
  end

  defp anchor_policy?(a) do
    a["claim_ms"] in 100..30_000 and byte_size(a["profile_id"]) in 1..256 and
      (a["profile_id"] != "local-explicit" or a["profile_sha256"] == a["intent_sha256"]) and
      Enum.all?(
        ~w(intent_sha256 artifact_sha256 profile_sha256),
        &Regex.match?(~r/\A[0-9a-f]{64}\z/, a[&1])
      )
  end

  defp decimal?(v, min) do
    is_binary(v) and byte_size(v) in 1..20 and
      String.to_integer(v) in min..18_446_744_073_709_551_615 and
      Integer.to_string(String.to_integer(v)) == v
  end

  @phases ~w(reserved prepared sealed never_started settled)
  defp inventory?(b) do
    c = b["capacity"]
    rows = b["rows"]

    valid_id?(b["generation"]) and Enum.all?(~w(pending retiring maintenance), &is_boolean(b[&1])) and
      b["count"] in 0..256 and length(rows) == b["count"] and Enum.all?(rows, &valid_row?/1) and
      Enum.uniq_by(rows, & &1["session"]) == rows and
      capacity?(c, b["deleting"])
  end

  defp capacity?(c, deleting) do
    map_size(c) == 12 and
      Enum.all?(
        @phases ++ ~w(records locked unlocked_debt reclaimable_prepared tombstones),
        &(c[&1] in 0..256)
      ) and
      c["resident"] in 0..32 and c["bytes"] in 0..2_147_483_648 and deleting in 0..256 and
      c["locked"] + c["unlocked_debt"] == c["resident"] and
      c["reclaimable_prepared"] <= c["unlocked_debt"] and
      c["resident"] + c["tombstones"] + deleting == c["records"] and
      Enum.sum(Enum.map(@phases, &c[&1])) + deleting == c["records"]
  end

  defp census?(b) do
    rows = b["rows"]
    c = b["capacity"]

    charged =
      Enum.filter(rows, &(&1["locked"] or &1["phase"] not in ["never_started", "settled"]))

    b["count"] + b["deleting"] == c["records"] and c["locked"] == Enum.count(rows, & &1["locked"]) and
      length(charged) == c["resident"] and
      Enum.sum(Enum.map(charged, & &1["bytes"])) == c["bytes"] and
      c["reclaimable_prepared"] ==
        Enum.count(rows, &(&1["phase"] == "prepared" and not &1["locked"])) and
      Enum.all?(@phases, fn p -> c[p] == Enum.count(rows, &(&1["phase"] == p)) end)
  end

  def valid_row?(
        %{
          "session" => id,
          "incarnation" => inc,
          "scope" => scope,
          "phase" => phase,
          "locked" => locked,
          "bytes" => bytes
        } = row
      ),
      do:
        map_size(row) == 6 and valid_id?(id) and id != String.duplicate("0", 32) and
          valid_id?(inc) and
          scope in ~w(root group strong) and
          phase in ~w(reserved prepared sealed never_started settled) and is_boolean(locked) and
          bytes in 0..67_108_864

  def valid_row?(_), do: false
  defp valid_id?(id), do: is_binary(id) and Regex.match?(~r/\A[0-9a-f]{32}\z/, id)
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
