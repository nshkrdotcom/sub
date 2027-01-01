defmodule SubIndRemote.Agent do
  @moduledoc false
  alias SubCore.Contract.Error
  import SubAgent.Exchange
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubInd.Transport
  alias SubInd.Core.Management
  alias SubIndRemote.TLS

  def call(client, cmd, opts, at) do
    {sid, op} = identity(cmd, opts)

    with {:ok, _} <- budget(at, :request, :safe),
         {:ok, progress} <- SubCore.Deadline.watchdog(at, boundary_now(:watchdog)) do
      {method, ns, fields} = body(client, cmd, opts)

      exchange(client, method, ns, fields, opts[:trace], at, progress, fn _, reply, _, _ ->
        decode(cmd, client, reply, opts)
      end)
    else
      :expired -> {:error, timeout(:watchdog, :safe)}
      {:error, %Error{} = error} -> {:error, error}
    end
    |> prepare_refusal(cmd)
    |> bind(sid, op)
  rescue
    _ -> invalid()
  end

  defp prepare_refusal(
         {:error,
          %Error{
            code: :invalid_spec,
            stage: :agent,
            retry: :never,
            detail:
              %{"effect" => "not_reserved_by_attempt", "reason" => "invalid_endpoint"} = detail
          } = error},
         {:prepare, a, _}
       )
       when map_size(detail) == 2 do
    {:error,
     %{
       error
       | detail: %{
           effect: :not_reserved_by_attempt,
           reason: "invalid_endpoint",
           namespace: a.handle.namespace,
           incarnation: a.handle.incarnation
         }
     }}
  end

  defp prepare_refusal(result, _), do: result

  defp identity({:prepare, a, _}, _), do: {a.handle.id, a.operation_id}
  defp identity({:plan, _, _, _}, opts), do: {opts[:session_id], opts[:operation_id]}
  defp identity({:inspect, _, sid}, _), do: {sid, nil}
  defp identity({:reclaim, _, sid, _}, opts), do: {sid, opts[:operation_id]}
  defp identity(_, opts), do: {nil, opts[:operation_id]}

  def attach(anchor, claim, at, progress, owner) do
    a = RecoveryAnchor.portable(anchor)
    policy = if anchor.lease_ms, do: "terminate_on_lease_expiry", else: "retain"

    fields = %{
      anchor: a,
      lease_ms: anchor.lease_ms,
      mode: claim.mode,
      attach_id: claim.attach_id,
      expected_epoch: claim.expected_epoch
    }

    exchange(
      claim.client,
      :attach,
      anchor.handle.namespace,
      fields,
      claim.trace,
      at,
      progress,
      fn socket, reply, progress, _ ->
        with %{
               "anchor" => ^a,
               "sp_major" => 3,
               "attachment_epoch" => epoch,
               "attach_id" => id,
               "snapshot" => row
             } <- reply,
             true <-
               map_size(reply) == 9 and attached_record?(row, anchor, a) and
                 reply["detach_policy"] == policy and
                 id == claim.attach_id and reply["lease_ms"] == anchor.lease_ms,
             n = 1 + String.to_integer(claim.expected_epoch || "0"),
             true <- Integer.to_string(n) == epoch,
             {:ok, _} <- budget(progress, :attach_transfer, :reconcile),
             {:ok, adopted} <- TLS.adopt(socket, owner),
             conn =
               Map.merge(adopted, %{
                 request: 2,
                 epoch: n,
                 subject: SubCore.Wire.Frame.subject(anchor.handle)
               }),
             {:ok, value, _, next} <-
               Transport.handshake_request(conn, :snapshot, %{}, progress, claim.trace) do
          {:ok, value, next}
        else
          {:error, %Error{} = error} -> {:error, error}
          {:error, %Error{} = error, _} -> {:error, error}
          _ -> unknown()
        end
      end
    )
    |> bind(anchor.handle.id, anchor.operation_id)
  end

  defp attached_record?(row, anchor, a) do
    Management.valid_row?(row) and row["locked"] and row["bytes"] == anchor.bytes and
      row["session"] == a["session_id"] and row["incarnation"] == a["generation"]
  end

  defp bind({:error, %Error{} = error}, sid, op),
    do: {:error, %{error | session_id: sid, operation_id: op}}

  defp bind(result, _, _), do: result

  defp body(c, {:plan, ns, {:profile, name}, args}, opts) do
    digest = Map.fetch!(c.route.profiles, name)

    options = SubIndRemote.Plan.remote_options(opts)

    {:plan, ns,
     %{
       profile_id: name,
       profile_sha256: digest,
       args: args,
       session_id: hex(opts[:session_id]),
       operation_id: hex(opts[:operation_id]),
       claim_ms: Keyword.get(opts, :claim_ms, 10_000),
       spawn_options: options
     }}
  end

  defp body(_, {:prepare, a, raw}, _),
    do:
      {:prepare, a.handle.namespace,
       %{
         anchor: RecoveryAnchor.portable(a),
         lease_ms: a.lease_ms,
         raw_start_b64: Base.encode64(raw)
       }}

  defp body(_, {:inspect, ns, id}, _), do: {:inspect, ns, %{session_id: hex(id)}}

  defp body(_, {:reclaim, ns, id, gen}, opts),
    do:
      {:reclaim, ns,
       %{
         session_id: hex(id),
         generation: hex(gen),
         operation_id: hex(opts[:operation_id]),
         reason: opts[:reason]
       }}

  defp body(_, {:retire_namespace, ns, gen}, opts),
    do: {:retire_namespace, ns, %{generation: hex(gen), operation_id: hex(opts[:operation_id])}}

  defp body(_, {:resume_maintenance, ns, gen}, _),
    do: {:resume_maintenance, ns, %{generation: hex(gen)}}

  defp body(_, {method, ns}, _), do: {method, ns, %{}}

  defp decode({:plan, ns, {:profile, name}, args}, c, b, opts) do
    m = b["anchor"]
    raw = Base.decode64!(b["raw_start_b64"])
    {:ok, output} = SubCore.Parameters.pipe_output(opts)

    h = %Handle{
      host: c.host,
      mode: :remote_independent,
      namespace: ns,
      id: opts[:session_id],
      incarnation: Base.decode16!(m["generation"], case: :lower)
    }

    a = %RecoveryAnchor{
      handle: h,
      operation_id: opts[:operation_id],
      digest: m["intent_sha256"],
      artifact: m["artifact_sha256"],
      profile_id: name,
      profile_sha256: c.route.profiles[name],
      bytes: output.bytes,
      claim_ms: Keyword.get(opts, :claim_ms, 10_000),
      lease_ms: opts[:lease_ms]
    }

    if map_size(b) == 6 and b["profile_id"] == name and b["profile_sha256"] == a.profile_sha256 and
         RecoveryAnchor.portable(a) == m and
         SubIndRemote.Plan.remote_matches?(a, raw, opts, args) and
         Base.encode64(raw) == b["raw_start_b64"], do: {:ok, a, raw}, else: unknown()
  end

  defp decode({:prepare, a, _}, _, b, _) do
    if map_size(b) == 4 and b["anchor"] == RecoveryAnchor.portable(a) and b["phase"] == "prepared",
      do: {:ok, a},
      else: unknown()
  end

  defp decode({k, _}, _, b, _) when k in [:list, :admission], do: Management.validate(k, b)
  defp decode({:inspect, _, id}, _, b, _), do: Management.validate({:inspect, id}, b)

  defp decode({:reclaim, _, id, gen}, _, b, opts),
    do: Management.validate({:reclaim, id, gen, opts[:operation_id], opts[:reason]}, b)

  defp decode({:resume_maintenance, _, gen}, _, b, _), do: Management.validate({:resume, gen}, b)

  defp decode({:retire_namespace, _, <<n::128>> = gen}, _, b, opts) do
    if map_size(b) == 5 and n < 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF and b["generation"] == hex(gen) and
         b["operation_id"] == hex(opts[:operation_id]) and
         b["successor_generation"] == hex(<<n + 1::128>>), do: {:ok, b}, else: unknown()
  end

  defp decode({:capabilities, _}, _, b, _) do
    limits = b["limits"]

    if map_size(b) == 10 and b["sp_major"] == 3 and
         b["max_frame_bytes"] == SubCore.Wire.Frame.packet_limit() and
         b["recoverable"] == true and
         Regex.match?(~r/\A[0-9a-f]{32}\z/, b["generation"]) and
         Regex.match?(~r/\A(?!0{32}$)[0-9a-f]{32}\z/, b["agent_instance_id"]) and
         capability_inventory?(b) and
         limits?(limits),
       do: {:ok, b},
       else: unknown()
  end

  defp capability_inventory?(b) do
    length(b["containment_available"]) in 1..3 and
      Enum.all?(b["containment_available"], &(&1 in ~w(root group strong))) and
      length(b["native_artifacts"]) in 1..256 and
      Enum.all?(b["native_artifacts"], &Regex.match?(~r/\A[0-9a-f]{64}\z/, &1))
  end

  defp limits?(limits) do
    map_size(limits) == 4 and limits["resident"] in 1..32 and limits["records"] in 1..256 and
      limits["relay_slots"] in 1..64 and limits["retained_bytes"] in 0..2_147_483_648
  end
end
