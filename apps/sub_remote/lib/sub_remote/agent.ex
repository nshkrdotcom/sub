defmodule SubRemote.Agent do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Wire.Codec
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubInd.Transport
  alias SubInd.Core.Management
  alias SubRemote.TLS

  def run(client, ns, profile, args) do
    at = now() + 10_000

    fields = %{
      profile_id: profile,
      profile_sha256: Map.fetch!(client.route.profiles, profile),
      args: args
    }

    exchange(client, :direct, ns, fields, nil, at, at, fn socket, body, _ ->
      collect(socket, body["session_id"])
    end)
  end

  # The guardian generates a fresh nonce. Only this calling process renews,
  # so a dead caller cannot leave a background renewer behind.
  defp collect(socket, session) do
    case TLS.receive_bytes(socket, 10_000) do
      {:ok, <<_::256>> = challenge} ->
        case TLS.send_bytes(socket, challenge) do
          :ok -> collect(socket, session)
          _ -> unknown()
        end

      {:ok, bytes} ->
        with {:ok,
              %{
                "stdout" => out,
                "stderr" => err,
                "cleanup" => [_, _ | _],
                "root_exit" => [_, _ | _],
                "id" => ^session,
                "output_complete" => complete
              } = result} <- agent(bytes),
             true <- is_boolean(complete),
             {:ok, stdout} <- Base.decode64(out),
             {:ok, stderr} <- Base.decode64(err),
             true <- byte_size(stdout) + byte_size(stderr) <= 65_536 do
          {:ok,
           %{result: SubCore.Contract.Result.from_wire(result), stdout: stdout, stderr: stderr}}
        else
          _ -> unknown()
        end

      _ ->
        unknown()
    end
  end

  defp agent(binary) when is_binary(binary) and byte_size(binary) <= 524_288 do
    with {:ok, v} <- Codec.parse(binary, 32),
         true <- nodes(v) <= 16_384,
         do: {:ok, v},
         else: (_ -> {:error, :invalid_json})
  end

  defp agent(_), do: {:error, :invalid_json}
  defp nodes(v) when is_map(v), do: nodes(Map.values(v))
  defp nodes(v) when is_list(v), do: Enum.reduce(v, 1, &(nodes(&1) + &2))
  defp nodes(_), do: 1

  def call(client, cmd, opts, at) do
    {sid, op} = identity(cmd, opts)

    with {:ok, _} <- budget(at, :request, :safe),
         {:ok, progress} <- SubCore.Deadline.watchdog(at, boundary_now(:watchdog)) do
      {method, ns, fields} = body(client, cmd, opts)

      exchange(client, method, ns, fields, opts[:trace], at, progress, fn _, reply, _ ->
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
      fn socket, reply, progress ->
        with %{
               "anchor" => ^a,
               "sp_major" => 2,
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
             conn = %{adopted | request: 2, epoch: n},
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

  defp exchange(c, method, ns, fields, trace, at, progress, done) do
    with {:ok, _} <- budget(at, :before_connect, :safe),
         {:ok, _} <- budget(progress, :before_connect, :safe),
         true <- not is_nil(Process.whereis(:ssl_sup)) do
      connect(c, method, ns, fields, trace, at, progress, done)
    else
      {:error, %Error{} = error} -> {:error, error}
      false -> {:error, Error.new(:host_unreachable, :agent, :safe, %{reason: :ssl_unavailable})}
    end
  end

  defp connect(c, method, ns, fields, trace, at, progress, done) do
    route = c.route
    method = Atom.to_string(method)

    trace =
      if trace,
        do: %{
          trace_id: hex(trace.trace_id),
          span_id: hex(trace.span_id),
          parent_span_id: trace.parent_span_id && hex(trace.parent_span_id)
        },
        else: %{trace_id: fresh(16), span_id: fresh(8), parent_span_id: nil}

    id = fresh(16)
    body = Map.merge(fields, %{host_id: c.host, namespace_id: hex(ns)})

    with {:ok, options_left} <- budget(at, :tls_options, :safe),
         tls = [
           :binary,
           active: false,
           packet: 4,
           packet_size: 524_288,
           verify: :verify_peer,
           server_name_indication: String.to_charlist(c.host),
           versions: [:"tlsv1.3"],
           alpn_advertised_protocols: ["sub-agent/1"],
           certfile: String.to_charlist(route.certfile),
           keyfile: String.to_charlist(route.keyfile),
           cacertfile: String.to_charlist(route.cacertfile),
           send_timeout: options_left,
           send_timeout_close: true
         ],
         {:ok, connect_left} <- budget(at, :connect, :safe) do
      case TLS.open(route.address, route.port, tls, connect_left) do
        {:ok, socket} ->
          transfer(socket, c, method, id, trace, body, {at, progress}, done)

        {:error, :timeout} ->
          {:error, timeout(:connect, :safe)}

        _ ->
          {:error, Error.new(:host_unreachable, :agent, :safe)}
      end
    end
  end

  defp transfer(socket, c, method, id, trace, body, {at, progress}, done) do
    result =
      try do
        request(socket, c, method, id, trace, body, {at, progress}, done)
      rescue
        _ -> unknown()
      end

    unless match?({:ok, _, %{adapter: :tls}}, result), do: TLS.close_socket(socket)
    result
  end

  defp request(socket, c, method, id, trace, body, {at, progress}, done) do
    with {:ok, "sub-agent/1"} <- TLS.protocol(socket),
         {:ok, _} <- budget(at, :encode, :safe),
         {:ok, native_budget} <- budget(progress, :native_budget, :safe),
         data =
           JSON.encode!(%{
             v: 1,
             kind: "request",
             call_id: id,
             method: method,
             budget_ms: native_budget,
             trace: trace,
             body: body
           }),
         true <- byte_size(data) <= 524_288,
         {:ok, left} <- budget(at, :before_send, :safe),
         :ok <- TLS.timeout(socket, left) do
      case TLS.send_bytes(socket, data) do
        :ok -> receive_reply(socket, c, method, id, trace, body, progress, done)
        _ -> unknown()
      end
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> invalid()
    end
  end

  defp receive_reply(socket, c, method, id, trace, body, progress, done) do
    with {:ok, left} <- budget(progress, :response, :reconcile),
         {:ok, raw} <- TLS.receive_bytes(socket, left),
         {:ok,
          %{"v" => 1, "kind" => "reply", "method" => ^method, "call_id" => ^id, "trace" => echo} =
            reply} <- agent(raw),
         true <-
           echo == Map.new(trace, fn {k, v} -> {Atom.to_string(k), v} end) and
             map_size(reply) == 7 do
      dispatch_reply(reply, raw, c, method, body, socket, progress, done)
    else
      {:error, %Error{} = error} -> {:error, error}
      {:error, :timeout} -> {:error, timeout(:response, :reconcile)}
      _ -> unknown()
    end
  end

  defp accepted("direct", id, %{"session_id" => id} = body, socket, progress, done),
    do: done.(socket, body, progress)

  defp accepted("direct", _, _, _, _, _), do: unknown()
  defp accepted(_, _, body, socket, progress, done), do: done.(socket, body, progress)

  defp dispatch_reply(reply, raw, c, method, body, socket, progress, done) do
    case reply do
      %{"status" => "ok", "body" => %{"host_id" => host, "namespace_id" => ns} = value}
      when host == c.host and ns == body.namespace_id ->
        accepted(method, reply["call_id"], value, socket, progress, done)

      %{
        "status" => "rejected",
        "error" =>
          %{"stage" => ^method, "retry" => retry, "detail" => detail, "code" => code} = error
      }
      when map_size(error) == 4 and map_size(detail) <= 32 and
             byte_size(raw) <= 8192 and retry in ["never", "safe"] and
             code in [
               "busy",
               "unauthorized",
               "profile_mismatch",
               "invalid_spec",
               "version_mismatch",
               "capacity_conflict",
               "quota_exceeded",
               "stale_attachment"
             ] ->
        {:error, Error.from_wire(error) |> Map.put(:stage, :agent)}

      _ ->
        unknown()
    end
  end

  defp budget(at, stage, retry) do
    case SubCore.Deadline.remaining(at, boundary_now(stage)) do
      {:ok, left} -> {:ok, left}
      :expired -> {:error, timeout(stage, retry)}
    end
  end

  if Application.compile_env(:sub_remote, :agent_deadline_test_hook, false) do
    defp boundary_now(boundary) do
      case :persistent_term.get({__MODULE__, :clock, self()}, nil) do
        nil -> now()
        clock -> clock.(boundary)
      end
    end
  else
    defp boundary_now(_), do: now()
  end

  defp timeout(stage, retry),
    do:
      Error.new(:timeout, :agent, retry, %{
        boundary: stage,
        effect: if(retry == :safe, do: :not_applied, else: :possible)
      })

  defp bind({:error, %Error{} = error}, sid, op),
    do: {:error, %{error | session_id: sid, operation_id: op}}

  defp bind(result, _, _), do: result

  defp body(c, {:plan, ns, {:profile, name}, args}, opts) do
    digest = Map.fetch!(c.route.profiles, name)

    options = SubRemote.Plan.remote_options(opts)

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

    h = %Handle{
      host: c.host,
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
      bytes: opts[:output].bytes,
      claim_ms: Keyword.get(opts, :claim_ms, 10_000),
      lease_ms: opts[:lease_ms]
    }

    if map_size(b) == 6 and b["profile_id"] == name and b["profile_sha256"] == a.profile_sha256 and
         RecoveryAnchor.portable(a) == m and
         SubRemote.Plan.remote_matches?(a, raw, opts, args) and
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

    if map_size(b) == 10 and b["sp_major"] == 2 and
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

  defp now, do: System.monotonic_time(:millisecond)

  defp invalid, do: {:error, Error.new(:invalid_spec, :agent)}
  defp unknown, do: {:error, Error.new(:outcome_unknown, :agent, :reconcile)}
  defp hex(b), do: Base.encode16(b, case: :lower)
  defp fresh(n), do: hex(:crypto.strong_rand_bytes(n))
end
