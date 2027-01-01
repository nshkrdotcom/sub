defmodule SubAgent.Exchange do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Wire.Codec
  alias SubAgent.TLS

  def agent(binary) when is_binary(binary) and byte_size(binary) <= 524_288 do
    with {:ok, v} <- Codec.parse(binary, 32),
         true <- nodes(v) <= 16_384,
         do: {:ok, v},
         else: (_ -> {:error, :invalid_json})
  end

  def agent(_), do: {:error, :invalid_json}
  defp nodes(v) when is_map(v), do: nodes(Map.values(v))
  defp nodes(v) when is_list(v), do: Enum.reduce(v, 1, &(nodes(&1) + &2))
  defp nodes(_), do: 1

  def exchange(c, method, ns, fields, trace, at, progress, done, role \\ :control) do
    with {:ok, _} <- budget(at, :before_connect, :safe),
         {:ok, _} <- budget(progress, :before_connect, :safe),
         true <- not is_nil(Process.whereis(:ssl_sup)) do
      connect(c, method, ns, fields, trace, at, progress, done, role)
    else
      {:error, %Error{} = error} -> {:error, error}
      false -> {:error, Error.new(:host_unreachable, :agent, :safe, %{reason: :ssl_unavailable})}
    end
  end

  defp connect(c, method, ns, fields, trace, at, progress, done, role)
       when role in [:control, :data] do
    route = c.route
    method = Atom.to_string(method)
    alpn = if role == :data, do: "sub-agent-data/2", else: "sub-agent-control/2"
    address = if role == :data, do: route.data_address, else: route.address
    port = if role == :data, do: route.data_port, else: route.port
    limit = if role == :data, do: 4096, else: 524_288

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
           packet_size: limit,
           verify: :verify_peer,
           server_name_indication: String.to_charlist(route.server_name),
           customize_hostname_check: [
             match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
           ],
           versions: [:"tlsv1.3"],
           alpn_advertised_protocols: [alpn],
           certfile: String.to_charlist(route.certfile),
           keyfile: String.to_charlist(route.keyfile),
           cacertfile: String.to_charlist(route.cacertfile),
           send_timeout: options_left,
           send_timeout_close: true
         ],
         {:ok, connect_left} <- budget(at, :connect, :safe) do
      case TLS.open(address, port, tls, min(connect_left, 5000)) do
        {:ok, socket} ->
          transfer(socket, c, method, id, trace, body, {at, progress}, done, alpn, limit)

        {:error, :timeout} ->
          {:error, timeout(:connect, :safe)}

        _ ->
          {:error, Error.new(:host_unreachable, :agent, :safe)}
      end
    end
  end

  defp transfer(socket, c, method, id, trace, body, {at, progress}, done, alpn, limit) do
    result =
      try do
        request(socket, c, method, id, trace, body, {at, progress}, done, alpn, limit)
      rescue
        _ -> unknown()
      end

    unless match?({:ok, _, %{adapter: :tls}}, result), do: TLS.close_socket(socket)
    result
  end

  defp request(socket, c, method, id, trace, body, {at, progress}, done, alpn, limit) do
    with {:ok, ^alpn} <- TLS.protocol(socket),
         {:ok, _} <- budget(at, :encode, :safe),
         {:ok, native_budget} <- budget(progress, :native_budget, :safe),
         data =
           JSON.encode!(%{
             v: 2,
             kind: "request",
             call_id: id,
             method: method,
             budget_ms: native_budget,
             trace: trace,
             body: body
           }),
         true <- byte_size(data) <= limit,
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
          %{"v" => 2, "kind" => "reply", "method" => ^method, "call_id" => ^id, "trace" => echo} =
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

  defp dispatch_reply(reply, raw, c, method, body, socket, progress, done) do
    case reply do
      %{"status" => "ok", "body" => %{"host_id" => host, "namespace_id" => ns} = value}
      when host == c.host and ns == body.namespace_id ->
        done.(socket, value, progress, reply["call_id"])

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

  def budget(at, stage, retry) do
    case SubCore.Deadline.remaining(at, boundary_now(stage)) do
      {:ok, left} -> {:ok, left}
      :expired -> {:error, timeout(stage, retry)}
    end
  end

  if Application.compile_env(:sub_agent, :agent_deadline_test_hook, false) do
    def boundary_now(boundary) do
      case :persistent_term.get({__MODULE__, :clock, self()}, nil) do
        nil -> now()
        clock -> clock.(boundary)
      end
    end
  else
    def boundary_now(_), do: now()
  end

  def timeout(stage, retry),
    do:
      Error.new(:timeout, :agent, retry, %{
        boundary: stage,
        effect: if(retry == :safe, do: :not_applied, else: :possible)
      })

  def now, do: System.monotonic_time(:millisecond)

  def invalid, do: {:error, Error.new(:invalid_spec, :agent)}
  def unknown, do: {:error, Error.new(:outcome_unknown, :agent, :reconcile)}
  def hex(b), do: Base.encode16(b, case: :lower)
  defp fresh(n), do: hex(:crypto.strong_rand_bytes(n))
end
