defmodule SubAgent.Direct do
  @moduledoc false
  alias SubAgent.Exchange
  alias SubCore.{Parameters, Wire}
  alias SubCore.Wire.Codec
  alias SubCore.Contract.Error

  def plan(client, namespace, profile, args, opts, session, incarnation, deadline) do
    with true <- SubAgent.route?(client.route) and SubAgent.host?(client.host),
         true <- SubAgent.valid_launch?(client, {:profile, profile}, args),
         {:ok, options} <- Parameters.remote_direct(opts) do
      fields = %{profile_id: profile, profile_sha256: Map.fetch!(client.route.profiles, profile),
        args: args, spawn_options: options, session_id: hex(session), incarnation: hex(incarnation)}
      Exchange.exchange(client, :direct_plan, namespace, fields, opts[:trace], deadline, deadline,
        fn _, body, _, _ -> decode_plan(client, namespace, fields, body) end)
    else
      {:error, _} = error -> error
      _ -> {:error, Error.new(:invalid_spec, :route)}
    end
  end

  defp decode_plan(client, namespace, fields, body) do
    with true <- Enum.sort(Map.keys(body)) == ~w(helper_sha256 host_id incarnation lease_ms namespace_id profile_id profile_sha256 raw_spec_b64 session_id spec_sha256 variant),
         true <- body["host_id"] == client.host and body["namespace_id"] == hex(namespace),
         true <- body["session_id"] == fields.session_id and body["incarnation"] == fields.incarnation,
         true <- body["profile_id"] == fields.profile_id and body["profile_sha256"] == fields.profile_sha256,
         true <- body["variant"] in ["full", "lean"] and body["lease_ms"] in 1000..60_000,
         true <- pin?(body["helper_sha256"]),
         {:ok, raw} <- Base.decode64(body["raw_spec_b64"]),
         true <- byte_size(raw) <= 245_504 and Base.encode64(raw) == body["raw_spec_b64"],
         true <- hex(:crypto.hash(:sha256, raw)) == body["spec_sha256"],
         {:ok, native} <- Codec.decode(raw),
         true <- map_size(native) == 17 and native["args"] == fields.args,
         {:ok, encoded} <- Codec.encode(native),
         true <- encoded == raw,
         {:ok, requested} <- Codec.encode(fields.spawn_options),
         {:ok, requested} <- Codec.decode(requested),
         true <- Enum.all?(requested, fn {key, value} ->
           (key == "containment" and is_nil(value)) or native[key] == value
         end) do
      {:ok, %{client: client, namespace: namespace, fields: Map.put(fields, :spec_sha256, body["spec_sha256"]),
        native: native, raw: raw, digest: body["spec_sha256"], helper: body["helper_sha256"],
        variant: body["variant"], lease_ms: body["lease_ms"]}}
    else
      _ -> Exchange.unknown()
    end
  end

  def open(plan, handle, deadline, trace) do
    Exchange.exchange(plan.client, :direct, handle.namespace, plan.fields, trace, deadline, deadline,
      fn socket, body, _, _ ->
        expected = %{ "host_id" => handle.host, "namespace_id" => hex(handle.namespace),
          "session_id" => hex(handle.id), "incarnation" => hex(handle.incarnation),
          "profile_id" => plan.fields.profile_id, "profile_sha256" => plan.fields.profile_sha256,
          "spec_sha256" => plan.digest, "helper_sha256" => plan.helper, "variant" => plan.variant,
          "lease_ms" => plan.lease_ms }
        with true <- Map.delete(body, "agent_identity") == expected,
             identity when is_binary(identity) and byte_size(identity) in 1..256 <- body["agent_identity"],
             :ok <- :ssl.controlling_process(socket, self()),
             :ok <- :ssl.setopts(socket, packet_size: Wire.Frame.packet_limit(), active: :once) do
          conn = %{port: socket, adapter: :tls, controller: self(), request: 0, epoch: 0,
            event_pending: nil, subject: Wire.Frame.subject(handle)}
          hello = %{host_id: handle.host, namespace_id: hex(handle.namespace), session_id: hex(handle.id),
            incarnation: hex(handle.incarnation), agent_identity: identity, minor: 0}
          {:ok, hello, conn}
        else
          _ -> Exchange.unknown()
        end
      end)
    |> case do
      {:ok, hello, conn} -> {:ok, conn, hello}
      error -> error
    end
  end

  defp pin?(value), do: is_binary(value) and Regex.match?(~r/\A[0-9a-f]{64}\z/, value)
  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
end
