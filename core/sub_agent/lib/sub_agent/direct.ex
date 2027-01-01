defmodule SubAgent.Direct do
  @moduledoc false
  alias SubAgent.Exchange
  alias SubCore.{Parameters, Wire}
  alias SubCore.Contract.Error

  # Planning validates the frozen profile and exact options; it creates no
  # helper or workload. The later session setup repeats profile authorization.
  def plan(client, namespace, profile, args, opts, deadline) do
    with true <- SubAgent.valid_launch?(client, {:profile, profile}, args),
         {:ok, selected} <- Parameters.remote_options(opts) do
      fields = %{
        profile_id: profile,
        profile_sha256: Map.fetch!(client.route.profiles, profile),
        args: args,
        spawn_options: selected
      }

      Exchange.exchange(
        client,
        :plan_direct,
        namespace,
        fields,
        opts[:trace],
        deadline,
        deadline,
        fn _socket, value, _end, _id ->
          with true <-
                 Enum.sort(Map.keys(value)) ==
                   Enum.sort(
                     ~w(host_id namespace_id profile_id profile_sha256 spec lease_ms protocol native_version platform)
                   ),
               true <-
                 value["profile_id"] == profile and
                   value["profile_sha256"] == fields.profile_sha256,
               true <- value["protocol"] == [3, 0] and value["native_version"] == "0.2.0",
               true <-
                 value["lease_ms"] in 1000..60_000 and value["platform"] in ["linux", "windows"] do
            {:ok,
             %{
               fields: fields,
               spec: value["spec"],
               platform: value["platform"],
               lease_ms: value["lease_ms"]
             }}
          else
            _ -> Exchange.unknown()
          end
        end
      )
    else
      {:error, _} = error -> error
      _ -> Exchange.invalid()
    end
  end

  def open(%{remote: client, plan: plan, native: native}, handle, deadline) do
    fields =
      Map.merge(plan.fields, %{
        session_id: hex(handle.id),
        incarnation: hex(handle.incarnation),
        spec: native
      })

    Exchange.exchange(
      client,
      :direct,
      handle.namespace,
      fields,
      nil,
      deadline,
      deadline,
      fn socket, body, _end, _id ->
        with true <-
               Enum.sort(Map.keys(body)) ==
                 Enum.sort(
                   ~w(host_id namespace_id session_id incarnation agent_identity lease_ms protocol)
                 ),
             true <-
               body["session_id"] == hex(handle.id) and
                 body["incarnation"] == hex(handle.incarnation),
             true <- body["protocol"] == [3, 0] and body["lease_ms"] == plan.lease_ms,
             identity when is_binary(identity) and byte_size(identity) in 1..256 <-
               body["agent_identity"],
             :ok <- :ssl.setopts(socket, packet_size: Wire.Frame.packet_limit(), active: :once) do
          hello = %{
            host_id: handle.host,
            namespace_id: hex(handle.namespace),
            session_id: hex(handle.id),
            incarnation: hex(handle.incarnation),
            agent_identity: identity,
            minor: 0
          }

          {:ok, hello,
           %{
             adapter: :tls,
             port: socket,
             request: 0,
             epoch: 0,
             subject: Wire.Frame.subject(handle),
             event_pending: nil
           }}
        else
          _ -> {:error, Error.new(:protocol_mismatch, :agent, :reconcile)}
        end
      end
    )
    |> case do
      {:ok, hello, conn} -> {:ok, conn, hello}
      {:error, _} = error -> error
    end
  end

  defp hex(value), do: Base.encode16(value, case: :lower)
end
