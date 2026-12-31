defmodule SubRemote.Agent do
  @moduledoc false
  # Route policy and TLS effects live in sub_agent; the public Direct actor and
  # collector remain the same implementation used by local Direct custody.
  defdelegate spawn_async(client, namespace, profile, args, opts), to: Sub.Runtime, as: :spawn_remote_async
  defdelegate spawn_remote_until(client, namespace, profile, args, opts, deadline), to: Sub.Runtime
  defdelegate run_remote(client, namespace, profile, args, opts), to: Sub.Runtime
end
