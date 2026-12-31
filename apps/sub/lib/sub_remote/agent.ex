defmodule SubRemote.Agent do
  @moduledoc false

  # The facade and historical internal entrypoint share exactly one Session
  # admission and one collector. No native owner or lease lives in this module.
  def run(client, namespace, profile, args, opts \\ []),
    do: Sub.Runtime.run_remote(client, namespace, profile, args, opts)
end
