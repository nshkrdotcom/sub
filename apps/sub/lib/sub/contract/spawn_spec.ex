defmodule Sub.Contract.SpawnSpec do
  @moduledoc "Validated spawn configuration. Environment and executable data are transient."
  defstruct [
    :executable,
    :args,
    :cwd,
    :env,
    :session_id,
    :lifetime,
    :state_dir,
    :namespace_capacity,
    :transport,
    :owner,
    :owner_death,
    :native,
    :required_capabilities,
    :metadata
  ]

  @type t :: %__MODULE__{}
end
