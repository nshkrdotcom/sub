defmodule Sub.Contract.SpawnSpec do
  @moduledoc "Validated spawn configuration. Environment and executable data are transient."
  defstruct [
    :session_id,
    :lifetime,
    :owner,
    :owner_death,
    :native
  ]

  @type t :: %__MODULE__{}
end
