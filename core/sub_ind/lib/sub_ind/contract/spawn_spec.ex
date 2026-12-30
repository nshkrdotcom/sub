defmodule SubInd.Contract.SpawnSpec do
  @moduledoc "Validated spawn configuration. Environment and executable data are transient."
  defstruct [
    :session_id,
    :native
  ]

  @type t :: %__MODULE__{}
end
