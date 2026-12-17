defmodule Sub.Contract.RecoveryEntry do
  @moduledoc "Native recovery evidence, classified without adopting a PID or executing a stored command."
  defstruct [
    :id,
    :record_key,
    :incarnation,
    :artifact,
    :outcome,
    :reason,
    :snapshot,
    :result,
    :freshness,
    :cleanup,
    :attachment
  ]

  @type outcome :: :running | :finished | :never_started | :outcome_unknown | :lost | :unreachable
  @type t :: %__MODULE__{}
end
