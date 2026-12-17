defmodule Sub.Contract.Result do
  import Kernel, except: [exit: 1]

  @moduledoc "Immutable root, cleanup and stream outcomes. A zero exit code alone does not imply complete output."
  defstruct [
    :id,
    :incarnation,
    :root_exit,
    :termination_reason,
    :started_at_wall_ms,
    :finished_at_wall_ms,
    :elapsed_ms,
    :stream_summaries,
    :containment_requested,
    :containment_actual,
    :cleanup,
    :native_stats,
    :final_event_seq,
    :output_complete?
  ]

  @type exit_status ::
          {:code, non_neg_integer()}
          | {:signal, non_neg_integer(), atom() | nil, boolean() | :unknown}
          | {:windows_code, 0..4_294_967_295}
          | {:unknown, atom()}
  @type t :: %__MODULE__{}
  @tags ~w(natural cancelled deadline owner_down vm_down output_quota spawn_error guardian_lost unknown persistence_failure spool_failure root group strong confirmed unconfirmed not_requested observation_failed cleanup_timeout spawn_failed custodian_lost)a
  def atom(v), do: Enum.find(@tags, :unknown, &(Atom.to_string(&1) == v))
  def exit(nil), do: nil
  def exit(["code", n]), do: {:code, n}
  def exit(["windows_code", n]), do: {:windows_code, n}
  def exit(["signal", n, _, core]), do: {:signal, n, nil, core}
  def exit(["unknown", r]), do: {:unknown, atom(r)}
  def exit(_), do: {:unknown, :unknown}
  def cleanup(["confirmed", s]), do: {:confirmed, atom(s)}
  def cleanup(["unconfirmed", s, d]), do: {:unconfirmed, atom(s), d}
  def cleanup(["not_requested"]), do: :not_requested
  def cleanup(_), do: nil
  def from_wire(nil), do: nil

  def from_wire(m) do
    %__MODULE__{
      id: Base.decode16!(m["id"], case: :lower),
      incarnation: Base.decode16!(m["incarnation"], case: :lower),
      root_exit: exit(m["root_exit"]),
      termination_reason: atom(m["termination_reason"]),
      started_at_wall_ms: m["started_at_wall_ms"],
      finished_at_wall_ms: m["finished_at_wall_ms"],
      elapsed_ms: m["elapsed_ms"],
      stream_summaries: m["stream_summaries"],
      containment_requested: atom(m["containment_requested"]),
      containment_actual: atom(m["containment_actual"]),
      cleanup: cleanup(m["cleanup"]),
      native_stats: m["native_stats"],
      final_event_seq: m["final_event_seq"],
      output_complete?: m["output_complete"]
    }
  end
end
