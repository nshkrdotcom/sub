defmodule SubCore.Contract.Status do
  @moduledoc "An observed native snapshot. A stale observation is never evidence of liveness."
  alias SubCore.Contract.{Capabilities, Cursor, Result}

  defstruct [
    :id,
    :incarnation,
    :phase,
    :startup_operation,
    :bootstrap,
    :interaction,
    :root_exit,
    :final,
    :event_seq,
    :attachment_epoch,
    :attached?,
    :freshness,
    :lease,
    :accepted_input,
    :written_input,
    :stdin_closed?,
    :stdin_close_requested?,
    :control_request,
    :streams,
    :retained_bytes,
    :pid,
    :containment_actual,
    :capabilities,
    :cleanup
  ]

  @type t :: %__MODULE__{}
  def from_wire(m) do
    %__MODULE__{
      id: Base.decode16!(m["session_id"], case: :lower),
      incarnation: Base.decode16!(m["incarnation"], case: :lower),
      startup_operation: m["startup_operation"],
      bootstrap: m["bootstrap"],
      interaction: m["interaction"],
      phase:
        Enum.find(
          [:prepared, :starting, :running, :finalizing, :finalized],
          :unknown,
          &(Atom.to_string(&1) == m["phase"])
        ),
      root_exit: Result.decode_exit(m["root_exit"]),
      final: Result.from_wire(m["final"]),
      event_seq: m["event_seq"],
      attachment_epoch: Cursor.parse(m["attachment_epoch"]),
      attached?: m["attached"],
      lease:
        Enum.find(
          [:not_applicable, :active, :expired],
          :unknown,
          &(Atom.to_string(&1) == m["lease"])
        ),
      freshness: if(m["freshness"] == "authoritative", do: :authoritative, else: :stale),
      accepted_input: Cursor.parse(m["accepted_input"]),
      written_input: Cursor.parse(m["written_input"]),
      stdin_closed?: m["stdin_closed"],
      stdin_close_requested?: m["stdin_close_requested"],
      control_request:
        Enum.find(
          [:none, :cancel, :kill],
          :unknown,
          &(Atom.to_string(&1) == m["control_request"])
        ),
      streams: m["streams"],
      retained_bytes: m["retained_bytes"],
      pid: m["pid"],
      containment_actual: Result.atom(m["containment_actual"]),
      capabilities: if(is_map(m["capabilities"]), do: Capabilities.from_wire(m["capabilities"])),
      cleanup: Result.cleanup(m["cleanup"])
    }
  end
end
