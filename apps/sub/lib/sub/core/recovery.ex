defmodule Sub.Core.Recovery do
  @moduledoc false
  alias Sub.Contract.{RecoveryEntry, Result}
  @outcomes [:running, :finished, :never_started, :outcome_unknown, :lost, :unreachable]
  def classify(m) do
    outcome = Enum.find(@outcomes, :outcome_unknown, &(Atom.to_string(&1) == m["outcome"]))
    snapshot = m["snapshot"]

    %RecoveryEntry{
      id: decode(m["session_id"]),
      incarnation: decode(m["incarnation"]),
      outcome: outcome,
      reason: m["reason"],
      snapshot: snapshot,
      result: if(outcome == :finished, do: Result.from_wire(snapshot["final"])),
      freshness: if(outcome in [:running, :finished], do: :authoritative, else: :stale),
      cleanup: Result.cleanup(get_in(snapshot || %{}, ["cleanup"])),
      attachment: :detached
    }
  end

  defp decode(nil), do: nil

  defp decode(v) do
    case Base.decode16(v, case: :lower) do
      {:ok, b} -> b
      :error -> nil
    end
  end
end
