defmodule Sub.Core.Recovery do
  @moduledoc false
  alias Sub.Contract.{RecoveryEntry, Result}
  @outcomes [:running, :finished, :never_started, :outcome_unknown, :lost, :unreachable]
  def classify(m) do
    outcome = Enum.find(@outcomes, :outcome_unknown, &(Atom.to_string(&1) == m["outcome"]))
    snapshot = m["snapshot"]

    freshness =
      if outcome in [:finished, :never_started] or
           (outcome in [:running, :outcome_unknown] and snapshot["freshness"] == "authoritative"),
         do: :authoritative,
         else: :stale

    attachment =
      case {freshness, snapshot["attached"]} do
        {:authoritative, true} -> :attached
        {:authoritative, false} -> :detached
        _ -> :unknown
      end

    %RecoveryEntry{
      id: decode(m["session_id"]),
      record_key: m["record_key"],
      incarnation: decode(m["incarnation"]),
      artifact: m["artifact"],
      outcome: outcome,
      reason: m["reason"],
      snapshot: snapshot,
      result: if(outcome == :finished, do: Result.from_wire(snapshot["final"])),
      freshness: freshness,
      cleanup: Result.cleanup(get_in(snapshot || %{}, ["cleanup"])),
      attachment: attachment
    }
  end

  defp decode(v) when is_binary(v) do
    case Base.decode16(v, case: :lower) do
      {:ok, <<_::128>> = b} -> b
      _ -> nil
    end
  end

  defp decode(_), do: nil
end
