defmodule Sub.Core.Metrics do
  @moduledoc false

  # Native samples are cumulative observations for one helper, not BEAM-side
  # estimates or per-operation deltas. Only allowlisted numeric fields and fixed
  # metadata may leave the protocol boundary through telemetry.
  @input ~w(accepted_input written_input input_queue_bytes input_busy_count)a
  @output ~w(credit_bytes delivered_bytes reported_gap_bytes acknowledged_bytes logical_retained_bytes)a
  @pressure ~w(retained_bytes output_quota_bytes blocked_output_chunks)a
  @barriers ~w(starting running final ack overflow)
  @barrier_fields ~w(count failures duration_ns)a

  def effects(%{"metrics_scope" => scope, "output_metrics" => output} = sample, lifetime)
      when scope in ["guardian", "retained_reader"] and is_map(output) do
    metadata = %{lifetime: lifetime, transport: :port, scope: scope, aggregation: :cumulative}

    pressure_metadata =
      case sample["overflow_mode"] do
        mode when mode in ["terminate", "drop_oldest", "block"] ->
          Map.put(metadata, :overflow_mode, mode)

        _ ->
          metadata
      end

    events = [
      event(:input, :queue, numbers(sample, @input), metadata),
      event(:output, :queue, numbers(output, @output), metadata),
      event(
        :spool,
        :pressure,
        Map.merge(numbers(sample, @pressure), numbers(output, [:logical_retained_bytes])),
        pressure_metadata
      )
    ]

    barriers = output["manifest"]

    events ++
      Enum.flat_map(@barriers, fn kind ->
        values = if is_map(barriers), do: numbers(barriers[kind], @barrier_fields), else: %{}

        if map_size(values) > 0,
          do: [event(:manifest, :publish, values, Map.put(metadata, :barrier, kind))],
          else: []
      end)
  end

  def effects(_, _), do: []

  defp event(group, name, measurements, metadata),
    do: {:telemetry, [:sub, group, name], measurements, metadata}

  defp numbers(map, keys) when is_map(map) do
    Enum.reduce(keys, %{}, fn key, acc ->
      case number(map[Atom.to_string(key)]) do
        n when is_integer(n) -> Map.put(acc, key, n)
        _ -> acc
      end
    end)
  end

  defp numbers(_, _), do: %{}

  defp number(n) when is_integer(n) and n >= 0 and n <= 18_446_744_073_709_551_615, do: n

  defp number(n) when is_binary(n) and byte_size(n) <= 20 do
    case Integer.parse(n) do
      {v, ""} when v >= 0 and v <= 18_446_744_073_709_551_615 -> v
      _ -> nil
    end
  end

  defp number(_), do: nil
end
