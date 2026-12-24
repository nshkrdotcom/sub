defmodule Sub.Core.Admission do
  @moduledoc false
  def remaining(records, capacity) do
    {active, charged} =
      Enum.reduce(records, {0, 0}, fn {_, row}, {a, b} ->
        {if(row.phase == :inactive, do: a, else: a + 1), b + row.bytes}
      end)

    %{
      active: max(0, capacity.max_active - active),
      records: max(0, capacity.max_records - map_size(records)),
      bytes: max(0, capacity.bytes - charged)
    }
  end

  def direct?(records, capacity, actor, bytes) when is_integer(bytes) and bytes >= 0 do
    left = remaining(records, capacity)

    left.active > 0 and left.records > 0 and left.bytes >= bytes and
      not Enum.any?(records, fn {_, row} -> row.actor == actor end)
  end

  def direct?(_, _, _, _), do: false
end
