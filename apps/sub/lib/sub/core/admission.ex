defmodule Sub.Core.Admission do
  @moduledoc false
  def remaining(slots, capacity) do
    {active, charged} =
      Enum.reduce(slots, {0, 0}, fn {_, {_, n, phase}}, {a, b} ->
        {if(phase == :inactive, do: a, else: a + 1), b + n}
      end)

    %{
      active: capacity.max_active - active,
      records: capacity.max_records - map_size(slots),
      bytes: capacity.bytes - charged
    }
  end

  def direct?(slots, capacity, pid, bytes) when is_integer(bytes) and bytes >= 0 do
    left = remaining(slots, capacity)
    left.active > 0 and left.records > 0 and left.bytes >= bytes and not Map.has_key?(slots, pid)
  end

  def direct?(_, _, _, _), do: false
end
