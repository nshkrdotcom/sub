defmodule Sub.Core.Admission do
  @moduledoc false
  def direct?(slots, capacity, pid, bytes) when is_integer(bytes) and bytes >= 0 do
    {active, charged} =
      Enum.reduce(slots, {0, 0}, fn {_, {_, n, state}}, {a, b} ->
        {if(state == :inactive, do: a, else: a + 1), b + n}
      end)

    active < capacity.max_active and map_size(slots) < capacity.max_records and
      charged + bytes <= capacity.bytes and not Map.has_key?(slots, pid)
  end

  def direct?(_, _, _, _), do: false
end
