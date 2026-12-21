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

  def independent?(slots, pid), do: map_size(slots) < 64 and not Map.has_key?(slots, pid)

  def down(slots, ref) when is_reference(ref) do
    Enum.find_value(slots, :unrelated, fn {actor, refs} ->
      cond do
        refs.actor == ref -> retire(slots, actor, %{refs | actor: nil})
        refs.worker == ref -> retire(slots, actor, %{refs | worker: nil})
        true -> nil
      end
    end)
  end

  defp retire(slots, actor, %{actor: nil, worker: nil}), do: {:release, Map.delete(slots, actor)}
  defp retire(slots, actor, refs), do: {:keep, Map.put(slots, actor, refs)}

  # Only a disconnected client with interested parties needs a grace window
  # for reconnect. No local observer can benefit from retaining an empty slot.
  def retire_unobserved?(%{client: %{lifetime: :independent, owner: nil, monitors: monitors}} = s)
      when map_size(monitors) == 0, do: idle_independent?(s)

  def retire_unobserved?(_), do: false

  # A disconnected snapshot is never a local authority, even if a caller or
  # subscriber remains alive. A connected actor with neither owner nor
  # subscribers retires when its outstanding requests have settled. The
  # transport's independent deadline bounds an in-flight operation separately.
  def idle_independent?(%{client: %{lifetime: :independent} = c} = s) do
    is_nil(s.startup_timer) and is_nil(c.flight) and is_nil(c.active) and
      map_size(s.calls) == 0 and c.queue == [] and map_size(c.waiting) == 0 and
      (is_nil(c.connection) or (is_nil(c.owner) and map_size(c.monitors) == 0))
  end

  def idle_independent?(_), do: false
end
