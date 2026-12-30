defmodule SubCore.Deadline do
  @moduledoc false

  # Caller expiry is checked before effects. Once sent, progress has its own
  # bounded absolute end; phases and unsolicited events never restart it.
  def remaining(at, now) when is_integer(at) and is_integer(now) and at > now,
    do: {:ok, at - now}

  def remaining(_, _), do: :expired

  def watchdog(at, now) do
    case remaining(at, now) do
      {:ok, left} -> {:ok, now + min(60_000, max(5_000, left))}
      :expired -> :expired
    end
  end
end
