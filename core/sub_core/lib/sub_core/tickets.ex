defmodule SubCore.Tickets do
  @moduledoc false
  # One programme-wide preparation bound; the product shell owns the actual
  # workers and keeps a row until their original process is observed gone.
  def start_slots, do: 1..32
end
