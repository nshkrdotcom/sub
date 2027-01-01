defmodule SubCore.Effects do
  @moduledoc false
  # Shared interpreter. The calling session owns its tables, monitors and aliases.
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [SubCore, SubCore.Context],
    exports: [DataLane, Slots, Tickets, SessionEffects]
end
