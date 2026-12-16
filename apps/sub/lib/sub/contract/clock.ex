defmodule Sub.Contract.Clock do
  @moduledoc false
  @callback monotonic_ms() :: integer()
  @callback wall_ms() :: integer()
end
