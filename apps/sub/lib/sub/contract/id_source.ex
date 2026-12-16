defmodule Sub.Contract.IdSource do
  @moduledoc false
  @callback random_bytes(pos_integer()) :: binary()
end
