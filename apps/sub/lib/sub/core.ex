defmodule Sub.Core do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract], exports: []
  alias Sub.Core.{Validate, Recovery}
  defdelegate validate(executable, args, opts, context), to: Validate
  defdelegate classify(entry), to: Recovery
  defdelegate read_decision(snapshot, channel, cursor), to: Sub.Core.Delivery
end
