defmodule Sub.Core do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract], exports: []
  alias Sub.Core.{Validate, Recovery}
  defdelegate validate(executable, args, opts, context), to: Validate
  defdelegate capacity(config), to: Validate
  defdelegate classify(entry), to: Recovery
  defdelegate client(config), to: Sub.Core.Client, as: :new
  defdelegate client_step(state, input, facts), to: Sub.Core.Client, as: :step
end
