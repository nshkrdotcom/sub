defmodule Sub.Core do
  @moduledoc false
  use Boundary, type: :strict, deps: [SubCore, Sub.Contract], exports: []
  alias Sub.Core.Validate
  defdelegate remaining(slots, capacity), to: Sub.Core.Admission
  defdelegate direct?(slots, capacity, pid, bytes), to: Sub.Core.Admission
  defdelegate encode_spec(executable, args, opts, context), to: Validate
  defdelegate validate(executable, args, opts, context), to: Validate
  defdelegate remote(value, args, opts, caller), to: Validate
  defdelegate reduce_options(opts), to: Validate
  defdelegate run_options(opts), to: Validate
  defdelegate capacity(config), to: Validate
  defdelegate options(kind, opts), to: Validate
  defdelegate operation(op), to: Validate
  defdelegate client(config), to: SubCore.Exchange, as: :new
  defdelegate client_step(state, input, facts), to: SubCore.Exchange, as: :step
end
