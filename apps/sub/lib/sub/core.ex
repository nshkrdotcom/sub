defmodule Sub.Core do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract], exports: []
  alias Sub.Core.Validate
  defdelegate direct?(slots, capacity, pid, bytes), to: Sub.Core.Admission
  defdelegate independent?(slots, pid), to: Sub.Core.Admission
  defdelegate down(slots, ref), to: Sub.Core.Admission
  defdelegate retire_unobserved?(s), to: Sub.Core.Admission
  defdelegate idle_independent?(state), to: Sub.Core.Admission
  defdelegate encode_spec(executable, args, opts, context), to: Validate
  defdelegate validate(executable, args, opts, context), to: Validate
  defdelegate run_options(opts), to: Validate
  defdelegate capacity(config), to: Validate
  defdelegate options(kind, opts), to: Validate
  defdelegate operation(op), to: Validate
  defdelegate client(config), to: Sub.Core.Client, as: :new
  defdelegate client_step(state, input, facts), to: Sub.Core.Client, as: :step
end
