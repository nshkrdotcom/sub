defmodule SubInd.Core do
  @moduledoc false
  use Boundary, type: :strict, deps: [SubCore, SubInd.Contract], exports: []
  alias SubInd.Core.Validate
  defdelegate capacity(), to: SubInd.Core.Admission
  defdelegate independent?(slots, pid), to: SubInd.Core.Admission
  defdelegate down(slots, ref), to: SubInd.Core.Admission
  defdelegate retire_unobserved?(s), to: SubInd.Core.Admission
  defdelegate idle_independent?(state), to: SubInd.Core.Admission
  defdelegate encode_spec(executable, args, opts, context), to: Validate
  defdelegate validate(executable, args, opts, context), to: Validate
  defdelegate options(kind, opts), to: Validate
  defdelegate operation(op), to: Validate
  defdelegate client(config), to: SubCore.Exchange, as: :new
  defdelegate client_step(state, input, facts), to: SubCore.Exchange, as: :step
end
