defmodule SubCore.Context do
  @moduledoc false
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []

  def new(nil), do: new()

  def new(%{trace_id: trace, span_id: span, parent_span_id: parent}),
    do: new(trace <> span <> (parent || <<0::64>>))

  def new(<<_::256>> = trace), do: trace <> :crypto.strong_rand_bytes(16)

  def new do
    <<:crypto.strong_rand_bytes(24)::binary, 0::64, :crypto.strong_rand_bytes(16)::binary>>
  end
end
