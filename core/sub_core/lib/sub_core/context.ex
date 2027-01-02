defmodule SubCore.Context do
  @moduledoc false
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []

  def new(nil) do
    <<trace::binary-size(24), attempt::binary-size(16)>> = :crypto.strong_rand_bytes(40)
    <<trace::binary, 0::64, attempt::binary>>
  end

  def new(%{trace_id: trace, span_id: span, parent_span_id: parent}),
    do: new(trace <> span <> (parent || <<0::64>>))

  def new(<<trace::binary-size(32)>>), do: trace <> :crypto.strong_rand_bytes(16)
end
