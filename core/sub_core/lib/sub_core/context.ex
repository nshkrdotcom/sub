defmodule SubCore.Context do
  @moduledoc false
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []

  def new(nil), do: new(nil, :crypto.strong_rand_bytes(40))

  def new(%{trace_id: trace, span_id: span, parent_span_id: parent}),
    do: trace <> span <> (parent || <<0::64>>) <> :crypto.strong_rand_bytes(16)

  def new(<<trace::binary-size(32)>>), do: trace <> :crypto.strong_rand_bytes(16)

  def new(nil, <<trace::binary-size(24), call::binary-size(16)>>),
    do: <<trace::binary, 0::64, call::binary>>

  def new(%{trace_id: trace, span_id: span, parent_span_id: parent}, entropy),
    do: new(trace <> span <> (parent || <<0::64>>), entropy)

  def new(<<trace::binary-size(32)>>, <<_::192, call::binary-size(16)>>),
    do: trace <> call
end
