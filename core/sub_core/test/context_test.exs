defmodule SubCore.ContextTest do
  use ExUnit.Case, async: true

  test "transport context preserves the supplied trace and allocates its own attempt" do
    trace = :binary.copy(<<1>>, 16)
    span = :binary.copy(<<2>>, 8)
    parent = :binary.copy(<<3>>, 8)

    assert <<^trace::binary-size(16), ^span::binary-size(8), ^parent::binary-size(8),
             attempt::binary-size(16)>> =
             SubCore.Context.new(%{trace_id: trace, span_id: span, parent_span_id: parent})

    assert byte_size(attempt) == 16

    assert <<^trace::binary-size(16), ^span::binary-size(8), 0::64, _::binary-size(16)>> =
             SubCore.Context.new(%{trace_id: trace, span_id: span, parent_span_id: nil})

    assert <<_::192, 0::64, _::128>> = SubCore.Context.new(nil)
  end
end
