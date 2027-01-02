defmodule SubCore.ContextTest do
  use ExUnit.Case, async: true

  test "transport context preserves the trace and adds a 16-byte attempt" do
    trace = %{trace_id: <<1::128>>, span_id: <<2::64>>, parent_span_id: <<3::64>>}
    prefix = <<1::128, 2::64, 3::64>>

    for input <- [trace, prefix] do
      assert <<^prefix::binary-size(32), _::128>> = SubCore.Context.new(input)
    end

    assert <<1::128, 2::64, 0::64, _::128>> = SubCore.Context.new(%{trace | parent_span_id: nil})
    assert <<_::192, 0::64, _::128>> = SubCore.Context.new(nil)
  end
end
