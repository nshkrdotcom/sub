defmodule SubCore.DeadlineTest do
  use ExUnit.Case, async: true
  alias SubCore.Deadline

  test "caller expiry and transport progress are independent absolute budgets" do
    assert Deadline.remaining(101, 100) == {:ok, 1}
    assert Deadline.remaining(100, 100) == :expired
    assert Deadline.watchdog(100, 100) == :expired
    assert Deadline.watchdog(101, 100) == {:ok, 5100}
    assert Deadline.watchdog(20_100, 100) == {:ok, 20_100}
    assert Deadline.watchdog(100_000, 100) == {:ok, 60_100}
    assert Deadline.remaining(5100, 200) == {:ok, 4900}
    assert Deadline.remaining(5100, 5100) == :expired
  end
end
