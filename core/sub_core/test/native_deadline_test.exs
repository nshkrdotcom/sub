defmodule SubCore.NativeDeadlineTest do
  use ExUnit.Case, async: true

  test "expired absolute command budget refuses before opening the executable" do
    assert {:error, %{reason: :probe_timeout, effect: :not_applied}} =
             SubCore.Host.NativeCommand.run(
               "/not-an-executable",
               [],
               System.monotonic_time(:millisecond) - 1
             )
  end
end
