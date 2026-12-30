defmodule SubInd.Local.ManagementDeadlineTest do
  use ExUnit.Case, async: true
  alias SubCore.Contract.Error
  alias SubInd.Local.Management

  test "expired local management refuses before artifact or namespace discovery" do
    at = System.monotonic_time(:millisecond) - 1
    op = <<9::128>>

    assert {:error, %Error{code: :timeout, retry: :safe}} =
             Management.manage("local", <<1::128>>, :admission, at)

    session = <<8::128>>

    assert {:error, %Error{code: :timeout, retry: :safe, session_id: ^session, operation_id: ^op}} =
             Management.manage(
               "local",
               <<1::128>>,
               {:reclaim, session, <<2::128>>, op, "original cleanup"},
               at
             )
  end
end
