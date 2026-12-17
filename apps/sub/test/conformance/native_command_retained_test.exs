defmodule Sub.NativeCommandRetainedTest do
  use ExUnit.Case, async: true
  alias Sub.NativeCommand
  alias Sub.Test.Fixture, as: F

  @moduletag :conformance

  test "receipt-free collection preserves exact arguments and a bounded full line" do
    payload = String.duplicate("a", 8192)
    assert {:ok, raw} = NativeCommand.run_without_receipt(F.path(), ["args", payload], 5000)
    encoded = JSON.encode!([payload])
    assert raw in [encoded <> "\n", encoded <> "\r\n"]
  end

  test "receipt-free version uses the actual successful exit status" do
    assert {:ok, path} = Sub.Transport.artifact()
    assert {:ok, raw} = NativeCommand.run_without_receipt(path, ["version"], 5000)
    assert String.trim(raw) == "subd 0.1.0 protocol 1.0"

    assert {:error, %{reason: :probe_exit, exit_status: 1}} =
             NativeCommand.run_without_receipt(path, ["vm-identity", "not-a-pid"], 5000)

    assert {:error, %{reason: :probe_exit, exit_status: 23}} =
             NativeCommand.run_without_receipt(F.path(), ["exit", "23"], 5000)
  end

  test "receipt-free collection rejects missing newline and oversized output" do
    assert {:error, %{reason: :probe_incomplete_response, received_bytes: 0}} =
             NativeCommand.run_without_receipt(F.path(), ["exit", "0"], 5000)

    assert {:error, %{reason: :probe_incomplete_response, received_bytes: 1}} =
             NativeCommand.run_without_receipt(F.path(), ["flood", "1"], 5000)

    assert {:error, %{reason: :probe_oversize}} =
             NativeCommand.run_without_receipt(F.path(), ["version"], 5000, max_bytes: 1)
  end

  test "receipt-free collection times out instead of accepting an unterminated response" do
    # The fixture blocks on stdin and terminates on EOF when the port closes.
    assert {:error, %{reason: :probe_timeout}} =
             NativeCommand.run_without_receipt(F.path(), ["blocked-output"], 1000)
  end
end
