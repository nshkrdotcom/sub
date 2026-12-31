defmodule SubCore.CommandObservationTest do
  use ExUnit.Case, async: true
  alias SubCore.CommandObservation, as: Command

  test "caller timeout and late root exit cannot release the original open pipe" do
    original = Command.new(:external, 100, 16)
    {expired, [{:reply, {:error, %{reason: :probe_timeout}}}]} = Command.step(original, :deadline, 100)
    {exited, []} = Command.step(expired, {:exit, 0}, 101)
    refute exited.retired?
    {eof, [:close]} = Command.step(exited, :eof, 102)
    refute eof.retired?
    {retired, [:retired]} = Command.step(eof, :port_down, 103)
    assert retired.retired? and retired.reported?
    assert {^retired, []} = Command.step(retired, {:exit, 0}, 104)
  end

  test "EOF and Port DOWN without the original exit status remain unresolved" do
    {eof, []} = Command.step(Command.new(:external, 100, 16), :eof, 10)
    {closed, [{:reply, {:error, %{reason: :probe_closed}}}]} = Command.step(eof, :port_down, 11)
    refute closed.retired?
    {retired, [:retired]} = Command.step(closed, {:exit, 7}, 12)
    assert retired.retired?
  end

  test "oversize is final for the caller while the late native receipt remains cleanup-only" do
    {large, [{:reply, {:error, %{reason: :probe_oversize}}}, :receipt]} =
      Command.step(Command.new(:native, 100, 1), {:data, "ready\n"}, 10)
    assert large.bytes == <<>>
    {received, []} = Command.step(large, :receipt_sent, 11)
    {exited, []} = Command.step(received, {:exit, 0}, 12)
    {eof, [:close]} = Command.step(exited, :eof, 13)
    {retired, [:retired]} = Command.step(eof, :port_down, 14)
    assert retired.retired?
  end
end
