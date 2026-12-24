defmodule SubInd.LedgerRestartTest do
  use ExUnit.Case, async: true
  @tag :slow
  test "production ledger and dormant Connection cover activation crash cuts" do
    assert :ok = SubInd.Isolated.run(SubInd.TestLedger, :dormant, [])

    for phase <- [:reserved, :dormant, :active] do
      assert :ok = SubInd.Isolated.run(SubInd.TestLedger, :cut_history, [phase])
    end

    assert :ok = SubInd.Isolated.run(SubInd.TestLedger, :live, [])
  end

  @tag :measurement
  test "maximum local owner rows and lifecycle cost are measured" do
    assert %{rows: 64, snapshot_flat_bytes: bytes} =
             SubInd.Isolated.run(SubInd.TestLedger, :measure, [])

    assert bytes < 131_072
  end
end
