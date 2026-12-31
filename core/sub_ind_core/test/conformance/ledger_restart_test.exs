defmodule SubInd.LedgerRestartTest do
  use ExUnit.Case, async: true
  @tag :slow
  test "parent death before data init acknowledgement retains the original starting charge" do
    assert :ok = SubTest.Peer.run(SubInd.TestLedger, :data_start_retirement, [])
  end

  @tag :slow
  test "transport receipts retain live actors through restart and release after actual DOWN" do
    for kind <- [:data, :control] do
      assert :ok = SubTest.Peer.run(SubInd.TestLedger, :transport_retirement, [kind])
    end
  end

  @tag :slow
  test "production ledger and dormant Connection cover activation crash cuts" do
    assert :ok = SubTest.Peer.run(SubInd.TestLedger, :dormant, [])

    for phase <- [:reserved, :dormant, :active] do
      assert :ok = SubTest.Peer.run(SubInd.TestLedger, :cut_history, [phase])
    end

    assert :ok = SubTest.Peer.run(SubInd.TestLedger, :live, [])
  end

  @tag :slow
  test "the ledger releases once after both actor exit orders" do
    for first <- [:actor, :owner] do
      assert :ok = SubTest.Peer.run(SubInd.TestLedger, :retirement_order, [first])
    end
  end

  @tag :measurement
  test "maximum local owner rows and lifecycle cost are measured" do
    assert %{rows: 64, snapshot_flat_bytes: bytes} =
             SubTest.Peer.run(SubInd.TestLedger, :measure, [])

    assert bytes < 131_072
  end
end
