defmodule Sub.LedgerRestartTest do
  use ExUnit.Case, async: true
  @tag :slow
  test "actual local and remote data children retain their init charge after parent death" do
    assert :ok = SubTest.Peer.run(Sub.TestLedger, :data_actual_init_retirement, [])
  end

  @tag :slow
  test "parent death before data init acknowledgement retains the original starting charge" do
    assert :ok = SubTest.Peer.run(Sub.TestLedger, :data_start_retirement, [])
  end

  @tag :slow
  test "data physical receipt retains its live actor charge across ledger restart" do
    assert :ok = SubTest.Peer.run(Sub.TestLedger, :data_retirement, [])
  end

  @tag :slow
  @tag :tmp_dir
  test "persist/reply cuts preserve exact obligations and a live native actor", %{tmp_dir: dir} do
    assert :ok = SubTest.Peer.run(Sub.TestLedger, :live, [Sub.TestFixture.path(), dir])

    for {action, phase} <- [
          reserve: :reserved,
          engage: :engaged,
          final: :inactive,
          forget: :retired
        ] do
      assert :ok = SubTest.Peer.run(Sub.TestLedger, :cut_history, [action, phase])
    end

    assert :ok = SubTest.Peer.run(Sub.TestLedger, :unresolved, [])
  end

  @tag :slow
  @tag :tmp_dir
  test "terminal replies never cross failed ledger persistence", %{tmp_dir: dir} do
    for cut <- [:before_final, :after_final, :after_forget] do
      assert :ok =
               SubTest.Peer.run(Sub.TestLedger, :session_cut, [Sub.TestFixture.path(), dir, cut])
    end
  end

  @tag :measurement
  @tag timeout: 120_000
  test "maximum configured exact-row storage and lifecycle cost are measured" do
    assert %{rows: 1024, snapshot_flat_bytes: bytes} =
             SubTest.Peer.run(Sub.TestLedger, :measure, [])

    assert bytes < 4_194_304
  end
end
