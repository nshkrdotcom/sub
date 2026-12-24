defmodule Sub.LedgerRestartTest do
  use ExUnit.Case, async: true
  @tag :slow
  @tag :tmp_dir
  test "persist/reply cuts preserve exact obligations and a live native actor", %{tmp_dir: dir} do
    assert :ok = Sub.Isolated.run(Sub.TestLedger, :live, [Sub.TestFixture.path(), dir])

    for {action, phase} <- [
          reserve: :reserved,
          engage: :engaged,
          final: :inactive,
          forget: :retired
        ] do
      assert :ok = Sub.Isolated.run(Sub.TestLedger, :cut_history, [action, phase])
    end

    assert :ok = Sub.Isolated.run(Sub.TestLedger, :unresolved, [])
  end

  @tag :measurement
  @tag timeout: 120_000
  test "maximum configured exact-row storage and lifecycle cost are measured" do
    assert %{rows: 1024, snapshot_flat_bytes: bytes} =
             Sub.Isolated.run(Sub.TestLedger, :measure, [])

    assert bytes < 4_194_304
  end
end
