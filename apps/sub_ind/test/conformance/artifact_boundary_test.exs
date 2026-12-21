defmodule SubInd.ArtifactBoundaryTest do
  use ExUnit.Case, async: true

  test "obsolete files and receipts cannot select a helper for any bootstrap operation" do
    SubInd.Isolated.run(SubInd.IsolatedArtifacts, :obsolete, [])
  end

  @tag :requires_independent_placement
  test "changed current digest refuses an original live owner without takeover" do
    SubInd.TestFixture.require_live_placement!()

    args = [
      SubInd.TestFixture.path(),
      SubInd.TestFixture.private_dir!(),
      SubInd.TestFixture.private_dir!()
    ]

    SubInd.Isolated.run(SubInd.IsolatedArtifacts, :live, args)
  end
end
