defmodule SubInd.ArtifactBoundaryTest do
  use ExUnit.Case, async: true

  @tag :slow
  test "obsolete files and receipts cannot select a helper for any bootstrap operation" do
    SubTest.Peer.run(SubInd.Local.IsolatedArtifacts, :obsolete, [], :private)
  end

  @tag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)
  @tag :slow
  test "changed current digest refuses an original live owner without takeover" do
    SubInd.Local.TestFixture.require_live_placement!()

    args = [
      SubInd.Local.TestFixture.path(),
      SubInd.Local.TestFixture.private_dir!(),
      SubInd.Local.TestFixture.private_dir!()
    ]

    SubTest.Peer.run(SubInd.Local.IsolatedArtifacts, :live, args, :private)
  end
end
