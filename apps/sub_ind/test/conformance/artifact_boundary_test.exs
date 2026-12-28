defmodule SubInd.ArtifactBoundaryTest do
  use ExUnit.Case, async: true

  @tag :slow
  test "obsolete files and receipts cannot select a helper for any bootstrap operation" do
    SubTest.Peer.run(SubInd.IsolatedArtifacts, :obsolete, [], :private)
  end

  @tag SubInd.TestFixture.placement_tags(:requires_independent_placement)
  @tag :slow
  test "changed current digest refuses an original live owner without takeover" do
    SubInd.TestFixture.require_live_placement!()

    args = [
      SubInd.TestFixture.path(),
      SubInd.TestFixture.private_dir!(),
      SubInd.TestFixture.private_dir!()
    ]

    SubTest.Peer.run(SubInd.IsolatedArtifacts, :live, args, :private)
  end
end
