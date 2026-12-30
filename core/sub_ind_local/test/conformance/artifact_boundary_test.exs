defmodule SubInd.ArtifactBoundaryTest do
  use ExUnit.Case, async: true

  @tag :slow
  test "obsolete files and receipts cannot select a helper for any bootstrap operation" do
    SubTest.Peer.run(SubIndLocal.IsolatedArtifacts, :obsolete, [], :private)
  end

  @tag SubIndLocal.TestFixture.placement_tags(:requires_independent_placement)
  @tag :slow
  test "changed current digest refuses an original live owner without takeover" do
    SubIndLocal.TestFixture.require_live_placement!()

    args = [
      SubIndLocal.TestFixture.path(),
      SubIndLocal.TestFixture.private_dir!(),
      SubIndLocal.TestFixture.private_dir!()
    ]

    SubTest.Peer.run(SubIndLocal.IsolatedArtifacts, :live, args, :private)
  end
end
