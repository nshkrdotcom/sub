defmodule Sub.ArtifactBoundaryTest do
  use ExUnit.Case, async: true

  test "current manifest identity and bounded regular-file reads" do
    Sub.Isolated.run(Sub.IsolatedArtifacts, :manifest, [])
  end

  test "direct attempts verify once even with warm VM identity" do
    assert :ok = Sub.Isolated.run(Sub.IsolatedArtifacts, :direct_probe, [Sub.TestFixture.path()])
  end

  test "obsolete files and receipts cannot select a helper for any bootstrap operation" do
    Sub.Isolated.run(Sub.IsolatedArtifacts, :obsolete, [])
  end

  @tag :requires_independent_placement
  test "changed current digest refuses an original live owner without takeover" do
    Sub.TestFixture.require_live_placement!()

    args = [
      Sub.TestFixture.path(),
      Sub.TestFixture.private_dir!(),
      Sub.TestFixture.private_dir!()
    ]

    Sub.Isolated.run(Sub.IsolatedArtifacts, :live, args)
  end
end
