defmodule Sub.ArtifactBoundaryTest do
  use ExUnit.Case, async: true

  @tag :slow
  test "current manifest identity and bounded regular-file reads" do
    Sub.Isolated.run(Sub.IsolatedArtifacts, :manifest, [], :private)
  end

  @tag :slow
  test "direct attempts verify once even with warm VM identity" do
    assert :ok =
             Sub.Isolated.run(
               Sub.IsolatedArtifacts,
               :direct_probe,
               [Sub.TestFixture.path()],
               :private
             )
  end
end
