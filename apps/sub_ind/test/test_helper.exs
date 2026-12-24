ExUnit.start(exclude: [:slow, :measurement, :network])
Code.require_file("../../../core/sub_core/test_support/peer.exs", __DIR__)
SubInd.TestFixture.configure_placement!()
