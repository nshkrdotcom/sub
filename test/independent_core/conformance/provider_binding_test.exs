defmodule SubInd.ProviderBindingTest do
  use ExUnit.Case, async: true

  @tag :slow
  test "the exact trusted provider must be installed and complete before either admission path" do
    for {missing, _} <- SubInd.Provider.behaviour_info(:callbacks) do
      assert :ok =
               SubTest.Peer.run(
                 SubInd.TestProviderBinding,
                 :missing_callback,
                 [missing],
                 :without_provider
               )
    end
  end
end
