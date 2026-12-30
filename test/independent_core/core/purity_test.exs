Code.require_file("../../../test_support/purity.exs", __DIR__)

defmodule SubInd.PurityTest do
  use ExUnit.Case, async: true
  import SubTest.Purity

  test "independent policy and identity checks remain effect free" do
    {roots, shell} = policy(:sub)
    roots = Enum.filter(roots, &match?(["SubInd" | _], Module.split(&1)))
    check_sources!(roots)
    assert SubInd.Core.Validate in roots and SubInd.Contract.RecoveryAnchor in roots

    for mod <- roots do
      assert forbidden_imports(mod, shell) == []
    end
  end
end
