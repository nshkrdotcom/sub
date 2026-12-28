Code.require_file("../../../../core/sub_core/test_support/purity.exs", __DIR__)

defmodule SubInd.PurityTest do
  use ExUnit.Case, async: true
  import SubTest.Purity

  test "independent policy and identity checks remain effect free" do
    {roots, shell} = policy(:sub_ind)
    roots = Enum.filter(roots, &(&1 in Application.spec(:sub_ind, :modules)))
    check_sources!(roots)
    assert SubInd.Core.Validate in roots and SubInd.Contract.RecoveryAnchor in roots

    for mod <- roots do
      assert forbidden_imports(mod, shell) == []
    end
  end
end
