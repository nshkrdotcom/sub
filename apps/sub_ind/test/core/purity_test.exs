Code.require_file("../../../../core/sub_core/test_support/purity.exs", __DIR__)

defmodule SubInd.PurityTest do
  use ExUnit.Case, async: true
  import SubTest.Purity

  test "independent policy and identity checks remain effect free" do
    root = Path.expand("../../lib/sub_ind", __DIR__)
    paths = policy_files(root)
    assert Path.join(root, "core/validate.ex") in paths
    assert Path.join(root, "contract/recovery_anchor.ex") in paths

    for path <- paths do
      ast = path |> File.read!() |> Code.string_to_quoted!()
      assert violations(ast) == [], "effects in #{path}: #{inspect(violations(ast))}"
    end

    modules = Application.spec(:sub_ind, :modules) ++ Application.spec(:sub_core, :modules)
    roots = Enum.filter(modules, &pure_module?/1)
    assert SubInd.Core.Validate in roots and SubInd.Contract.RecoveryAnchor in roots

    for mod <- roots do
      assert forbidden_imports(mod, modules) == []
    end
  end
end
