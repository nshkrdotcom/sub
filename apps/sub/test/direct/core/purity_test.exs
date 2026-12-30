Code.require_file("../../../../../core/sub_core/test_support/purity.exs", __DIR__)

defmodule Sub.PurityTest do
  use ExUnit.Case, async: true

  @root Path.expand("../../..", __DIR__)
  import SubTest.Purity

  test "client core and shared policy have no effects or dynamic dispatch" do
    {roots, shell} = policy(:sub)

    assert SubCore.Contract.Status in roots and SubCore.Exchange in roots and
             SubCore.Wire.Codec in roots and SubCore.Deadline in roots and
             Sub.Core.Validate in roots

    check_sources!(roots)

    for mod <- roots do
      bad = forbidden_imports(mod, shell)
      assert bad == [], "effectful imports in #{inspect(mod)}: #{inspect(bad)}"
    end

    # Real compiled shell code exercises the same rule as a negative control.
    assert Enum.any?(forbidden_imports(Sub.Runtime.Ledger, shell), fn {mod, _, _} ->
             mod == :persistent_term
           end)
  end

  test "purity checker rejects direct and aliased effects" do
    ast =
      @root
      |> Path.join("test_fixtures/purity/impure.exs")
      |> File.read!()
      |> Code.string_to_quoted!()

    assert Enum.sort(violations(ast)) ==
             Enum.sort([
               "File",
               ":erlang.monotonic_time",
               "apply",
               "send",
               "dynamic dispatch",
               ":os.timestamp"
             ])
  end

  @tag :slow
  test "Boundary compilation rejects a dependency from core to shell" do
    fixture = Path.join(@root, "test_fixtures/boundary")
    erl = System.find_executable("erl") || raise "erl missing"
    paths = Enum.flat_map(:code.get_path(), fn path -> ["-pa", List.to_string(path)] end)

    script = """
    Mix.start()
    Mix.Project.in_project(:sub_boundary_fixture, ".", fn _ ->
      {:error, diagnostics} = Mix.Task.run("compile", ["--warnings-as-errors", "--return-errors"])
      [%{compiler_name: "boundary", file: file}] = diagnostics
      true = Path.expand(file) == Path.expand("lib/core.ex")
    end)
    """

    {output, status} =
      System.cmd(
        erl,
        ["-noshell"] ++ paths ++ ["-s", "elixir", "start_cli", "-extra", "-e", script],
        cd: fixture,
        stderr_to_stdout: true,
        env: [
          {"SUB_BOUNDARY_PATH",
           Path.join(System.get_env("MIX_DEPS_PATH", Path.join(@root, "deps")), "boundary")},
          {"MIX_ENV", "test"},
          {"MIX_BUILD_PATH", nil},
          {"MIX_DEPS_PATH", nil}
        ]
      )

    assert status == 0, output
  end
end
