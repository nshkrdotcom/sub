Code.require_file("../../../../core/sub_core/test_support/purity.exs", __DIR__)

defmodule Sub.PurityTest do
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)
  import SubTest.Purity

  test "client core and wire code contain no effects or dynamic dispatch" do
    shared = Path.expand("../../core/sub_core/lib/sub_core", @root)

    files =
      policy_files(Path.join(@root, "lib/sub")) ++
        Path.wildcard(Path.join(shared, "{wire,contract}/**/*.ex")) ++
        Enum.map(
          ~w(wire exchange observation monitors delivery parameters calls),
          &Path.join(shared, &1 <> ".ex")
        )

    assert Path.join(shared, "exchange.ex") in files
    assert Path.join(shared, "wire/codec.ex") in files

    for path <- files do
      ast = path |> File.read!() |> Code.string_to_quoted!()

      assert violations(ast) == [],
             "effects in #{Path.relative_to(path, @root)}: #{inspect(violations(ast))}"
    end
  end

  test "compiled policy imports stay inside the pure application graph" do
    modules = Application.spec(:sub, :modules) ++ Application.spec(:sub_core, :modules)
    roots = Enum.filter(modules, &pure_module?/1)

    assert SubCore.Contract.Status in roots and SubCore.Exchange in roots and
             SubCore.Wire.Codec in roots

    for mod <- roots do
      bad = forbidden_imports(mod, modules)
      assert bad == [], "effectful imports in #{inspect(mod)}: #{inspect(bad)}"
    end

    # Real compiled shell code exercises the same rule as a negative control.
    assert Enum.any?(forbidden_imports(Sub.Runtime.Ledger, modules), fn {mod, _, _} ->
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
      case Mix.Task.run("compile", ["--warnings-as-errors"]) do
        {:error, _} -> System.halt(1)
        _ -> :ok
      end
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

    assert status != 0, output
    assert output =~ "forbidden reference to SubBoundaryFixture.Shell", output
  end
end
