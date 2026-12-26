defmodule Sub.PurityTest do
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)
  @effect_modules ~w(Process GenServer Task Task.Supervisor Agent Port File IO System Registry Supervisor DynamicSupervisor Application Node Erlang)
  @effect_erlang [
    :ets,
    :dets,
    :mnesia,
    :file,
    :filelib,
    :os,
    :timer,
    :rand,
    :random,
    :gen_server,
    :gen_statem,
    :proc_lib,
    :persistent_term,
    :atomics,
    :counters,
    :socket,
    :gen_tcp,
    :gen_udp
  ]
  @effect_calls [
    :send,
    :receive,
    :spawn,
    :spawn_link,
    :spawn_monitor,
    :apply,
    :make_ref,
    :self,
    :exit
  ]
  @effect_bifs @effect_calls ++
                 [
                   :monitor,
                   :demonitor,
                   :link,
                   :unlink,
                   :open_port,
                   :port_command,
                   :port_close,
                   :monotonic_time,
                   :system_time,
                   :timestamp,
                   :now,
                   :unique_integer,
                   :send_after,
                   :start_timer,
                   :cancel_timer,
                   :put,
                   :get,
                   :erase,
                   :process_info,
                   :process_flag,
                   :is_process_alive,
                   :register,
                   :unregister,
                   :whereis,
                   :halt
                 ]

  test "client core and wire code contain no effects or dynamic dispatch" do
    shared = Path.expand("../../core/sub_core/lib/sub_core", @root)

    files =
      Path.wildcard(Path.join(@root, "lib/sub/{core,contract}.ex")) ++
        Path.wildcard(Path.join(@root, "lib/sub/{core,contract}/**/*.ex")) ++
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

  defp pure_module?(mod) do
    name = Atom.to_string(mod)

    Enum.any?(
      [
        Sub.Core,
        SubCore.Wire,
        Sub.Contract,
        SubCore.Contract,
        SubCore.Exchange,
        SubCore.Observation,
        SubCore.Monitors,
        SubCore.Delivery,
        SubCore.Parameters,
        SubCore.Calls
      ],
      fn root ->
        root == mod or String.starts_with?(name, Atom.to_string(root) <> ".")
      end
    )
  end

  defp effect_call?(:erlang, fun), do: fun in @effect_bifs
  defp effect_call?(:crypto, fun), do: fun != :hash

  defp effect_call?(mod, fun) when mod in [DateTime, NaiveDateTime, Date, Time],
    do: fun in [:utc_now, :local_now, :utc_today]

  defp effect_call?(Path, fun), do: fun in [:expand, :absname]
  defp effect_call?(_, _), do: false

  defp forbidden_imports(mod, modules) do
    {:ok, {^mod, [imports: imports]}} = :beam_lib.chunks(:code.which(mod), [:imports])

    Enum.filter(imports, fn {target, fun, _arity} ->
      name = target |> Atom.to_string() |> String.replace_prefix("Elixir.", "")

      (target in modules and not pure_module?(target)) or
        target in @effect_erlang or effect_module?(name) or
        effect_call?(target, fun)
    end)
  end

  defp effect_module?(name),
    do: Enum.any?(@effect_modules, &(name == &1 or String.starts_with?(name, &1 <> ".")))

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

  defp violations(ast) do
    {_, found} =
      Macro.prewalk(ast, [], fn node, found ->
        case forbidden(node) do
          nil -> {node, found}
          label -> {node, [label | found]}
        end
      end)

    Enum.uniq(found)
  end

  defp forbidden({{:., _, [{name, _, ctx}, fun]}, meta, _})
       when is_atom(name) and is_atom(ctx) and is_atom(fun),
       do:
         if(name not in [:__MODULE__, :__ENV__] and not Keyword.get(meta, :no_parens, false),
           do: "dynamic dispatch",
           else: nil
         )

  defp forbidden({:__aliases__, _, parts}) do
    name = parts |> Enum.reject(&(&1 == :"Elixir")) |> Enum.join(".")
    if effect_module?(name), do: name
  end

  defp forbidden({directive, _, [module | _]})
       when directive in [:alias, :import, :require] and module in @effect_erlang,
       do: inspect(module)

  defp forbidden({{:., _, [module, fun]}, _, _}) when module in @effect_erlang,
    do: "#{inspect(module)}.#{fun}"

  defp forbidden({{:., _, [:erlang, fun]}, _, _}) when fun in @effect_bifs,
    do: ":erlang.#{fun}"

  defp forbidden({{:., _, [:crypto, fun]}, _, _})
       when fun in [:strong_rand_bytes, :rand_uniform, :rand_seed],
       do: ":crypto.#{fun}"

  defp forbidden({{:., _, [{:__aliases__, _, [:Kernel]}, fun]}, _, _}) when fun in @effect_bifs,
    do: "Kernel.#{fun}"

  defp forbidden({{:., _, [{:__aliases__, _, [module]}, fun]}, _, _})
       when module in [:DateTime, :NaiveDateTime, :Date, :Time] and
              fun in [:utc_now, :local_now, :utc_today],
       do: "#{module}.#{fun}"

  defp forbidden({{:., _, [{:__aliases__, _, [:Path]}, fun]}, _, _})
       when fun in [:expand, :absname],
       do: "Path.#{fun}"

  defp forbidden({name, _, args}) when name in @effect_calls and is_list(args),
    do: Atom.to_string(name)

  defp forbidden(_), do: nil
end
