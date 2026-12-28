defmodule SubTest.Purity do
  @moduledoc false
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

  def policy(app) do
    # Compiled declarations survive --no-compile. The compiler's ETS tables do not.
    shared = Application.spec(:sub_core, :modules)

    shell_roots =
      for mod <- shared,
          %{opts: opts} <- Keyword.get(mod.module_info(:attributes), Boundary, []),
          opts[:top_level?],
          do: Module.split(mod)

    Enum.split_with(Application.spec(app, :modules) ++ shared, fn mod ->
      case Module.split(mod) do
        ["SubCore" | _] = path -> not Enum.any?(shell_roots, &List.starts_with?(path, &1))
        [product, layer | _] -> product in ["Sub", "SubInd"] and layer in ["Core", "Contract"]
        _ -> false
      end
    end)
  end

  def check_sources!(modules) do
    files = modules |> Enum.map(&to_string(&1.module_info(:compile)[:source])) |> Enum.uniq()

    for path <- files do
      ast = path |> File.read!() |> Code.string_to_quoted!()

      case violations(ast) do
        [] -> :ok
        bad -> raise "effects in #{path}: #{inspect(bad)}"
      end
    end
  end

  defp effect_call?(:erlang, fun), do: fun in @effect_bifs
  defp effect_call?(:crypto, fun), do: fun != :hash

  defp effect_call?(mod, fun) when mod in [DateTime, NaiveDateTime, Date, Time],
    do: fun in [:utc_now, :local_now, :utc_today]

  defp effect_call?(Path, fun), do: fun in [:expand, :absname]
  defp effect_call?(_, _), do: false

  def forbidden_imports(mod, shell) do
    {:ok, {^mod, [imports: imports]}} = :beam_lib.chunks(:code.which(mod), [:imports])

    Enum.filter(imports, fn {target, fun, _arity} ->
      name = target |> Atom.to_string() |> String.replace_prefix("Elixir.", "")

      target in shell or
        target in @effect_erlang or effect_module?(name) or
        effect_call?(target, fun)
    end)
  end

  defp effect_module?(name),
    do: Enum.any?(@effect_modules, &(name == &1 or String.starts_with?(name, &1 <> ".")))

  def violations(ast) do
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
