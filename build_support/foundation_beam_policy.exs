defmodule SubBuild.Foundation.BeamPolicy do
  @moduledoc false
  @effect_modules [Process, Task, GenServer, Agent, System, File, Port, IO, Node,
    Supervisor, DynamicSupervisor, Application, :ets, :dets, :persistent_term,
    :os, :file, :filelib, :gen_server, :gen_statem, :gen_tcp, :gen_udp, :ssl,
    :socket, :telemetry, :timer, :logger, Logger, :code]
  @effect_bifs ~w(send send_after start_timer cancel_timer read_timer spawn spawn_link spawn_monitor
    spawn_opt monitor demonitor link unlink exit halt port_open open_port port_command
    port_close port_connect process_flag register unregister registered whereis put get erase get_keys
    make_ref unique_integer alias unalias monotonic_time system_time timestamp
    time_offset now date time localtime universaltime garbage_collect is_process_alive
    process_info system_info processes ports port_info statistics system_flag
    check_process_code load_module delete_module purge_module get_cookie set_cookie
    nodes node setnode disconnect_node trace trace_pattern trace_info suspend_process
    resume_process group_leader process_display display display_string)a
  @code_effects ~w(compile_string compile_quoted compile_file eval_string eval_quoted
    eval_file load_file require_file ensure_loaded ensure_loaded! ensure_compiled
    ensure_compiled! ensure_all_loaded append_path prepend_path delete_path
    put_compiler_option compiler_options unrequire_files)a

  def forbidden(imports) do
    Enum.filter(imports, fn {owner, name, _} ->
      owner in @effect_modules or (owner == :erlang and name in @effect_bifs) or
        (owner == Code and name in @code_effects) or
        (owner == :crypto and name in [:strong_rand_bytes, :strong_rand_range, :rand_seed]) or
        (owner == :rand and name in [:uniform, :normal, :seed, :bytes])
    end)
  end
  def receive?({:receive, _, _}), do: true
  def receive?({:receive, _, _, _, _}), do: true
  def receive?(tuple) when is_tuple(tuple), do: tuple |> Tuple.to_list() |> Enum.any?(&receive?/1)
  def receive?(list) when is_list(list), do: Enum.any?(list, &receive?/1)
  def receive?(_), do: false
end
