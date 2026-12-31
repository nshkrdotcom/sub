defmodule SubCore.Contract.Capabilities do
  @moduledoc "Typed runtime probe and negotiated process capabilities."
  defstruct [
    :platform,
    :arch,
    :protocol,
    :bootstrap_max_bytes,
    :native_product,
    :native_version,
    :native_variant,
    :mode,
    :control_transport,
    :data_transport,
    :separate_data_lane,
    :lifetime_kind,
    :remote_lease_ms,
    :remote_challenge_cadence_ms,
    :remote_lease_bounds_ms,
    :limits,
    :transport,
    :pipe_binary,
    :independent_stderr,
    :stdin_half_close,
    :terminal,
    :terminal_revision,
    :terminal_resize,
    :containment_available,
    :containment_actual,
    :cleanup_on_guardian_death,
    :vm_death_watch,
    :recoverable,
    :interrupt_modes,
    :terminate_modes,
    :resource_limits,
    :accounting_fields,
    :credentials,
    :limitations,
    :supported
  ]

  @type t :: %__MODULE__{}
  @atoms ~w(linux windows macos port local_socket local_pipe private_local_independent trusted_principal ram_only unix_pty conpty none root group strong kernel_job custodian best_effort current unix windows_token sigint sigterm terminal_control_byte memory_bytes pids cpu_seconds pid root_cpu_ticks root_cpu_tick_hz root_resident_bytes root_cpu_100ns cgroup_cpu cgroup_memory cpu_usec memory_peak_bytes pids_current cpu_100ns working_set_bytes job_processes root_only_descendants_unowned process_group_escape strong_requires_delegation headless_graceful_unsupported outer_job_policy windows_token_requires_pipes_and_explicit_environment windows_token_privilege_required resource_limits_require_delegation terminal_no_half_close terminal_control_byte_explicit)a
  def from_wire(m),
    do:
      struct(
        __MODULE__,
        for(k <- Map.keys(%__MODULE__{}) -- [:__struct__], do: {k, decode(m[Atom.to_string(k)])})
      )

  defp decode(v) when is_list(v), do: Enum.map(v, &decode/1)
  defp decode(v) when is_binary(v), do: Enum.find(@atoms, v, &(Atom.to_string(&1) == v))
  defp decode(v), do: v
end
