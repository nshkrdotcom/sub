defmodule SubCore.Contract.Error do
  @moduledoc """
  Structured, sanitized operational failure with explicit retry classification.

  Local wait expiration uses `:timeout` at `:await` with
  `%{scope: :local_wait}` and retains the original ticket. `:worker_failed`,
  `:cancelled` and `:output_limit` describe local Run orchestration. Local
  `:await` and `:agent` stages are deliberately separate from accepted native
  wire stages. `from_wire/1` never extends that native vocabulary for them.
  """
  defexception code: :unknown,
               stage: :unknown,
               operation_id: nil,
               session_id: nil,
               native: nil,
               retry: :never,
               detail: %{}

  @type t :: %__MODULE__{
          code: atom(),
          stage: atom(),
          operation_id: binary() | nil,
          session_id: binary() | nil,
          native: map() | nil,
          retry: :safe | :reconcile | :never,
          detail: map()
        }
  @impl true
  def message(e), do: "sub #{e.code} at #{e.stage} (retry: #{e.retry})"

  @codes ~w(unauthorized host_unreachable version_mismatch profile_mismatch invalid_spec unsupported_platform unsupported_capability unsupported_launcher artifact_missing artifact_integrity build_mismatch namespace_busy namespace_unverifiable namespace_not_quiescent generation_retired generation_retiring capacity_conflict persistence_unavailable manifest_corrupt session_exists attachment_busy unreachable quota_exceeded containment_unavailable signal_failed spawn_failed bootstrap_failed auth_failed protocol_mismatch stale_attachment guardian_lost outcome_unknown operation_expired busy stdin_closed output_gap timeout cleanup_unconfirmed not_finalized not_found monitor_overrun transport_down)a
  @stages ~w(validation transport_selection artifact bootstrap attach start spawn running_publication write op_status close_stdin read ack storage request control kill cancel interrupt terminate resize forget wait monitor recover run probe transport lease data bind_data unbind_data)a
  @spec new(atom(), atom(), :safe | :reconcile | :never, map()) :: t()
  def new(code, stage, retry \\ :never, detail \\ %{}),
    do: %__MODULE__{code: code, stage: stage, retry: retry, detail: detail}

  @spec from_wire(map()) :: t()
  def from_wire(e) do
    %__MODULE__{
      code: known(e["code"], @codes, :protocol_mismatch),
      stage: known(e["stage"], @stages, :transport),
      retry: known(e["retry"], [:safe, :reconcile, :never], :never),
      native: e["native"],
      detail: e["detail"] || %{}
    }
  end

  defp known(s, atoms, default), do: Enum.find(atoms, default, &(Atom.to_string(&1) == s))
end
