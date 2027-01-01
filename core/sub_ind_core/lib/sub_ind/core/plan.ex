defmodule SubInd.Core.Plan do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Wire.Codec
  alias SubInd.Contract.RecoveryAnchor
  alias SubInd.Core.Validate

  # Revalidate decoded intent without replacing the caller's exact bytes.
  def validate_local(a, raw, context) do
    if a.profile_id == "local-explicit",
      do: validate_intent(a, raw, context),
      else: {:error, Error.new(:invalid_spec, :validation)}
  end

  def validate_intent(a, raw, context, environment_order \\ :canonical) do
    with true <- RecoveryAnchor.matches?(a, raw),
         {:ok, m} <- Codec.decode(raw),
         true <- m["output_bytes"] == a.bytes and m["lease_ms"] == a.lease_ms,
         true <-
           m["detach_policy"] == if(a.lease_ms, do: "terminate_on_lease_expiry", else: "retain"),
         {:ok, bootstrap} <- bootstrap(m["bootstrap"]),
         opts = [
           session_id: a.handle.id,
           cwd: m["cwd"],
           env_mode: :replace,
           env: Map.new(m["env"], fn [k, v] -> {k, v} end),
           stdin: String.to_existing_atom(m["stdin"]),
           stdout: String.to_existing_atom(m["stdout"]),
           stderr: String.to_existing_atom(m["stderr"]),
           bootstrap: bootstrap,
           required_capabilities:
             Enum.map(m["required_capabilities"], fn [key, value] ->
               {String.to_existing_atom(key), value}
             end),
           containment: String.to_existing_atom(m["containment"]),
           deadline_ms: m["deadline_ms"] || :infinity,
           idle_timeout_ms: m["idle_timeout_ms"] || :infinity,
           drain_timeout_ms: m["drain_timeout_ms"],
           cancel_plan:
             Enum.map(m["cancel_plan"], fn [k, v] -> {String.to_existing_atom(k), v} end),
           output: %{
             bytes: a.bytes,
             overflow: String.to_existing_atom(m["overflow"]),
             retention_ms: m["retention_ms"]
           }
         ],
         {:ok, _, _, validated} <- Validate.encode_spec(m["executable"], m["args"], opts, context),
         true <-
           map_size(m) == 19 and
             JSON.decode!(validated) == comparison(m, environment_order) do
      :ok
    else
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  rescue
    _ -> {:error, Error.new(:invalid_spec, :validation)}
  end

  defp bootstrap(nil), do: {:ok, nil}

  defp bootstrap(%{"bytes_hex" => hex} = value)
       when map_size(value) == 1 and is_binary(hex) and byte_size(hex) <= 8192,
       do: Base.decode16(hex, case: :lower)

  defp bootstrap(_), do: :error

  # The native approved profile stores environment pairs in their declared
  # order. Compare their canonical meaning without rewriting the raw intent.
  # Duplicate keys still differ from the validated map and are rejected.
  defp comparison(value, environment_order) do
    value = Map.drop(value, ["detach_policy", "lease_ms"])
    if environment_order == :profile, do: Map.update!(value, "env", &Enum.sort/1), else: value
  end
end
