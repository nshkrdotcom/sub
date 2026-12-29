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

  defp validate_intent(a, raw, context, environment_order \\ :canonical) do
    with true <- RecoveryAnchor.matches?(a, raw),
         {:ok, m} <- Codec.decode(raw),
         true <- m["output_bytes"] == a.bytes and m["lease_ms"] == a.lease_ms,
         true <-
           m["detach_policy"] == if(a.lease_ms, do: "terminate_on_lease_expiry", else: "retain"),
         opts = [
           session_id: a.handle.id,
           cwd: m["cwd"],
           env_mode: :replace,
           env: Map.new(m["env"], fn [k, v] -> {k, v} end),
           stdin: String.to_existing_atom(m["stdin"]),
           stdout: String.to_existing_atom(m["stdout"]),
           stderr: String.to_existing_atom(m["stderr"]),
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
           map_size(m) == 18 and
             JSON.decode!(validated) == comparison(m, environment_order) do
      :ok
    else
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  rescue
    _ -> {:error, Error.new(:invalid_spec, :validation)}
  end

  # The native approved profile stores environment pairs in their declared
  # order. Compare their canonical meaning without rewriting the raw intent.
  # Duplicate keys still differ from the validated map and are rejected.
  defp comparison(value, environment_order) do
    value = Map.drop(value, ["detach_policy", "lease_ms"])
    if environment_order == :profile, do: Map.update!(value, "env", &Enum.sort/1), else: value
  end

  # The exact raw intent remains authoritative. A matching peer-supplied
  # digest alone does not prove the peer honored requested stream or lease policy.
  def remote_matches?(anchor, raw, opts, args) do
    with true <- RecoveryAnchor.matches?(anchor, raw),
         {:ok, value} <- Codec.decode(raw),
         true <- map_size(value) == 18,
         output = Keyword.fetch!(opts, :output),
         true <- value["stdin"] == Atom.to_string(Keyword.get(opts, :stdin, :pipe)),
         true <- value["stdout"] == Atom.to_string(Keyword.get(opts, :stdout, :capture)),
         true <- value["stderr"] == Atom.to_string(Keyword.get(opts, :stderr, :capture)),
         true <- value["args"] == args,
         true <- value["containment"] == Atom.to_string(opts[:containment]),
         true <- value["deadline_ms"] == finite(opts[:deadline_ms]),
         true <- value["drain_timeout_ms"] == opts[:drain_timeout_ms],
         true <- value["output_bytes"] == output.bytes and anchor.bytes == output.bytes,
         true <- value["overflow"] == Atom.to_string(output.overflow),
         true <- value["retention_ms"] == output.retention_ms,
         true <- value["lease_ms"] == opts[:lease_ms] and anchor.lease_ms == opts[:lease_ms],
         true <-
           value["detach_policy"] == Atom.to_string(Keyword.get(opts, :detach_policy, :retain)),
         true <- is_nil(value["idle_timeout_ms"]) and value["cancel_plan"] == [["kill", 0]],
         true <- value["required_capabilities"] == [],
         context = %{
           lifetime: :independent,
           id: nil,
           cwd: value["cwd"],
           env: %{},
           windows: value["containment"] == "strong",
           transport: :port
         },
         # Reuse the canonical local syntax checks with explicit host facts;
         # profile authorization remains the authenticated execution host's job.
         :ok <- validate_intent(anchor, raw, context, :profile) do
      true
    else
      _ -> false
    end
  rescue
    _ -> false
  end

  def remote_options(opts) do
    options =
      opts
      |> Keyword.drop([:session_id, :operation_id, :trace, :claim_ms, :stdin])
      |> Map.new()
      |> Map.put_new(:detach_policy, :retain)
      |> Map.put_new(:lease_ms, nil)
      |> Map.put_new(:stdout, :capture)
      |> Map.put_new(:stderr, :capture)

    if Keyword.get(opts, :stdin, :pipe) == :closed,
      do: Map.put(options, :stdin, :closed),
      else: options
  end

  defp finite(:infinity), do: nil
  defp finite(value), do: value
end
