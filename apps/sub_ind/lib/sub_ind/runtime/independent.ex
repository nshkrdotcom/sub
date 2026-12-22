defmodule SubInd.Runtime.Independent do
  @moduledoc false
  alias SubCore.Contract.{Error}
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubInd.{Core, Transport}

  # Caller supplies a provisioned private namespace and session/operation IDs.
  # The native fence issues the incarnation before prepare. Planning does not
  # reserve a workload or START, but can initialize the empty namespace.
  # Keep the raw native JSON separate from the serializable recovery anchor.
  def plan(path, exe, args, opts, operation, claim_ms, host, at) do
    policy = Keyword.get(opts, :detach_policy, :retain)
    ttl = opts[:lease_ms]
    opts = Keyword.drop(opts, [:detach_policy, :lease_ms])

    with true <- is_binary(path) and Path.type(path) == :absolute,
         {:ok, <<_::128>> = ns} <- Base.decode16(Path.basename(path), case: :lower),
         true <- match?(<<_::128>>, operation),
         true <- is_integer(claim_ms) and claim_ms in 100..30_000,
         true <-
           (policy == :retain and is_nil(ttl)) or
             (policy == :terminate_on_lease_expiry and ttl in 300..300_000),
         {:ok, spec, _, encoded} <- Core.encode_spec(exe, args, opts, context()),
         raw =
           binary_part(encoded, 0, byte_size(encoded) - 1) <>
             ",\"detach_policy\":\"" <>
             Atom.to_string(policy) <> "\",\"lease_ms\":" <> JSON.encode!(ttl) <> "}",
         true <- byte_size(raw) <= 245_504,
         digest = Base.encode16(:crypto.hash(:sha256, raw), case: :lower),
         {:ok, artifact, incarnation} <- Transport.independent_generation(path, ns, at),
         anchor = %RecoveryAnchor{
           lease_ms: ttl,
           handle: %Handle{
             host: host,
             namespace: ns,
             id: spec.session_id,
             incarnation: incarnation
           },
           operation_id: operation,
           digest: digest,
           profile_sha256: digest,
           artifact: artifact,
           bytes: spec.native.output_bytes,
           claim_ms: claim_ms
         },
         true <- RecoveryAnchor.valid?(anchor) do
      {:ok, anchor, raw}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  rescue
    _ -> {:error, Error.new(:invalid_spec, :validation)}
  end

  # Revalidate decoded intent without replacing the caller's exact bytes.
  def validate_local(a, raw) do
    with true <- a.profile_id == "local-explicit" and RecoveryAnchor.matches?(a, raw),
         {:ok, m} <- SubCore.Wire.Codec.decode(raw),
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
         {:ok, _, _, validated} <- Core.encode_spec(m["executable"], m["args"], opts, context()),
         true <-
           map_size(m) == 18 and
             JSON.decode!(validated) == Map.drop(m, ["detach_policy", "lease_ms"]) do
      :ok
    else
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  rescue
    _ -> {:error, Error.new(:invalid_spec, :validation)}
  end

  defp context do
    %{
      lifetime: :independent,
      id: nil,
      cwd: File.cwd!(),
      env: System.get_env(),
      windows: match?({:win32, _}, :os.type()),
      transport: :port
    }
  end
end
