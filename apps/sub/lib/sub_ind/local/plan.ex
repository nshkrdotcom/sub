defmodule SubInd.Local.Plan do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Contract.{Handle, RecoveryAnchor}
  alias SubInd.Core.Validate
  alias SubInd.Local.Independent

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
         ctx = Map.put(context(), :native_fields, %{detach_policy: policy, lease_ms: ttl}),
         {:ok, spec, digest, raw} <- Validate.encode_spec(exe, args, opts, ctx),
         {:ok, artifact, incarnation} <- Independent.generation(path, ns, at),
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

  def validate_local(anchor, raw),
    do: SubInd.Core.Plan.validate_local(anchor, raw, context())

  defp context do
    %{
      lifetime: :independent,
      id: nil,
      cwd: File.cwd!(),
      env: &System.get_env/0,
      windows: match?({:win32, _}, :os.type()),
      transport: :port
    }
  end
end
