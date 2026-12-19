defmodule Sub.Runtime.Independent do
  @moduledoc false
  alias Sub.Contract.{Error, Handle, RecoveryAnchor}
  alias Sub.{Core, Transport}

  # Caller supplies a provisioned private namespace and stable IDs. Planning
  # resolves local environment exactly once and does not prepare or START.
  # Keep the raw native JSON separate from the serializable recovery anchor.
  def plan(path, exe, args, opts, incarnation, operation, claim_ms) do
    with true <- is_binary(path) and Path.type(path) == :absolute,
         {:ok, <<_::128>> = ns} <- Base.decode16(Path.basename(path), case: :lower),
         true <- match?(<<_::128>>, incarnation) and match?(<<_::128>>, operation),
         {:ok, spec, digest} <- Core.validate(exe, args, opts, context()),
         {:ok, artifact} <- Transport.artifact_digest(),
         anchor = %RecoveryAnchor{
           path: path,
           handle: %Handle{namespace: ns, id: spec.session_id, incarnation: incarnation},
           operation_id: operation,
           digest: digest,
           artifact: artifact,
           bytes: spec.native.output_bytes,
           claim_ms: claim_ms
         },
         true <- RecoveryAnchor.valid?(anchor),
         raw = JSON.encode!(spec.native),
         true <- Base.encode16(:crypto.hash(:sha256, raw), case: :lower) == digest do
      {:ok, anchor, raw}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  rescue
    _ -> {:error, Error.new(:invalid_spec, :validation)}
  end

  defp context do
    %{
      lifetime: :independent,
      owner: self(),
      id: nil,
      cwd: File.cwd!(),
      env: System.get_env(),
      windows: match?({:win32, _}, :os.type()),
      transport: :port
    }
  end
end
