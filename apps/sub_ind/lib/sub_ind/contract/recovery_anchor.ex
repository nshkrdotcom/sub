defmodule SubInd.Contract.RecoveryAnchor do
  @moduledoc "Persisted identity of a planned Independent operation. Contains no authentication key."
  alias SubInd.Contract.Handle

  # Private local profile. An anchor identifies the original authority and
  # admitted intent; it never contains the authentication credential.
  # The private handle's incarnation is the native namespace generation.
  # Retirement fences this incarnation before terminal metadata is removed.
  @enforce_keys [:path, :handle, :operation_id, :digest, :artifact, :bytes, :claim_ms]
  defstruct @enforce_keys ++ [profile: :local_vm_independent]

  @type t :: %__MODULE__{}
  def valid?(%__MODULE__{
        path: path,
        handle: %Handle{namespace: <<_::128>>, id: <<_::128>>, incarnation: <<_::128>>},
        operation_id: <<_::128>>,
        digest: digest,
        artifact: artifact,
        bytes: bytes,
        claim_ms: claim,
        profile: :local_vm_independent
      }) do
    is_binary(path) and byte_size(path) in 1..4096 and String.valid?(path) and
      not String.contains?(path, <<0>>) and fixed_digest?(digest) and fixed_digest?(artifact) and
      is_integer(bytes) and bytes in 0..67_108_864 and is_integer(claim) and claim in 100..30_000
  end

  def valid?(_), do: false

  def wire(a) do
    %{
      "ids" => Enum.map([a.handle.namespace, a.handle.id, a.handle.incarnation], &hex/1),
      "operation" => hex(a.operation_id),
      "digest" => a.digest,
      "artifact" => a.artifact,
      "bytes" => a.bytes,
      "claim_ms" => a.claim_ms
    }
  end

  defp fixed_digest?(d), do: is_binary(d) and Regex.match?(~r/\A[0-9a-f]{64}\z/, d)
  defp hex(b), do: Base.encode16(b, case: :lower)
end
