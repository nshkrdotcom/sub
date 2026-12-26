defmodule SubInd.Contract.RecoveryAnchor do
  @moduledoc "Persisted identity of a planned Independent operation. Contains no authentication key."
  alias SubInd.Contract.Handle

  # Private local profile. An anchor identifies the original authority and
  # admitted intent; it never contains the authentication credential.
  # The private handle's incarnation is the native namespace generation.
  # Retirement fences this incarnation before terminal metadata is removed.
  @enforce_keys [:handle, :operation_id, :digest, :artifact, :bytes, :claim_ms]
  defstruct @enforce_keys ++
              [
                profile_id: "local-explicit",
                profile_sha256: nil,
                lease_ms: nil
              ]

  @type t :: %__MODULE__{}
  def valid?(
        %__MODULE__{
          handle: %Handle{
            host: host,
            namespace: <<_::128>>,
            id: <<_::128>>,
            incarnation: <<_::128>>
          },
          operation_id: <<_::128>>,
          digest: digest,
          artifact: artifact,
          bytes: bytes,
          claim_ms: claim,
          profile_id: profile,
          profile_sha256: hash,
          lease_ms: ttl
        } = a
      ) do
    <<0::128>> not in [a.operation_id, a.handle.namespace, a.handle.id] and
      (profile != "local-explicit" or hash == digest) and
      Enum.all?([host, profile], &valid_name?/1) and
      Enum.all?([hash, digest, artifact], &fixed_digest?/1) and
      limits?(ttl, bytes, claim)
  end

  def valid?(_), do: false

  defp valid_name?(name),
    do:
      is_binary(name) and byte_size(name) in 1..256 and String.valid?(name) and
        not String.contains?(name, <<0>>)

  defp limits?(ttl, bytes, claim),
    do: (is_nil(ttl) or ttl in 300..300_000) and bytes in 0..67_108_864 and claim in 100..30_000

  def wire(a) do
    %{
      "ids" => Enum.map([a.handle.namespace, a.handle.id, a.handle.incarnation], &hex/1),
      "operation" => hex(a.operation_id),
      "digest" => a.digest,
      "artifact" => a.artifact,
      "bytes" => a.bytes,
      "claim_ms" => a.claim_ms,
      "host" => a.handle.host,
      "profile_id" => a.profile_id,
      "profile_sha256" => a.profile_sha256,
      "principal" => "local",
      "lease_ms" => a.lease_ms
    }
  end

  def portable(a) do
    h = a.handle

    %{
      "v" => 2,
      "host_id" => h.host,
      "namespace_id" => hex(h.namespace),
      "generation" => hex(h.incarnation),
      "session_id" => hex(h.id),
      "operation_id" => hex(a.operation_id),
      "intent_sha256" => a.digest,
      "artifact_sha256" => a.artifact,
      "profile_id" => a.profile_id,
      "profile_sha256" => a.profile_sha256,
      "retained_bytes" => a.bytes,
      "claim_ms" => a.claim_ms
    }
  end

  def hash(a) do
    m = portable(a)

    fields =
      Enum.map(
        ~w(v host_id namespace_id generation session_id operation_id intent_sha256 artifact_sha256 profile_id profile_sha256 retained_bytes claim_ms),
        &to_string(Map.fetch!(m, &1))
      )

    hex(:crypto.hash(:sha256, ["sub-anchor-v2", 0, fields(fields)]))
  end

  def fields(values), do: Enum.map(values, fn v -> <<byte_size(v)::32, v::binary>> end)

  def matches?(a, raw),
    do:
      valid?(a) and is_binary(raw) and byte_size(raw) in 1..245_504 and
        hex(:crypto.hash(:sha256, raw)) == a.digest

  defp fixed_digest?(d), do: is_binary(d) and Regex.match?(~r/\A[0-9a-f]{64}\z/, d)
  defp hex(b), do: Base.encode16(b, case: :lower)
end
