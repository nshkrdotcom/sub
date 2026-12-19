defmodule Sub.Transport.Independent do
  @moduledoc false
  alias Sub.Contract.{Error, RecoveryAnchor}
  alias Sub.Transport
  alias Sub.NativeCommand
  alias Sub.Wire

  def artifact_digest do
    with {:ok, path} <- Transport.artifact(), do: digest_file(path)
  end

  defp digest_file(path) do
    case File.read(path) do
      {:ok, data} -> {:ok, hash(data)}
      _ -> {:error, Error.new(:artifact_integrity, :artifact)}
    end
  end

  defp artifact(anchor), do: Sub.Transport.Artifacts.recovery_executable(anchor.artifact)

  defp current_artifact(anchor) do
    with {:ok, path} <- Transport.artifact(),
         {:ok, digest} <- digest_file(path),
         true <- digest == anchor.artifact do
      {:ok, path}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:artifact_integrity, :recover)}
    end
  end

  def prepare(anchor, timeout) do
    deadline = now() + timeout

    with true <- RecoveryAnchor.valid?(anchor),
         {:ok, path} <- current_artifact(anchor),
         [ns, sid, inc] = RecoveryAnchor.wire(anchor)["ids"],
         {:ok, record} <-
           command(
             path,
             [
               "independent-prepare",
               anchor.path,
               ns,
               sid,
               inc,
               hex(anchor.operation_id),
               anchor.digest,
               Integer.to_string(anchor.bytes),
               Integer.to_string(anchor.claim_ms)
             ],
             anchor,
             deadline,
             nil
           ),
         true <- record["phase"] == "prepared" do
      {:ok, anchor}
    else
      {:error, %Error{code: :unreachable}} ->
        {:error, bound_error(Error.new(:outcome_unknown, :bootstrap, :reconcile), anchor)}

      {:error, %Error{} = error} ->
        {:error, bound_error(error, anchor)}

      _ ->
        {:error, bound_error(Error.new(:outcome_unknown, :bootstrap, :reconcile), anchor)}
    end
  end

  def connect(anchor, takeover, timeout, controller) do
    deadline = now() + timeout

    with true <- RecoveryAnchor.valid?(anchor),
         {:ok, path} <- if(takeover, do: artifact(anchor), else: current_artifact(anchor)),
         [ns, sid, _] = RecoveryAnchor.wire(anchor)["ids"],
         {:ok, record} <-
           command(
             path,
             ["independent-resolve", anchor.path, ns, sid],
             anchor,
             deadline,
             controller
           ),
         {:ok, key} <- credential(anchor, record),
         {:ok, left} <- remaining(deadline),
         {:ok, conn} <- open(path, anchor, record, left, controller) do
      # Key and proof exist only in this handshake stack, not in the connection
      # returned to Effects or the GenServer state/registry/telemetry.
      result = authenticate(conn, anchor, key, takeover, deadline)

      case result do
        {:ok, _, _} ->
          result

        {:error, error} ->
          Transport.close(conn)
          {:error, bound_error(error, anchor)}
      end
    else
      {:error, %Error{} = error} -> {:error, bound_error(error, anchor)}
      _ -> {:error, bound_error(Error.new(:unreachable, :attach, :reconcile), anchor)}
    end
  rescue
    _ -> {:error, Error.new(:unreachable, :attach, :reconcile)}
  end

  defp command(path, args, anchor, deadline, controller) do
    with {:ok, left} <- remaining(deadline),
         {:ok, raw} <-
           NativeCommand.run(path, args, left, controller: controller, max_bytes: 8192),
         {:ok, %{"record" => record, "lifetime_locked" => true}} <- JSON.decode(raw),
         true <- record["anchor"] == RecoveryAnchor.wire(anchor),
         true <- record["schema"] == 2 and record["profile"] == "local_vm_independent",
         true <- is_binary(record["endpoint"]) do
      {:ok, record}
    else
      # Native resolve failures include contention, expiration and invalid
      # metadata. None proves death, nor allows preparing another session.
      _ -> {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  end

  defp credential(anchor, record) do
    path = Path.join([anchor.path, hex(anchor.handle.id), "credential"])

    # Native resolve has already verified the namespace, directory, private
    # credential file, and its digest. Recheck bounded regular size and digest.
    # Same-principal replacement is outside the qualified trust boundary.
    with {:ok, %File.Stat{type: :regular, size: 32}} <- File.lstat(path),
         {:ok, key} <- read_key(path),
         true <- byte_size(key) == 32 and hash(key) == record["credential_digest"] do
      {:ok, key}
    else
      _ -> {:error, Error.new(:auth_failed, :attach, :reconcile)}
    end
  end

  defp read_key(path) do
    case File.open(path, [:read, :binary]) do
      {:ok, io} ->
        try do
          case IO.binread(io, 33) do
            key when is_binary(key) and byte_size(key) == 32 -> {:ok, key}
            _ -> :error
          end
        after
          File.close(io)
        end

      _ ->
        :error
    end
  end

  defp open(path, anchor, record, timeout, controller) do
    if match?({:win32, _}, :os.type()) do
      [ns, sid, _] = RecoveryAnchor.wire(anchor)["ids"]
      Transport.open_port(path, ["independent-bridge", anchor.path, ns, sid], controller)
    else
      Transport.open_socket(record["endpoint"], timeout, controller)
    end
  end

  defp authenticate(conn, anchor, key, takeover, deadline) do
    [ns, sid, inc] = RecoveryAnchor.wire(anchor)["ids"]
    nonce = hex(:crypto.strong_rand_bytes(32))

    hello = %{
      namespace_id: ns,
      session_id: sid,
      incarnation: inc,
      artifact: anchor.artifact,
      minor: 0,
      client_nonce: nonce,
      takeover: takeover
    }

    with :ok <- send_auth(conn, :hello, 1, hello, deadline),
         {:ok, %{kind: :challenge, request: 1, epoch: 0, payload: challenge}} <-
           recv(conn, deadline),
         %{"server_nonce" => sn, "proof" => proof} <- challenge,
         true <- digest_text?(sn) and digest_text?(proof),
         transcript =
           IO.iodata_to_binary([
             "sub-local-sp1.0/attach",
             <<0>>,
             ns,
             sid,
             inc,
             anchor.artifact,
             hex(anchor.operation_id),
             anchor.digest,
             nonce,
             sn,
             if(takeover, do: <<1>>, else: <<0>>)
           ]),
         true <- :crypto.hash_equals(proof, mac(key, transcript, "server")),
         :ok <- send_auth(conn, :auth, 2, %{proof: mac(key, transcript, "client")}, deadline),
         {:ok, %{kind: :attached, request: 2, epoch: epoch, payload: attached}} <-
           recv(conn, deadline),
         true <- epoch > 0 and attached["attachment_epoch"] == Integer.to_string(epoch),
         %{"namespace_id" => ^ns, "session_id" => ^sid, "incarnation" => ^inc} = snapshot <-
           attached["state_summary"] do
      {:ok, snapshot, %{conn | request: 2, epoch: epoch}}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:auth_failed, :attach, :reconcile)}
    end
  rescue
    _ -> {:error, Error.new(:protocol_mismatch, :attach, :reconcile)}
  end

  defp send_auth(conn, kind, req, payload, deadline) do
    with {:ok, frame} <- Wire.encode(kind, req, 0, payload),
         do: Transport.send_frame(conn, frame, deadline)
  end

  defp recv(conn, deadline) do
    case Transport.receive_frame(conn, deadline) do
      {:ok, frame} -> Wire.decode(frame)
      {:error, %Error{} = error} -> {:error, error}
      {:error, _} -> {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  end

  defp bound_error(error, %RecoveryAnchor{handle: h, operation_id: op}),
    do: %{error | session_id: h.id, operation_id: op}

  defp bound_error(error, _), do: error
  defp mac(key, transcript, role), do: hex(:crypto.mac(:hmac, :sha256, key, transcript <> role))
  defp digest_text?(d), do: is_binary(d) and Regex.match?(~r/\A[0-9a-f]{64}\z/, d)
  defp hash(data), do: hex(:crypto.hash(:sha256, data))
  defp hex(data), do: Base.encode16(data, case: :lower)
  defp now, do: System.monotonic_time(:millisecond)

  defp remaining(deadline) do
    case deadline - now() do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :attach, :reconcile)}
    end
  end
end
