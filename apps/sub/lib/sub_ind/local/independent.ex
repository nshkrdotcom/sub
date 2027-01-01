defmodule SubInd.Local.Independent do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Wire
  alias SubCore.Host.NativeCommand
  alias SubInd.Contract.RecoveryAnchor
  alias SubInd.Transport
  alias SubInd.Local.Artifacts

  def generation(path, <<_::128>> = namespace, at \\ now() + 30_000) do
    ns = hex(namespace)

    with {:ok, %{path: exe, sha256: digest, binding: %{path: ^path}}} <-
           Artifacts.for_namespace(namespace, :current),
         {:ok, _} <- remaining(at),
         {:ok, raw} <-
           NativeCommand.run(exe, ["independent-generation", path, ns], at, max_bytes: 1024),
         {:ok, receipt} <- JSON.decode(raw) do
      generation_receipt(receipt, ns, digest)
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:namespace_unverifiable, :bootstrap, :reconcile)}
    end
  end

  defp generation_receipt(receipt, ns, digest) do
    case receipt do
      %{"schema" => 1, "namespace" => ^ns, "artifact" => ^digest, "incarnation" => inc}
      when map_size(receipt) == 4 and is_binary(inc) ->
        case Base.decode16(inc, case: :lower) do
          {:ok, <<_::128>> = incarnation} -> {:ok, digest, incarnation}
          _ -> {:error, Error.new(:namespace_unverifiable, :bootstrap, :reconcile)}
        end

      %{"schema" => 1, "namespace" => ^ns, "artifact" => ^digest, "reason" => reason}
      when map_size(receipt) == 4 ->
        {code, retry} =
          generation_error(reason)

        {:error, Error.new(code, :bootstrap, retry, %{reason: reason})}

      _ ->
        {:error, Error.new(:namespace_unverifiable, :bootstrap, :reconcile)}
    end
  end

  defp generation_error(reason) do
    case reason do
      "guard_busy" -> {:namespace_busy, :safe}
      "record_limit" -> {:quota_exceeded, :safe}
      "generation_retiring" -> {:generation_retiring, :reconcile}
      "build_mismatch" -> {:build_mismatch, :never}
      _ -> {:namespace_unverifiable, :reconcile}
    end
  end

  # Explicit private lifecycle operation; no implicit rotation on quota.
  def retire(path, <<_::128>> = incarnation, audit, operation, at) when is_binary(path) do
    inc = hex(incarnation)
    op = hex(operation)

    with true <- Path.type(path) == :absolute,
         ns = Path.basename(path),
         {:ok, <<_::128>> = namespace} <- Base.decode16(ns, case: :lower),
         {:ok, %{path: exe, sha256: digest, binding: %{path: ^path}}} <-
           Artifacts.for_namespace(namespace),
         {:ok, _} <- remaining(at),
         {:ok, raw} <-
           NativeCommand.run(exe, ["independent-retire", path, ns, inc, audit, op], at,
             max_bytes: 1024
           ),
         {:ok, receipt} <- JSON.decode(raw) do
      retirement_receipt(receipt, ns, digest, inc, op, incarnation)
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:outcome_unknown, :bootstrap, :reconcile)}
    end
  rescue
    _ -> {:error, Error.new(:outcome_unknown, :bootstrap, :reconcile)}
  end

  def retire(_, _, _, _, _), do: {:error, Error.new(:invalid_spec, :validation)}

  defp retirement_receipt(receipt, ns, digest, inc, op, incarnation) do
    case receipt do
      %{
        "schema" => 1,
        "namespace" => ^ns,
        "artifact" => ^digest,
        "retired" => ^inc,
        "operation_id" => ^op,
        "incarnation" => current
      }
      when map_size(receipt) == 6 ->
        with {:ok, <<next::128>> = generation} <- Base.decode16(current, case: :lower),
             <<previous::128>> <- incarnation,
             true <- next == previous + 1 do
          {:ok, generation}
        else
          _ -> {:error, Error.new(:outcome_unknown, :bootstrap, :reconcile)}
        end

      %{
        "schema" => 1,
        "namespace" => ^ns,
        "artifact" => ^digest,
        "incarnation" => ^inc,
        "reason" => reason
      }
      when map_size(receipt) == 5 ->
        {code, retry} =
          case reason do
            "guard_busy" -> {:namespace_busy, :safe}
            "generation_retired" -> {:generation_retired, :never}
            "build_mismatch" -> {:build_mismatch, :never}
            "not_quiescent" -> {:namespace_not_quiescent, :safe}
            _ -> {:outcome_unknown, :reconcile}
          end

        {:error, Error.new(code, :bootstrap, retry, %{reason: reason, incarnation: incarnation})}

      _ ->
        {:error, Error.new(:outcome_unknown, :bootstrap, :reconcile)}
    end
  end

  defp bound_artifact(anchor, access) do
    with {:ok, %{path: path, sha256: digest, binding: binding}} <-
           Artifacts.for_namespace(anchor.handle.namespace, access) do
      if digest == anchor.artifact do
        {:ok, path, binding.path}
      else
        {:error,
         Error.new(:build_mismatch, :recover, :never, %{
           namespace: anchor.handle.namespace,
           incarnation: anchor.handle.incarnation,
           expected: anchor.artifact,
           current: digest
         })}
      end
    end
  end

  def prepare(anchor, deadline) do
    with {:ok, _} <- before_effect(deadline),
         true <- RecoveryAnchor.valid?(anchor),
         {:ok, path, dir} <- bound_artifact(anchor, :current),
         [ns, sid, inc] = RecoveryAnchor.wire(anchor)["ids"],
         {:ok, record} <-
           command(
             path,
             [
               "independent-prepare",
               dir,
               ns,
               sid,
               inc,
               hex(anchor.operation_id),
               anchor.digest,
               Integer.to_string(anchor.bytes),
               Integer.to_string(anchor.claim_ms),
               anchor.handle.host,
               anchor.profile_id,
               anchor.profile_sha256,
               "local",
               to_string(anchor.lease_ms || :retain)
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

  def connect(anchor, claim, at, deadline, controller) do
    with {:ok, _} <- before_effect(at),
         {:ok, _} <- remaining(deadline),
         true <- RecoveryAnchor.valid?(anchor),
         {:ok, path, dir} <-
           bound_artifact(anchor, if(claim.mode != "connect", do: :recover, else: :current)),
         [ns, sid, inc] = RecoveryAnchor.wire(anchor)["ids"],
         {:ok, conn, key} <- open(path, anchor, [dir, ns, sid, inc], deadline, controller, claim) do
      # Key and proof exist only in this handshake stack, not in the connection
      # returned to the connection owner state, registry or telemetry.
      result = authenticate(conn, anchor, key, claim, deadline)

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
    with {:ok, _} <- remaining(deadline),
         {:ok, raw} <-
           NativeCommand.run(path, args, deadline, controller: controller, max_bytes: 8192),
         {:ok, receipt} <- JSON.decode(raw) do
      decode_receipt(receipt, args, anchor)
    else
      # Native resolve failures include contention, expiration and invalid
      # metadata. None proves death, nor allows preparing another session.
      {:error, %Error{} = error} ->
        {:error, error}

      {:error, %{reason: :probe_timeout, effect: :not_applied}} ->
        {:error, Error.new(:timeout, :attach, :safe, %{effect: :not_applied})}

      _ ->
        {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  end

  defp decode_receipt(
         %{"record" => record, "lifetime_locked" => true} = receipt,
         _args,
         anchor
       )
       when is_map(record) and map_size(receipt) == 2 do
    if record["anchor"] == RecoveryAnchor.wire(anchor) and
         record["schema"] == 1 and record["profile"] == "local_vm_independent" and
         is_binary(record["endpoint"]) do
      {:ok, record}
    else
      {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  end

  defp decode_receipt(
         %{
           "schema" => 1,
           "kind" => "prepare_refusal",
           "stage" => "bootstrap",
           "effect" => "not_reserved_by_attempt",
           "reason" => reason,
           "anchor" => wire
         } = receipt,
         ["independent-prepare" | _],
         anchor
       )
       when map_size(receipt) == 6 do
    with true <- wire == RecoveryAnchor.wire(anchor),
         {code, retry} <- refusal_reason(reason) do
      {:error,
       Error.new(code, :bootstrap, retry, %{
         effect: :not_reserved_by_attempt,
         reason: reason,
         namespace: anchor.handle.namespace,
         incarnation: anchor.handle.incarnation
       })}
    else
      _ -> {:error, Error.new(:unreachable, :attach, :reconcile)}
    end
  end

  defp decode_receipt(_, _, _), do: {:error, Error.new(:unreachable, :attach, :reconcile)}

  defp refusal_reason("guard_busy"), do: {:namespace_busy, :safe}
  defp refusal_reason("record_limit"), do: {:quota_exceeded, :safe}
  defp refusal_reason("resource_limit"), do: {:quota_exceeded, :safe}
  defp refusal_reason("identity_exists"), do: {:session_exists, :reconcile}
  defp refusal_reason("invalid_endpoint"), do: {:invalid_spec, :never}
  defp refusal_reason("metadata_unverifiable"), do: {:namespace_unverifiable, :reconcile}
  defp refusal_reason("generation_retired"), do: {:generation_retired, :never}
  defp refusal_reason("generation_retiring"), do: {:generation_retiring, :reconcile}
  defp refusal_reason("build_mismatch"), do: {:build_mismatch, :never}
  defp refusal_reason(_), do: nil

  defp credential(anchor, record, dir) do
    path = Path.join([dir, hex(anchor.handle.id), "credential"])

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

  defp open(path, anchor, ids, deadline, controller, claim) do
    if match?({:win32, _}, :os.type()) do
      with {:ok, _} <- remaining(deadline),
           {:ok, conn} <-
             SubInd.Local.Transport.Port.open(
               path,
               ["independent-bridge" | ids],
               controller,
               deadline,
               claim.control_bridge
             ) do
        bridge_receipt(conn, deadline, anchor, ids)
      end
    else
      with {:ok, record} <-
             command(path, ["independent-resolve" | ids], anchor, deadline, controller),
           {:ok, key} <- credential(anchor, record, hd(ids)),
           {:ok, left} <- remaining(deadline),
           {:ok, conn} <- SubInd.Local.Transport.Socket.open(record["endpoint"], left, controller),
           do: {:ok, conn, key}
    end
  end

  defp bridge_receipt(conn, deadline, anchor, ids) do
    with {:ok, raw} when byte_size(raw) <= 8192 <- Transport.receive_frame(conn, deadline),
         {:ok, report} <- JSON.decode(raw),
         {:ok, record} <- decode_receipt(report, [], anchor),
         {:ok, key} <- credential(anchor, record, hd(ids)) do
      {:ok, conn, key}
    else
      result ->
        Transport.close(conn)

        case result do
          {:error, %Error{}} = error -> error
          _ -> {:error, Error.new(:unreachable, :attach, :reconcile)}
        end
    end
  end

  defp authenticate(conn, anchor, key, claim, deadline) do
    conn = Map.put(conn, :subject, SubCore.Wire.Frame.subject(anchor.handle))
    [ns, sid, inc] = RecoveryAnchor.wire(anchor)["ids"]
    nonce = hex(:crypto.strong_rand_bytes(32))

    hello = %{
      namespace_id: ns,
      session_id: sid,
      incarnation: inc,
      artifact: anchor.artifact,
      minor: 0,
      client_nonce: nonce,
      mode: claim.mode,
      expected_epoch: claim.expected_epoch,
      attach_id: claim.attach_id
    }

    with {:ok, first} <- send_auth(conn, :hello, 1, hello, deadline, claim),
         {:ok, %{kind: :challenge, request: 1, epoch: 0, context: ^first, payload: challenge}} <-
           recv(conn, deadline),
         %{"server_nonce" => sn, "proof" => proof} <- challenge,
         true <- digest_text?(sn) and digest_text?(proof),
         transcript =
           IO.iodata_to_binary([
             "sub-local-sp3/attach",
             0,
             RecoveryAnchor.fields([
               nonce,
               sn,
               RecoveryAnchor.hash(anchor),
               claim.mode,
               claim.expected_epoch || "",
               claim.attach_id || ""
             ])
           ]),
         true <- :crypto.hash_equals(proof, mac(key, transcript, "server")),
         :ok <- Transport.rearm(conn),
         {:ok, second} <-
           send_auth(conn, :auth, 2, %{proof: mac(key, transcript, "client")}, deadline, claim),
         {:ok, %{kind: :attached, request: 2, epoch: epoch, context: ^second, payload: attached}} <-
           recv(conn, deadline),
         true <-
           attached["attach_id"] == claim.attach_id and
             epoch == 1 + String.to_integer(claim.expected_epoch || "0") and
             attached["attachment_epoch"] == Integer.to_string(epoch),
         %{"namespace_id" => ^ns, "session_id" => ^sid, "incarnation" => ^inc} = snapshot <-
           attached["state_summary"],
         :ok <- Transport.rearm(conn) do
      {:ok, snapshot, %{conn | request: 2, epoch: epoch}}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:auth_failed, :attach, :reconcile)}
    end
  rescue
    _ -> {:error, Error.new(:protocol_mismatch, :attach, :reconcile)}
  end

  defp send_auth(conn, kind, req, payload, deadline, claim) do
    ctx = SubCore.Context.new(claim[:trace], :crypto.strong_rand_bytes(40))

    with {:ok, frame} <- Wire.encode(kind, req, 0, payload, ctx, conn.subject),
         :ok <- Transport.send_frame(conn, frame, deadline),
         do: {:ok, ctx}
  end

  defp recv(conn, deadline) do
    case Transport.receive_frame(conn, deadline) do
      {:ok, frame} ->
        with {:ok, decoded} <- Wire.decode(frame),
             true <- decoded.subject == conn.subject,
             do: {:ok, decoded},
             else: (_ -> {:error, Error.new(:protocol_mismatch, :attach, :reconcile)})

      {:error, %Error{} = error} ->
        {:error, error}

      {:error, _} ->
        {:error, Error.new(:unreachable, :attach, :reconcile)}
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

  defp before_effect(deadline) do
    case SubCore.Deadline.remaining(deadline, now()) do
      {:ok, left} -> {:ok, left}
      :expired -> {:error, Error.new(:timeout, :attach, :safe, %{effect: :not_applied})}
    end
  end

  defp remaining(deadline) do
    case deadline - now() do
      n when n > 0 -> {:ok, n}
      _ -> {:error, Error.new(:timeout, :attach, :reconcile)}
    end
  end
end
