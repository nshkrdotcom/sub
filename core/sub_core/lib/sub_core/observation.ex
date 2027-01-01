defmodule SubCore.Observation do
  @moduledoc false
  alias SubCore.Contract.Cursor

  @reasons ~w(natural deadline cancelled vm_down owner_down unknown spawn_error output_quota spool_failure)
  @channels ~w(stdout stderr)
  @max 18_446_744_073_709_551_615

  @doc "Exact original acquisition identity from an authoritative matching native status."
  def identity(
        %{namespace: _, id: _, incarnation: _, mode: _, host: _} = handle,
        %SubCore.Contract.Status{} = status
      ) do
    with mode
         when mode in [:local_direct, :local_independent, :remote_direct, :remote_independent] <-
           Map.get(handle, :mode),
         host when is_binary(host) and byte_size(host) in 1..256 <- Map.get(handle, :host),
         <<_::128>> <- handle.namespace,
         <<_::128>> <- handle.id,
         <<_::128>> <- handle.incarnation,
         true <- status.id == handle.id and status.incarnation == handle.incarnation,
         :authoritative <- status.freshness,
         pid when is_integer(pid) and pid > 0 <- status.pid,
         op when is_binary(op) and byte_size(op) == 32 <- status.startup_operation,
         {:ok, <<_::128>> = bytes} <- Base.decode16(op, case: :lower),
         false <- bytes == <<0::128>> do
      {:ok,
       %{
         provider: :sub,
         mode: mode,
         host_id: host,
         namespace_id: hex(handle.namespace),
         session_id: hex(handle.id),
         incarnation: hex(handle.incarnation),
         startup_operation_id: op
       }}
    else
      _ -> {:error, :acquisition_not_observed}
    end
  end

  def identity(_, _), do: {:error, :acquisition_not_observed}

  @doc "Project a validated status. Proof identifies the exact native cleanup observation."
  def custody(handle, status) do
    scope =
      case status.containment_actual do
        s when s in [:root, :group, :strong] -> s
        _ -> :unknown
      end

    phase = custody_phase(status)
    cleanup = custody_cleanup(status, phase, scope)

    observation = %{
      v: 1,
      source: :custody,
      subject_id: hex(handle.id),
      source_epoch: hex(handle.incarnation),
      host_id: Map.get(handle, :host, "local"),
      namespace_id: hex(handle.namespace),
      session_id: hex(handle.id),
      attachment_epoch: Integer.to_string(status.attachment_epoch),
      revision: Integer.to_string(status.event_seq),
      phase: phase,
      freshness: status.freshness,
      lease: status.lease,
      scope: scope,
      cleanup: cleanup
    }

    # Correlate this observation only. A session ID can recur in another namespace.
    proof =
      if cleanup == :confirmed,
        do: hex(:crypto.hash(:sha256, :erlang.term_to_binary(observation, [:deterministic])))

    Map.put(observation, :proof_id, proof)
  end

  defp custody_cleanup(status, phase, scope) do
    case status.cleanup do
      {:confirmed, ^scope}
      when phase == :exited and scope != :unknown and status.freshness == :authoritative ->
        :confirmed

      nil ->
        :not_requested

      _ ->
        :unresolved
    end
  end

  defp custody_phase(status) do
    case status.phase do
      :prepared -> :planned
      :starting -> :starting
      :running when status.control_request == :none -> :running
      p when p in [:running, :finalizing] -> :stopping
      :finalized -> :exited
      _ -> :unknown
    end
  end

  def decode(%{connection: %{epoch: epoch}, expected: e} = s, m, transport) when is_map(m) do
    cap = m["capabilities"]
    platform = cap["platform"]
    scope = m["containment_actual"]
    op = m["startup_operation"]
    pid = m["pid"]
    phase = m["phase"]
    streams = m["streams"]

    with true <- Map.get(m, "lease", "not_applicable") in ~w(not_applicable active expired),
         true <-
           Enum.all?(
             ~w(pid containment_actual startup_operation startup_failure cleanup root_exit stop_reason),
             &Map.has_key?(m, &1)
           ),
         true <- reasons?(m),
         true <- interaction?(m["interaction"]),
         true <-
           attached?(s.handle, m, epoch),
         true <- platform in ["linux", "windows"] and e.platform in [nil, platform],
         true <- cap["transport"] == transport,
         true <- is_boolean(m["stdin_closed"]) and is_boolean(m["stdin_close_requested"]),
         true <- m["control_request"] in ~w(none cancel kill) and uint?(m["event_seq"]),
         true <- Cursor.parse(m["written_input"]) <= Cursor.parse(m["accepted_input"]),
         true <-
           operation?(op, phase, pid, e),
         true <- phase?(phase, pid, m),
         true <-
           containment?(pid, scope, streams, platform, e, cap),
         true <- termination?(m, platform, scope),
         bytes when is_integer(bytes) and bytes <= e.limit <- total(streams),
         true <- bytes === m["retained_bytes"],
         true <-
           is_nil(pid) or is_nil(e.channels) or
             Enum.sort(Map.keys(streams)) == Enum.sort(e.channels),
         true <- final?(m, platform, scope, e.limit) do
      {:ok, m}
    else
      _ -> :error
    end
  rescue
    _ -> :error
  end

  def decode(_, _, _), do: :error

  defp interaction?(%{"selected" => selected, "resources" => resources} = value)
       when map_size(value) == 2 and is_boolean(selected) and is_map(resources) do
    limits = %{
      "engines" => 1,
      "readers" => 2,
      "writers" => 1,
      "retention_engines" => 1,
      "drain_timers" => 1,
      "scratch_bytes" => 65_536,
      "data_listeners" => 1,
      "data_live" => 1,
      "data_retiring" => 1,
      "data_candidates" => 1
    }

    Enum.sort(Map.keys(resources)) == Enum.sort(Map.keys(limits)) and
      Enum.all?(limits, fn {key, maximum} ->
        count = resources[key]
        is_integer(count) and count >= 0 and count <= maximum and (selected or count == 0)
      end)
  end

  defp interaction?(_), do: false

  defp attached?(handle, m, epoch) do
    m["namespace_id"] == hex(handle.namespace) and m["session_id"] == hex(handle.id) and
      m["incarnation"] == hex(handle.incarnation) and m["attached"] == true and
      m["freshness"] == "authoritative" and
      Cursor.parse(m["attachment_epoch"]) == epoch
  end

  defp operation?(op, phase, pid, e) do
    (is_nil(op) and phase in ~w(prepared finalizing) and is_nil(pid)) or
      (not is_nil(e.operation) and op == e.operation)
  end

  defp containment?(pid, scope, streams, platform, e, cap) do
    if(is_nil(pid),
      do: is_nil(scope) and streams == %{},
      else:
        pid in 1..4_294_967_295 and scope?(platform, scope) and e.scope in [nil, scope] and
          cap["containment_actual"] == scope
    )
  end

  defp termination?(m, platform, scope) do
    (is_nil(m["root_exit"]) or exit?(platform, m["root_exit"])) and
      (is_nil(m["cleanup"]) or cleanup?(m["cleanup"], scope))
  end

  defp reasons?(m) do
    (is_nil(m["stop_reason"]) or m["stop_reason"] in @reasons) and
      (is_nil(m["startup_failure"]) or
         m["startup_failure"] in ~w(spawn_failed unsupported_capability bootstrap_failed))
  end

  defp scope?("windows", s), do: s == "strong"
  defp scope?("linux", s), do: s in ~w(root group)

  defp phase?(phase, pid, m) when phase in ~w(prepared starting running) do
    acquired_bootstrap =
      phase == "starting" and not is_nil(pid) and bootstrap_pending?(m["bootstrap"])

    (phase == "running" == not is_nil(pid) or acquired_bootstrap) and is_nil(m["root_exit"]) and
      is_nil(m["cleanup"]) and
      is_nil(m["startup_failure"]) and
      phase == "prepared" == is_nil(m["startup_operation"])
  end

  defp phase?("finalizing", nil, m),
    do: is_nil(m["root_exit"]) and m["startup_failure"] in ~w(spawn_failed unsupported_capability)

  defp phase?("finalizing", _, _), do: true

  defp phase?("finalized", pid, m),
    do: not is_nil(pid) and m["stdin_closed"] and not is_nil(m["root_exit"])

  defp phase?(_, _, _), do: false

  defp bootstrap_pending?(
         %{"state" => "pending", "bytes" => n, "sha256" => digest, "written_prefix" => written} =
           value
       ),
       do:
         map_size(value) == 4 and n in 0..4096 and written in 0..(n + 4) and
           is_binary(digest) and byte_size(digest) == 64 and
           match?({:ok, <<_::256>>}, Base.decode16(digest, case: :lower))

  defp bootstrap_pending?(_), do: false

  defp exit?("linux", ["code", n]), do: n in 0..255
  defp exit?("linux", ["signal", n, nil, b]), do: n in 1..64 and is_boolean(b)
  defp exit?("windows", ["windows_code", n]), do: n in 0..4_294_967_295
  defp exit?("windows", ["unknown", "exit_status"]), do: true
  defp exit?(_, _), do: false

  defp cleanup?(["confirmed", s], s), do: is_binary(s)

  defp cleanup?(
         [
           "unconfirmed",
           "observation_failed",
           %{"scope" => s, "reason" => "native_observation_or_force_failed"}
         ],
         s
       ),
       do: is_binary(s)

  defp cleanup?(
         [
           "unconfirmed",
           "cleanup_timeout",
           %{"scope" => s, "reason" => "cleanup_budget_elapsed"}
         ],
         s
       ),
       do: is_binary(s)

  defp cleanup?(_, _), do: false

  defp final?(%{"phase" => "finalized", "final" => r} = m, platform, scope, limit)
       when is_map(r) do
    frozen = r["stream_summaries"]
    live = m["streams"]

    r["id"] == m["session_id"] and r["incarnation"] == m["incarnation"] and
      final_exit?(r, m, platform) and
      final_times?(r, m) and
      final_cleanup?(r, m, scope) and
      final_streams?(frozen, live, r, limit)
  end

  defp final?(%{"phase" => p, "final" => nil}, _, _, _) when p != "finalized", do: true
  defp final?(_, _, _, _), do: false

  defp final_exit?(r, m, platform) do
    r["root_exit"] === m["root_exit"] and exit?(platform, r["root_exit"]) and
      r["termination_reason"] in @reasons and
      r["termination_reason"] == (m["stop_reason"] || "natural")
  end

  defp final_times?(r, m) do
    uint?(r["started_at_wall_ms"]) and uint?(r["finished_at_wall_ms"]) and
      uint?(r["elapsed_ms"]) and
      uint?(r["final_event_seq"]) and r["final_event_seq"] <= m["event_seq"]
  end

  defp final_cleanup?(r, m, scope) do
    r["containment_requested"] == scope and r["containment_actual"] == scope and
      cleanup?(r["cleanup"], scope) and
      (r["cleanup"] == m["cleanup"] or m["cleanup"] == ["confirmed", scope])
  end

  defp final_streams?(frozen, live, r, limit) do
    total(frozen) <= limit and map_size(frozen) == map_size(live) and
      Enum.all?(frozen, fn {ch, v} ->
        v["closed"] and trim(v, Cursor.parse(live[ch]["ack"])) == live[ch]
      end) and
      r["output_complete"] == Enum.all?(frozen, fn {_, v} -> v["complete"] end)
  end

  defp total(streams) when is_map(streams) do
    Enum.reduce(streams, 0, fn {ch, v}, n ->
      [ack, first, last, next] =
        Enum.map(~w(ack earliest retained_end next), &Cursor.parse(v[&1]))

      dropped = v["dropped_oldest"]
      discarded = v["discarded"]
      true = ch in @channels and ack <= first and first <= last and last <= next

      true =
        is_boolean(dropped) and is_boolean(discarded) and (first == ack or dropped) and
          (last == next or discarded)

      validate_end!(v, dropped, discarded)

      n + last - first
    end)
  end

  defp validate_end!(v, dropped, discarded) do
    case {Map.fetch!(v, "end"), Map.fetch!(v, "reason")} do
      {nil, nil} -> true
      {status, reason} -> SubCore.Contract.ReadResult.truncation!(status, reason)
    end

    true =
      v["closed"] == (v["end"] != nil) and
        v["complete"] == (v["end"] == "eof" and not dropped and not discarded)
  end

  defp trim(v, cursor) do
    true = cursor >= Cursor.parse(v["ack"]) and cursor <= Cursor.parse(v["next"])

    %{
      v
      | "ack" => to_string(cursor),
        "earliest" => to_string(max(cursor, Cursor.parse(v["earliest"]))),
        "retained_end" => to_string(max(cursor, Cursor.parse(v["retained_end"])))
    }
  end

  # The ACK travels independently of control events. Only its actual native
  # revision can move the retention proof past an in-flight older snapshot.
  def acknowledge(%{phase: :finalized, cleanup: {:confirmed, _}} = snap, ch, cursor, receipt) do
    streams = Map.update!(snap.streams, ch, &trim(&1, cursor))

    case receipt do
      %{"terminal_retained_bytes" => bytes, "event_seq" => seq} when map_size(receipt) == 4 ->
        true = uint?(seq) and total(streams) === bytes
        true = streams == snap.streams or seq > snap.event_seq

        {:ok,
         %{snap | streams: streams, retained_bytes: bytes, event_seq: max(seq, snap.event_seq)}}

      _ when map_size(receipt) == 2 and streams == snap.streams ->
        # Finalization already observed the live ACK before its reply arrived.
        :defer

      _ ->
        :error
    end
  rescue
    _ -> :error
  end

  def acknowledge(_, _, _, _), do: :defer

  def advances?(nil, _), do: true

  def advances?(old, new) do
    phase_rank(old.phase) <= phase_rank(new.phase) and
      same_execution?(old, new) and
      (not match?({:confirmed, _}, old.cleanup) or old.cleanup == new.cleanup) and
      input_advances?(old, new) and
      streams_advance?(old, new)
  end

  defp same_execution?(old, new) do
    old.startup_operation in [nil, new.startup_operation] and old.pid in [nil, new.pid] and
      old.root_exit in [nil, new.root_exit] and old.final in [nil, new.final] and
      old.containment_actual in [:unknown, new.containment_actual]
  end

  defp streams_advance?(old, new) do
    Enum.all?(old.streams, fn {ch, v} ->
      current = new.streams[ch]

      is_map(current) and
        Enum.all?(
          ~w(ack earliest next retained_end),
          &(Cursor.parse(v[&1]) <= Cursor.parse(current[&1]))
        ) and
        (not v["closed"] or v["end"] == current["end"])
    end)
  end

  defp input_advances?(old, new) do
    (not old.stdin_close_requested? or new.stdin_close_requested?) and
      (is_nil(old.pid) or not old.stdin_closed? or new.stdin_closed?) and
      old.accepted_input <= new.accepted_input and old.written_input <= new.written_input
  end

  defp phase_rank(:prepared), do: 0
  defp phase_rank(:starting), do: 1
  defp phase_rank(:running), do: 2
  defp phase_rank(:finalizing), do: 3
  defp phase_rank(:finalized), do: 4

  defp uint?(n), do: n in 0..@max
  defp hex(b), do: Base.encode16(b, case: :lower)
end
