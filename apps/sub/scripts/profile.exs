# Standalone native measurement workload. Run in the test build after mix test.
defmodule Sub.Dev.Profile do
  alias Sub.Contract.{Error, ReadResult}
  alias Sub.Test.Fixture, as: F

  def run(args) do
    {opts, [], []} =
      OptionParser.parse(args, strict: [iterations: :integer, bytes: :integer, seconds: :integer])

    count = Keyword.get(opts, :iterations, 4)
    size = Keyword.get(opts, :bytes, 262_144)
    seconds = Keyword.get(opts, :seconds, 0)
    true = count in 1..1000 and size in 65_536..4_194_304 and rem(size, 65_536) == 0
    true = seconds in 0..259_200
    F.verify!()
    {:ok, executable} = Sub.Transport.artifact()
    {:ok, target} = Sub.Transport.target()
    :erlang.system_flag(:scheduler_wall_time, true)

    emit(%{
      event: :environment,
      elixir: System.version(),
      otp: System.otp_release(),
      os: inspect(:os.type()),
      os_version: inspect(:os.version()),
      target: target,
      helper_sha256: Base.encode16(:crypto.hash(:sha256, File.read!(executable)), case: :lower),
      schedulers: System.schedulers_online(),
      bytes_per_channel: size,
      batch_size: count,
      requested_seconds: seconds
    })

    check_retention_tool(target)
    emit(%{event: :quiescent_baseline, resources: quiescent()})
    for lifetime <- [:terminate_on_vm_exit, :recover], do: capacity(lifetime)
    emit(%{event: :capacity_quiescent, resources: quiescent()})
    payload = :binary.copy(:binary.list_to_bin(Enum.to_list(0..255)), div(size, 256))
    started = System.monotonic_time(:second)
    batches(payload, count, seconds, started, 1)
  end

  defp check_retention_tool(target) do
    dir = F.state_dir()

    try do
      descriptor = Sub.Mix.Native.retain!(dir, target)
      pin = Map.delete(descriptor, "path")
      {:ok, path} = Sub.Transport.Artifacts.retained_executable(pin, [descriptor], 5000)
      true = path == descriptor["path"]
      emit(%{event: :retained_helper_verified, artifact: pin})
    after
      File.rm_rf!(dir)
    end
  end

  # A private measurement BEAM owns the direct capacity domain. The recovery
  # case uses an independent namespace with the default native policy. Hold
  # real workloads, not only reservation records, across the entire boundary.
  @reservation 64 * 1024 * 1024
  @full_capacity 32 * @reservation

  defp capacity(lifetime) do
    dir = if lifetime == :recover, do: F.recovery_dir(), else: nil
    cleanup_opts = if(dir, do: [state_dir: dir], else: [])

    opts =
      [
        lifetime: lifetime,
        owner: nil,
        timeout: 30_000,
        deadline_ms: 300_000,
        cancel_plan: [kill: 0]
      ] ++
        cleanup_opts

    try do
      {observations, elapsed} = timed(fn -> fill_capacity(1, [], opts, dir) end)
      emit(Map.merge(observations, %{event: :capacity, lifetime: lifetime, elapsed_us: elapsed}))

      if dir do
        %{entries: [], diagnostics: diagnostics} = capacity_report(dir)
        0 = diagnostics["records"]
        0 = diagnostics["logical_charge_bytes"]
        0 = diagnostics["physical_charge_bytes"]
        File.rm_rf!(dir)
      end
    after
      # Never delete unresolved recovery evidence on a failed measurement.
      if dir && File.exists?(dir),
        do: IO.puts(:stderr, "capacity namespace preserved after failure")
    end
  end

  defp fill_capacity(index, sessions, opts, dir) when index <= 31 do
    {:ok, h} = capacity_spawn(opts)

    try do
      marker = capacity_marker(h, index)
      fill_capacity(index + 1, [{h, marker} | sessions], opts, dir)
    after
      :ok = F.cleanup(h, opts)
    end
  end

  defp fill_capacity(32, sessions, opts, dir) do
    # Two independent callers contend for the last full reservation. Both
    # results are collected before asserting, so even unexpected successful
    # admissions have registered cleanup paths.
    attempts =
      [32, 33]
      |> Task.async_stream(fn index -> {index, capacity_spawn(opts)} end,
        max_concurrency: 2,
        timeout: 70_000,
        on_timeout: :kill_task
      )
      |> Enum.to_list()

    winners = for {:ok, {index, {:ok, h}}} <- attempts, do: {index, h}

    try do
      [{index, h}] = winners
      1 = Enum.count(attempts, &match?({:ok, {_, {:error, %Error{code: :quota_exceeded}}}}, &1))
      marker = capacity_marker(h, index)
      full = [{h, marker} | sessions]

      pids =
        for {session, _} <- full do
          {:ok, %{phase: :running, pid: pid}} = Sub.status(session)
          pid
        end

      32 = length(Enum.uniq(pids))
      resources = native_resources()
      observed = MapSet.new(resources["fixtures"], & &1["pid"])
      true = Enum.all?(pids, &MapSet.member?(observed, &1))
      true = length(resources["helpers"]) >= 32
      expect_quota(opts)

      full_diagnostics =
        if dir do
          %{entries: entries, diagnostics: diagnostics} = capacity_report(dir)
          32 = length(entries)
          true = Enum.all?(entries, &(&1.outcome == :running))
          32 = diagnostics["reserved_records"]
          @full_capacity = diagnostics["logical_charge_bytes"]
          diagnostics
        end

      # Finalization alone releases the active slot but not retained output.
      {:ok, _} = Sub.close_stdin(h)
      {:ok, final} = Sub.wait(h, timeout: 15_000)
      {:confirmed, _} = final.cleanup
      true = final.output_complete? and final.root_exit in [{:code, 0}, {:windows_code, 0}]

      retained_charge = 31 * @reservation + 2 * byte_size(marker)

      retained_diagnostics =
        if dir do
          :ok = Sub.detach(h)
          await_charge(dir, 31, retained_charge, System.monotonic_time(:millisecond) + 30_000)
        end

      expect_quota(opts)

      if dir do
        {:ok, %{final: ^final}} = Sub.attach(h, state_dir: dir, owner: nil, timeout: 15_000)
      end

      # Keep the terminal result and its record. Only explicit byte ACKs
      # authorize removal of the remaining retained output charge.
      ^marker = F.read_all(h, :stdout)
      ^marker = F.read_all(h, :stderr)

      acked_diagnostics =
        if dir do
          :ok = Sub.detach(h)
          await_charge(dir, 31, 31 * @reservation, System.monotonic_time(:millisecond) + 30_000)
        end

      {{:ok, replacement}, reuse_us} = timed(fn -> capacity_spawn(opts) end)

      try do
        _ = capacity_marker(replacement, 34)
        # Admission and finalizing a different incarnation must not terminate
        # or corrupt any of the original 31 live sessions.
        for {session, prior} <- sessions do
          {:ok, %{phase: :running}} = Sub.status(session)
          _ = F.send_bytes(session, prior)
          {^prior, next} = F.read_until(session, :stdout, prior, byte_size(prior))
          true = next == 2 * byte_size(prior)
        end
      after
        :ok = F.cleanup(replacement, opts)
      end

      %{
        live_sessions: 32,
        reservation_bytes: @reservation,
        logical_capacity_bytes: @full_capacity,
        rejected_last_slot_contender: true,
        rejected_with_retained_output: true,
        reuse_without_forget_us: reuse_us,
        full_resources: resources,
        full_diagnostics: full_diagnostics,
        retained_diagnostics: retained_diagnostics,
        acked_diagnostics: acked_diagnostics
      }
    after
      Enum.each(winners, fn {_index, h} -> :ok = F.cleanup(h, opts) end)
    end
  end

  defp capacity_marker(h, index) do
    marker = "capacity:#{index}\n"
    _ = F.send_bytes(h, marker)
    {^marker, cursor} = F.read_until(h, :stdout, marker)
    true = cursor == byte_size(marker)
    marker
  end

  # A nonblocking admission lock can report contention before either caller
  # sees quota. Retry only an explicit safe bootstrap rejection, with the
  # same session ID and a shared admission deadline. Never retry START or
  # an uncertain result; an existing record for this ID remains authoritative.
  defp capacity_spawn(opts) do
    id = :crypto.strong_rand_bytes(16)

    capacity_spawn_until(
      Keyword.put(opts, :session_id, id),
      System.monotonic_time(:millisecond) + 30_000
    )
  end

  defp capacity_spawn_until(opts, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, Error.new(:namespace_busy, :bootstrap, :safe)}
    else
      case Sub.spawn(F.path(), ["echo"], Keyword.put(opts, :timeout, remaining)) do
        {:error, %Error{code: :namespace_busy, stage: :bootstrap, retry: :safe}} ->
          :erlang.yield()
          capacity_spawn_until(opts, deadline)

        result ->
          result
      end
    end
  end

  defp expect_quota(opts) do
    case capacity_spawn(opts) do
      {:error, %Error{code: :quota_exceeded}} ->
        :ok

      {:ok, unexpected} ->
        try do
          raise "full capacity admitted an extra workload"
        after
          :ok = F.cleanup(unexpected, opts)
        end

      error ->
        raise "unexpected admission result: #{inspect(error)}"
    end
  end

  defp capacity_report(dir) do
    {:ok, report} = Sub.recover(state_dir: dir, read_only: true, timeout: 30_000)
    true = report.diagnostics["accounting_complete"]
    report
  end

  defp await_charge(dir, active, bytes, deadline) do
    %{diagnostics: diagnostics} = capacity_report(dir)

    cond do
      diagnostics["reserved_records"] == active and diagnostics["logical_charge_bytes"] == bytes ->
        diagnostics

      System.monotonic_time(:millisecond) >= deadline ->
        emit(%{event: :capacity_accounting_failed, diagnostics: diagnostics})
        raise "terminal reservation did not reconcile to the verified retained charge"

      true ->
        :erlang.yield()
        await_charge(dir, active, bytes, deadline)
    end
  end

  defp batches(payload, count, seconds, started, batch) do
    before = beam()

    for lifetime <- [:terminate_on_vm_exit, :recover] do
      samples =
        for index <- 1..count do
          data = echo(lifetime, payload)
          emit(Map.merge(data, %{event: :echo, batch: batch, sample: index, lifetime: lifetime}))
          data.timings_us
        end

      saturated = saturation(lifetime)
      emit(Map.merge(saturated, %{event: :saturation, batch: batch, lifetime: lifetime}))

      emit(%{
        event: :percentiles,
        lifetime: lifetime,
        batch: batch,
        samples: count,
        timings_us: percentiles(samples)
      })
    end

    emit(%{
      event: :batch_complete,
      batch: batch,
      before: before,
      after: beam(),
      quiescent_resources: quiescent(),
      elapsed_seconds: System.monotonic_time(:second) - started
    })

    if seconds > 0 and System.monotonic_time(:second) - started < seconds,
      do: batches(payload, count, seconds, started, batch + 1)
  end

  defp with_session(lifetime, args, extra, fun) do
    dir = if lifetime == :recover, do: F.recovery_dir(), else: nil

    opts =
      [
        lifetime: lifetime,
        owner: nil,
        timeout: 15_000,
        deadline_ms: 60_000,
        cancel_plan: [kill: 0]
      ] ++ if(dir, do: [state_dir: dir], else: [])

    {{:ok, h}, spawn_us} = timed(fn -> Sub.spawn(F.path(), args, opts ++ extra) end)

    try do
      result = fun.(h, dir, spawn_us)
      :ok = Sub.forget(h)
      result
    after
      :ok = F.cleanup(h, if(dir, do: [state_dir: dir], else: []))

      if dir do
        {:ok, %{entries: [], diagnostics: diagnostics}} =
          Sub.recover(state_dir: dir, read_only: true)

        0 = diagnostics["logical_charge_bytes"]
        0 = diagnostics["physical_charge_bytes"]
        File.rm_rf!(dir)
      end
    end
  end

  defp echo(lifetime, payload) do
    size = byte_size(payload)

    with_session(lifetime, ["echo"], [output: %{bytes: size * 2 + 4096}], fn h, dir, spawn_us ->
      {:ok, %{pid: pid}} = Sub.status(h)
      first = binary_part(payload, 0, 65_536)
      start = System.monotonic_time(:microsecond)
      {first_accept, first_written} = write(h, first)

      {:ok, %ReadResult{data: observed, gap: nil, eof?: false, next_cursor: cursor}} =
        Sub.read(h, :stdout, 0, timeout: 10_000, max_bytes: 4096)

      true = byte_size(observed) > 0 and observed == binary_part(first, 0, cursor)
      first_byte = System.monotonic_time(:microsecond) - start

      {reconnect, replay} =
        if dir do
          :ok = Sub.detach(h)

          {{:ok, %{pid: ^pid, incarnation: incarnation}}, us} =
            timed(fn ->
              Sub.attach(h, state_dir: dir, owner: nil, takeover: true, timeout: 15_000)
            end)

          true = incarnation == h.incarnation

          {{:ok, %ReadResult{data: ^observed, gap: nil, next_cursor: ^cursor}}, replay_us} =
            timed(fn ->
              Sub.read(h, :stdout, 0, timeout: 10_000, max_bytes: cursor)
            end)

          {us, replay_us}
        else
          {nil, nil}
        end

      {writes, write_total} =
        timed(fn ->
          for <<chunk::binary-size(65_536) <- binary_part(payload, 65_536, size - 65_536)>>,
            do: write(h, chunk)
        end)

      {:ok, sample} = Sub.stats(h)
      resources = native_resources()
      true = Enum.any?(resources["fixtures"], &(&1["pid"] == pid))
      true = resources["helpers"] != []

      {{:ok, final}, finalize_us} =
        timed(fn ->
          {:ok, _} = Sub.close_stdin(h)
          Sub.wait(h, timeout: 15_000)
        end)

      true = final.output_complete? and final.root_exit in [{:code, 0}, {:windows_code, 0}]
      {:confirmed, _} = final.cleanup

      retained_attach =
        if dir do
          :ok = Sub.detach(h)

          {{:ok, %{final: ^final}}, us} =
            timed(fn ->
              Sub.attach(h, state_dir: dir, takeover: true, owner: nil, timeout: 15_000)
            end)

          us
        end

      {stream_rates, read_us} =
        timed(fn ->
          for channel <- [:stdout, :stderr], into: %{} do
            {{digest, ^size}, us} =
              timed(fn ->
                consume(
                  h,
                  channel,
                  0,
                  :crypto.hash_init(:sha256),
                  System.monotonic_time(:millisecond) + 15_000
                )
              end)

            true = digest == :crypto.hash(:sha256, payload)
            {channel, %{read_ack_us: us, bytes_per_second: div(size * 1_000_000, max(1, us))}}
          end
        end)

      %{
        timings_us: %{
          spawn: spawn_us,
          first_observed_byte_from_write: first_byte,
          first_write_accept: first_accept,
          first_write_completion_after_accept: first_written,
          remaining_writes: write_total,
          close_and_finalize: finalize_us,
          read_and_ack_both: read_us,
          reconnect: reconnect,
          replay: replay,
          retained_attach: retained_attach
        },
        writes_us:
          Enum.map([{first_accept, first_written} | writes], fn {a, b} ->
            %{accept: a, completion_after_accept: b}
          end),
        per_stream: stream_rates,
        read_ack_bytes_per_second: div(size * 2 * 1_000_000, max(1, read_us)),
        native_live: sample.fields,
        native_resources: resources,
        native_final: final.native_stats
      }
    end)
  end

  defp write(h, bytes) do
    {{:ok, receipt}, accepted} = timed(fn -> Sub.write(h, bytes, timeout: 10_000) end)

    {completion, written} = timed(fn -> Sub.await_write(h, receipt.op_id, 10_000) end)

    case completion do
      {:ok, %{state: :written, written_bytes: n}} when n == byte_size(bytes) ->
        {accepted, written}

      other ->
        # Never replay an accepted partial write. Capture native terminal evidence
        # before fixture cleanup can change the failure reason.
        status = Sub.status(h)
        final = Sub.wait(h, timeout: 5_000)

        emit(%{
          event: :write_failure,
          completion: inspect(other),
          status: inspect(status),
          final: inspect(final, limit: :infinity)
        })

        raise "native write did not complete: #{inspect(other)}"
    end
  end

  defp consume(h, channel, cursor, hash, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    true = remaining > 0

    case Sub.read(h, channel, cursor, timeout: remaining, max_bytes: 65_536) do
      {:ok, %ReadResult{gap: nil, eof?: true, data: <<>>}} ->
        {:crypto.hash_final(hash), cursor}

      {:ok, %ReadResult{gap: nil, eof?: false, data: data, next_cursor: next}} ->
        true = byte_size(data) > 0 and next == cursor + byte_size(data)
        :ok = Sub.ack(h, channel, next)
        consume(h, channel, next, :crypto.hash_update(hash, data), deadline)

      other ->
        raise "integrity failure while reading #{channel}: #{inspect(other)}"
    end
  end

  defp saturation(lifetime) do
    with_session(lifetime, ["blocked-output"], [output: %{bytes: 1, overflow: :block}], fn h,
                                                                                           _,
                                                                                           spawn_us ->
      {"R", 1} = F.read_until(h, :stdout, "R")
      sample = await_full(h, System.monotonic_time(:millisecond) + 5000)
      resources = native_resources()

      {{:ok, final}, cancel_us} =
        timed(fn ->
          {:ok, _} = Sub.cancel(h)
          Sub.wait(h, timeout: 15_000)
        end)

      :cancelled = final.termination_reason
      {:confirmed, _} = final.cleanup
      false = final.output_complete?
      {:ok, %ReadResult{data: "R"}} = Sub.read(h, :stdout, 0)
      {:ok, %ReadResult{gap: {1, 2, _}}} = Sub.read(h, :stdout, 1)
      {:ok, %ReadResult{eof?: true, data: <<>>}} = Sub.read(h, :stdout, 2)

      %{
        spawn_us: spawn_us,
        cancel_to_final_us: cancel_us,
        native_saturated: sample,
        native_resources: resources,
        native_final: final.native_stats
      }
    end)
  end

  defp await_full(h, deadline) do
    true = System.monotonic_time(:millisecond) < deadline

    case Sub.stats(h) do
      {:ok, %{fields: %{"blocked_output_chunks" => 1, "retained_bytes" => 1} = fields}} ->
        fields

      {:ok, _} ->
        :erlang.yield()
        await_full(h, deadline)
    end
  end

  # The sampler is a test fixture, not a runtime dependency. It matches the
  # exact installed helper and fixture paths, excluding its own process.
  defp native_resources do
    {:ok, helper} = Sub.Transport.artifact()
    {raw, 0} = System.cmd(F.path(), ["process-census", System.pid(), helper, F.path()])
    resources = JSON.decode!(raw)
    %{"beam" => %{"pid" => pid, "rss_bytes" => rss, "threads" => threads}} = resources
    true = pid == String.to_integer(System.pid())
    true = is_integer(rss) and rss > 0 and is_integer(threads) and threads > 0
    field = if match?({:win32, _}, :os.type()), do: "handles", else: "file_descriptors"
    true = is_integer(resources["beam"][field]) and resources["beam"][field] > 0
    resources
  end

  defp quiescent do
    await_quiescence(System.monotonic_time(:millisecond) + 15_000)
  end

  defp await_quiescence(deadline) do
    resources = native_resources()

    cond do
      resources["helpers"] == [] and resources["fixtures"] == [] and
          resources["unresolved_candidates"] == 0 ->
        {:ok, []} = Sub.list()
        resources

      System.monotonic_time(:millisecond) >= deadline ->
        emit(%{event: :resource_quiescence_failed, resources: resources})
        raise "native helper or workload processes remain after the quiescence deadline"

      true ->
        :erlang.yield()
        await_quiescence(deadline)
    end
  end

  defp timed(fun) do
    start = System.monotonic_time(:microsecond)
    result = fun.()
    {result, System.monotonic_time(:microsecond) - start}
  end

  defp beam do
    :erlang.garbage_collect()

    {queued, largest} =
      Enum.reduce(Process.list(), {0, 0}, fn pid, {total, maximum} ->
        case Process.info(pid, :message_queue_len) do
          {:message_queue_len, count} -> {total + count, max(maximum, count)}
          nil -> {total, maximum}
        end
      end)

    %{
      mailbox_messages: queued,
      largest_mailbox_messages: largest,
      memory_bytes: Map.new(:erlang.memory()),
      processes: :erlang.system_info(:process_count),
      ports: :erlang.system_info(:port_count),
      scheduler_wall_time: Enum.map(:erlang.statistics(:scheduler_wall_time), &Tuple.to_list/1)
    }
  end

  defp percentiles(samples) do
    for key <- Map.keys(hd(samples)), into: %{} do
      sorted = samples |> Enum.map(&Map.fetch!(&1, key)) |> Enum.reject(&is_nil/1) |> Enum.sort()

      values =
        if sorted == [],
          do: nil,
          else:
            Map.new([50, 95, 99], fn p ->
              {"p#{p}", Enum.at(sorted, div(p * length(sorted) + 99, 100) - 1)}
            end)

      {key, values}
    end
  end

  defp emit(value), do: IO.puts(JSON.encode!(value))
end

Sub.Dev.Profile.run(Enum.reject(System.argv(), &(&1 == "--")))
