defmodule SubCore.Slots do
  use Boundary, top_level?: true, type: :strict, deps: [SubCore], exports: []
  alias SubCore.Contract.Error
  @ordinary_slots 1..60
  @progress_slots 61..63
  @stop_slot 64
  # Each slot is either an unclaimed request {slot, token, caller, deadline, op}
  # or an actor-owned reservation {slot, token}. Only the session removes rows.
  # The mailbox carries tokens, not request payloads. A dead submitter cannot
  # strand an anonymous credit: the next demand can reap its unclaimed row.
  def submit(pid, table, op, timeout) do
    at =
      case timeout do
        {:deadline, at} -> at
        ms -> now() + ms
      end

    target = :erlang.alias()

    try do
      with {:ok, ticket} <- offer(pid, table, op, at, target, nil),
           do: await(ticket, max(0, at - now()))
    after
      :erlang.unalias(target)
    end
  end

  def deadline(opts, default \\ 5000) do
    with true <- Keyword.keyword?(opts),
         true <- length(opts) == length(Keyword.keys(opts) |> Enum.uniq()),
         false <- Keyword.has_key?(opts, :timeout) and Keyword.has_key?(opts, :deadline),
         ms when is_integer(ms) and ms in 1..86_400_000 <- Keyword.get(opts, :timeout, default),
         at when is_integer(at) <- Keyword.get(opts, :deadline, now() + ms),
         true <- at <= now() + 86_400_000 do
      if at > now(), do: {:ok, at}, else: {:error, Error.new(:timeout, :request, :safe)}
    else
      _ -> invalid()
    end
  end

  def async({pid, table}, op, opts) do
    with {:ok, at} <- deadline(opts),
         [] <- Keyword.keys(opts) -- [:deadline, :timeout, :trace],
         {:ok, ctx} <- trace(opts[:trace]) do
      offer(pid, table, op, at, self(), ctx)
    else
      {:error, _} = e -> e
      _ -> invalid()
    end
  end

  def trace(nil), do: {:ok, nil}

  def trace(%{trace_id: <<t::128>>, span_id: <<s::64>>, parent_span_id: parent} = trace)
      when map_size(trace) == 3 and t > 0 and s > 0 and parent != <<0::64>> and
             (is_nil(parent) or (is_binary(parent) and byte_size(parent) == 8)) do
    {:ok, <<t::128, s::64, parent || <<0::64>>::binary>>}
  end

  def trace(_), do: invalid()
  defp invalid, do: {:error, Error.new(:invalid_spec, :validation)}
  defp now, do: System.monotonic_time(:millisecond)

  defp offer(pid, table, op, at, target, ctx) do
    true = is_pid(pid) and node(pid) == node() and :ets.info(table, :owner) == pid
    token = make_ref()
    slots = slots_for(op)

    slot =
      reserve_slot(table, slots, token, at, op) ||
        (
          reap_dead(pid, table)
          reserve_slot(table, slots, token, at, op)
        )

    if slot do
      ticket = {:sub_ticket, self(), pid, {token, mutation(op)}, at}
      send(pid, {:admitted, slot, ticket, target, ctx})
      {:ok, ticket}
    else
      {:error, Error.new(:busy, :request, :safe)}
    end
  rescue
    _ in [ArgumentError, MatchError] -> {:error, Error.new(:stale_attachment, :request, :safe)}
  end

  defp mutation({:bound, {_, id}, {:independent_start, _}}), do: id
  defp mutation({:bound, _, op}), do: mutation(op)
  defp mutation({:write, _, opts}), do: opts[:op_id]
  defp mutation(_), do: nil

  defp loss({_, op}, code),
    do: {:error, %{Error.new(code, :request, :reconcile) | operation_id: op}}

  defp loss(_, code), do: {:error, Error.new(code, :request, :reconcile)}

  def await({:sub_ticket, caller, pid, key, at} = ticket, ms)
      when caller == self() and is_pid(pid) and is_integer(at) and is_integer(ms) and ms >= 0 do
    ref = Process.monitor(pid)

    try do
      receive do
        {:sub_reply, ^ticket, result} -> result
        {:DOWN, ^ref, :process, _, _} -> loss(key, :guardian_lost)
      after
        min(ms, max(0, at - now())) -> loss(key, :timeout)
      end
    after
      Process.demonitor(ref, [:flush])
    end
  end

  def await(_, _), do: invalid()

  def reply({_, {:async, ticket, target, _ctx}}, result),
    do: send(target, {:sub_reply, ticket, result})

  def reply(from, result), do: GenServer.reply(from, result)

  def normalize(:close_stdin), do: {:close_stdin, []}
  def normalize(k) when k in [:interrupt, :cancel, :kill], do: {:control, k, []}
  def normalize({:write_status, id}), do: {:op_status, id}

  def normalize({:write, bytes, opts}) do
    if Keyword.keyword?(opts) and Keyword.has_key?(opts, :op_id) and
         Keyword.has_key?(opts, :expected_offset) and not Keyword.has_key?(opts, :timeout),
       do: {:write, bytes, opts},
       else: :invalid
  end

  def normalize(op) when op in [:status, :monitor, :forget], do: op

  def normalize(op)
      when is_tuple(op) and
             elem(op, 0) in [:read, :ack, :wait, :ack_monitor, :demonitor, :await_write],
      do: op

  def normalize(_), do: :invalid

  defp reserve_slot(table, slots, token, deadline, op) do
    Enum.find(slots, fn slot ->
      :ets.insert_new(table, {slot, token, self(), deadline, op})
    end)
  end

  # Keep one stop-only slot even if both ordinary and progress calls fill up.
  # Progress calls can also use ordinary capacity, but never the stop slot.
  defp slots_for({:bound, _, op}), do: slots_for(op)

  defp slots_for({:control, kind, _}) when kind in [:kill, :cancel],
    do: [@stop_slot | Enum.to_list(1..63)]

  defp slots_for(op) do
    if progress?(op),
      do: Enum.to_list(@progress_slots) ++ Enum.to_list(@ordinary_slots),
      else: @ordinary_slots
  end

  defp progress?({:control, :interrupt, _}), do: true
  defp progress?({:ack, _, _}), do: true
  defp progress?({:ack_monitor, _, _}), do: true
  defp progress?({:demonitor, _}), do: true
  defp progress?({:close_stdin, _}), do: true
  defp progress?({:renew, _}), do: true
  defp progress?(:forget), do: true
  defp progress?(_), do: false

  # A dead local caller can no longer notify us. Keep only rows whose
  # exact token still occupies the mailbox, even under unrelated traffic.
  # The conditional delete cannot free a claimed or reused slot.
  defp reap_dead(pid, table) do
    dead =
      for [slot, token, caller] <- :ets.match(table, {:"$1", :"$2", :"$3", :_, :_}),
          not Process.alive?(caller),
          do: {slot, token, caller}

    with [_ | _] <- dead, {:messages, messages} <- Process.info(pid, :messages) do
      pending =
        for {:admitted, slot, {:sub_ticket, caller, ^pid, {token, _}, _}, _, _} <- messages,
            into: MapSet.new(),
            do: {slot, token, caller}

      for {slot, token, caller} = row <- dead, not MapSet.member?(pending, row) do
        :ets.select_delete(table, [{{slot, token, caller, :_, :_}, [], [true]}])
      end
    end
  end

  # At the start of a new burst the owner can also return abandoned
  # credits in another lane. Skip the census on the single-call path.
  def reap_idle(table, metadata) do
    if :ets.info(table, :size) > 1 + metadata, do: reap_dead(self(), table)
  end

  def claim(table, slot, token, caller) do
    case :ets.lookup(table, slot) do
      [{^slot, ^token, ^caller, at, op}] ->
        if :ets.select_replace(table, [{{slot, token, caller, :_, :_}, [], [{{slot, token}}]}]) ==
             1 do
          if at > now() and Process.alive?(caller) do
            {:ok, op, at}
          else
            :ets.delete(table, slot)
            :expired
          end
        else
          :expired
        end

      _ ->
        :expired
    end
  end
end
