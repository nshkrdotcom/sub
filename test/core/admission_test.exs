defmodule SubCore.AdmissionTest do
  use ExUnit.Case, async: true
  alias SubCore.{Channel, Slots}
  alias SubCore.Contract.Error

  test "expired live submissions retain eligible capacity until consumed" do
    table = Slots.new()
    state = %{admission: table}
    {wake, nil} = :ets.lookup_element(table, 61, 2)
    assert {:noreply, ^state} = Slots.consume(state, 61, wake, nil)
    opts = [timeout: 60_000]
    for _ <- 1..60, do: assert({:ok, _} = Slots.async({self(), table}, :status, opts))

    assert {:error, %Error{code: :busy, retry: :safe}} =
             Slots.async({self(), table}, :status, opts)

    for _ <- 1..3,
        do: assert({:ok, _} = Slots.async({self(), table}, :disconnect_independent, opts))

    assert_receive {:admitted, 61, ^wake}

    assert {:error, %Error{code: :busy, retry: :safe}} =
             Slots.async({self(), table}, :disconnect_independent, opts)

    assert {:ok, cancellation} = Slots.async({self(), table}, {:control, :cancel, []}, opts)
    assert_receive {:admitted, 64, stop_wake}

    # Hold every wake and move only the unclaimed deadlines past expiry.
    # The live caller still owns each envelope; no clock wait is needed.
    expired = System.monotonic_time(:millisecond) - 1

    for {slot, claim, {from, op, _}} <- :ets.tab2list(table),
        do: :ets.insert(table, {slot, claim, {from, op, expired}})

    rows = :ets.tab2list(table) |> Enum.sort()
    assert length(rows) == 64

    assert {:error, %Error{code: :busy, stage: :request, retry: :safe}} =
             Slots.async({self(), table}, {:control, :kill, []}, opts)

    assert Enum.sort(:ets.tab2list(table)) == rows

    assert {:noreply, ^state} =
             Slots.consume(state, 64, stop_wake, fn _, _, _, _, _ ->
               flunk("an expired request must not reach the admission callback")
             end)

    assert_receive {:sub_reply, ^cancellation,
                    {:error, %Error{code: :timeout, stage: :request, retry: :safe}}}

    assert {:ok, _} = Slots.async({self(), table}, {:control, :kill, []}, opts)
  end

  test "only the binding owner can retire pending lanes" do
    mon = Process.monitor(self())
    ref = {__MODULE__, self(), nil, {self(), mon}}

    channel = %Channel{
      owner: self(),
      ref: ref,
      provider: __MODULE__,
      pending: %{start: {1, :start}, event: {2, :notice}}
    }

    assert {:error, :unavailable} = Task.async(fn -> Channel.unbind(channel) end) |> Task.await()
    assert :unmatched = Channel.receive_reply(channel, {:sub_reply, 3, :ok})

    assert {:lost, %{start: :start, event: :notice}, retired} =
             Channel.receive_reply(channel, {:sub_reply, 2, {:error, %{code: :stale_attachment}}})

    assert retired.pending == %{}
    assert :unmatched = Channel.handle_down(retired, {:DOWN, mon, :process, self(), :normal})
    assert :ok = Channel.unbind(retired)
  end

  def unbind({_, _, _, {_, mon}}), do: Process.demonitor(mon, [:flush])

  # Independent bounded model of two original grants, not a second admission
  # implementation. The product ledger tests exercise the actual persist/reply
  # and transport-owner cuts; this explores their possible interleavings.
  test "admission preserves both original grants across bounded crash histories" do
    initial = Enum.map(1..2, &row/1)
    assert explore(initial, &direct/1, &direct_invariant/1) > 100
    assert explore(initial, &independent/1, &independent_invariant/1) > 50
  end

  defp row(id) do
    %{
      id: id,
      phase: :none,
      actor: true,
      grant: false,
      owner: :none,
      sent: false,
      proof: false,
      bytes: 0,
      op: nil
    }
  end

  defp explore(initial, next, invariant) do
    {seen, _} =
      Enum.reduce(1..14, {MapSet.new([initial]), [initial]}, fn _, {seen, frontier} ->
        following =
          successors(frontier, next, invariant, seen)

        {MapSet.union(seen, following), following}
      end)

    MapSet.size(seen)
  end

  defp successors(frontier, next, invariant, seen) do
    for rows <- frontier,
        {row, index} <- Enum.with_index(rows),
        {event, changed} <- next.(row),
        reduce: MapSet.new() do
      acc ->
        candidate = List.replace_at(rows, index, changed)
        assert Enum.map(candidate, & &1.id) == [1, 2]

        if event in [
             :restart,
             :reconcile,
             :foreign_id,
             :foreign_operation,
             :stale_activation
           ],
           do: assert(candidate == rows)

        invariant.(candidate)
        if MapSet.member?(seen, candidate), do: acc, else: MapSet.put(acc, candidate)
    end
  end

  defp enabled(events) do
    for {event, true, changed} <- events, do: {event, changed}
  end

  defp direct(r) do
    dead_phase = dead_phase(r)

    enabled(
      direct_admission(r) ++
        [
          {:final, true, observe_final(r, r.id, r.op)},
          {:forget, r.phase == :inactive and r.actor,
           %{r | phase: :none, grant: false, bytes: 0, owner: :none}},
          {:worker_down, r.owner == :active,
           %{r | owner: :none, phase: if(r.phase == :engaged, do: :uncertain, else: r.phase)}},
          {:actor_down, r.actor,
           %{
             r
             | actor: false,
               owner: :none,
               phase: dead_phase,
               bytes: if(dead_phase == :none, do: 0, else: r.bytes)
           }},
          {:foreign_id, true, observe_final(r, 3 - r.id, r.op)},
          {:foreign_operation, true, observe_final(r, r.id, 2)},
          {:restart, true, r},
          {:reconcile, true, r}
        ]
    )
  end

  defp direct_admission(r) do
    reserved = r.phase == :reserved and r.actor
    engaged = r.phase == :engaged and r.actor

    [
      {:reserve, r.phase == :none and r.actor and not r.sent, %{r | phase: :reserved, bytes: 2}},
      {:grant_reply, reserved, %{r | grant: true}},
      {:open_transport, reserved and r.grant, %{r | owner: :active}},
      {:engage, reserved and r.grant, %{r | phase: :engaged, op: 1}},
      {:send_possible, engaged and r.owner == :active, %{r | sent: true}},
      {:definite_refusal, engaged and not r.sent, row(r.id)}
    ]
  end

  defp dead_phase(r) do
    case r.phase do
      phase when phase in [:reserved, :inactive] -> :none
      :engaged -> :uncertain
      phase -> phase
    end
  end

  defp observe_final(r, id, op) do
    if r.phase in [:engaged, :inactive] and r.actor and r.owner == :active and r.sent and
         id == r.id and op == r.op, do: %{r | phase: :inactive, proof: true, bytes: 1}, else: r
  end

  defp direct_invariant(rows) do
    assert Enum.sum(Enum.map(rows, & &1.bytes)) <= 4

    for r <- rows do
      if r.sent and not r.proof, do: assert(r.phase in [:engaged, :uncertain])
      if r.phase == :inactive, do: assert(r.proof)
      assert r.phase == :none == (r.bytes == 0)
      if r.owner == :active, do: assert(r.actor and r.grant and r.phase != :none)
    end
  end

  defp independent(r) do
    enabled(
      independent_admission(r) ++
        [
          {:actor_down, r.actor,
           %{r | actor: false, phase: if(r.owner in [:none, :ended], do: :none, else: r.phase)}},
          {:owner_down, r.owner in [:dormant, :active],
           %{r | owner: :ended, phase: if(r.actor, do: r.phase, else: :none)}},
          {:restart, true, r},
          {:stale_activation, true, r},
          {:native_workload_survives, true, r}
        ]
    )
  end

  defp independent_admission(r) do
    dormant = match?(%{actor: true, owner: :dormant}, r)
    reserved = r.phase == :reserved and r.actor

    [
      {:reserve, match?(%{phase: :none, actor: true, owner: :none}, r), %{r | phase: :reserved}},
      {:grant_reply, reserved, %{r | grant: true}},
      {:create_dormant, reserved and r.grant and r.owner == :none, %{r | owner: :dormant}},
      {:register_owner, reserved and r.owner == :dormant, %{r | phase: :registered}},
      {:persist_activate, dormant and r.phase == :registered, %{r | phase: :active}},
      {:activate_reply_open, dormant and r.phase == :active, %{r | owner: :active}}
    ]
  end

  defp independent_invariant(rows) do
    for r <- rows do
      if r.owner == :active, do: assert(r.phase == :active and r.grant)
      if r.owner == :dormant, do: assert(r.phase in [:reserved, :registered, :active] and r.grant)
      if not r.actor and r.owner in [:none, :ended], do: assert(r.phase == :none)
    end
  end
end
