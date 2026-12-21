# SubInd

## Independent services

Provision a trusted namespace as described in the maintenance guide. The caller
supplies `persist_anchor`, which returns `:ok` only after a durable write.

```elixir
alias SubInd, as: I
opts = [session_id: :crypto.strong_rand_bytes(16), operation_id: :crypto.strong_rand_bytes(16),
        deadline_ms: :infinity, drain_timeout_ms: 5000, stdout: :discard, stderr: :capture,
        output: %{bytes: 65_536, overflow: :drop_oldest, retention_ms: 30_000}]
with {:ok, anchor, raw} <- I.plan(namespace_id, executable, args, opts),
     :ok <- persist_anchor.(anchor),
     {:ok, ^anchor} <- I.prepare(anchor),
     {:ok, handle} <- I.connect(anchor) do
  I.start(handle, raw)
end
```

After controller loss, load the anchor, call `I.reconnect(anchor)` and
`I.reconcile_start(handle)` on the returned handle. Never retry an uncertain
START. Keep raw launch bytes private. Takeover fences the prior attachment.
It cannot undo an accepted operation or reconstruct a dead owner.

Finite workloads allow blocking capture up to a 24-hour runtime. Indefinite
operation requires explicit infinity and either the stderr tail above or full
discard with blocking overflow. Loss is reported through gaps. Final retention
is 1-60,000 ms. Full discard reserves zero output bytes for either lifetime,
while every live session still occupies a slot.

Use SubInd for all session operations, including write, read, ack, wait and
forget. Handles require the exact original namespace, ID and incarnation.
A connection cannot restart a lost owner. See the repository operator guide
for configuration, audit and capacity limits.

From apps/sub_ind run mix deps.get --only test and mix test. The application
builds subd_ind from source. For a combined deployment use the release steps
in integration/combined/mix.exs.
