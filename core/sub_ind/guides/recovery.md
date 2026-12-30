# Controller recovery and leases

Recovery begins with the [saved launch record](getting-started.md). Use the
original host and namespace. Inspecting a session grants no control and
does not write an operator audit record.

## Establish who owns the session

Load the saved `anchor` and the last claim ID from storage. Compare both
the portable identity and the lease duration. The anchor records the
original generation even if the namespace has since advanced.
Keep the original lease even when reconnecting after a renewal. The local
helper and the agent check this value before transferring control. Deploy the
controller and agent together. An absent lease field differs from an explicit
null value for a retained workload.

```elixir
h = anchor.handle
{:ok, facts} = SubInd.inspect(client, h.namespace, h.id)
true = facts["anchor"] == SubInd.Contract.RecoveryAnchor.portable(anchor)
true = Map.fetch!(facts, "lease_ms") == anchor.lease_ms
```

| Observation | Next action |
| --- | --- |
| Verified live prepared session, no prior claim, both claim fields explicitly null | Use the saved first claim with `SubInd.connect/3`. |
| Live session with a matching accepted claim and epoch | Obtain takeover authorization before reconnecting. |
| Changed identity, missing row, missing fields or unlocked prepared record | Preserve the reservation and investigate. Do not start a replacement. |
| Unlocked final record with null epoch and claim | Inspect the final outcome. Null fields alone never authorize a first connection. |

## Take over an accepted claim

Only run this example after authorizing takeover of a live session.
`last_claim` is the saved 16-byte claim. Supply `persist_claim` to commit
the new claim and expected epoch to the same recovery record before use.

```elixir
true = facts["attach_id"] == Base.encode16(last_claim, case: :lower)
epoch = String.to_integer(facts["attachment_epoch"])
next = :crypto.strong_rand_bytes(16)
:ok = persist_claim.(next, epoch)
{:ok, handle} = SubInd.reconnect(client, anchor, attach_id: next, expected_epoch: epoch)
SubInd.reconcile_start(handle)
```

A successful takeover fences the previous controller. Reconciliation observes
the original start. It cannot launch another workload. If the takeover reply
is lost, inspect the saved new claim and current epoch before acting. A fresh
attachment cannot tell you whether the application processed a written byte.

## Decide how long to retain a disconnected workload

The default retain policy requires no renewal. To stop a workload after a
controller outage, plan it with `detach_policy: :terminate_on_lease_expiry`
and, for example, `lease_ms: 15_000`. Call `SubInd.renew(handle, sequence)`
before expiry. The allowed lease range is 300–300,000 milliseconds.
Start at 1 for each epoch. Repeating the last sequence returns
the same receipt without extending the lease. Expiry closes input and starts
termination. Verify cleanup separately.

## Stop a running worker

Disconnecting leaves the worker subject to its retain or lease policy.
To request shutdown, use the current attachment. Keep draining any captured
channels while the worker exits. This example assumes the readers run
separately or the plan discards both outputs.

```elixir
{:ok, _} = SubInd.cancel(handle)
{:ok, %{cleanup: {:confirmed, scope}} = result} = SubInd.wait(handle, timeout: 10_000)
IO.inspect({scope, result.root_exit, result.output_complete?})
```

Check that the confirmed scope covers the workload you launched. Finish
consuming any retained output you need before calling `SubInd.forget/1`.
If the wait times out, keep the handle and check `SubInd.status/1`.
Repeating cancellation preserves the original grace period. Use
`SubInd.kill/1` to force termination when your policy requires it, then
wait for cleanup evidence. If the connection fails, recover the original
session before deciding whether further action is needed.

## Interpret final records and capacity

For `settled`, compare the actual scope with the original requirement.
For `never_started`, no process domain was acquired. A default scope on a
reservation cannot establish that a process stopped. A Windows Job reports
`:strong`. A confirmed `SubInd.observation/1` proof ID identifies one fresh
attachment and revision. Retain the original plan for future recovery.

After `SubInd.forget/1` succeeds, the guardian can still hold its native
lock and byte reservation during final retention. Check `SubInd.admission/2`
for current charges before scheduling another worker. A settled record
proves the recorded outcome. It does not tell you when the slot became free.

Upgrade the agent and controller together. Older inspection replies can
lack the fields needed to verify the original identity.

`SubInd.reconcile/0` reports local actor and connection capacity. A ledger
restart restores the original rows and monitors. Each connection waits for
the original actor's grant, owner registration and activation. Local credit
returns after both owners exit. Native capacity remains separately accounted.

## Asynchronous callers

Submit a plan with `SubInd.submit(client, {:plan, namespace_id, executable, args}, opts)`.
Use `SubInd.await(ticket, 5_000)` or receive `{:sub_reply, ticket, result}`.
Preparation, connection, takeover and management also accept tickets. Bind
once per attachment with `SubInd.bind/1` and unbind in the same process.
Attached commands include `{:start, raw}`, `:reconcile_start`, `{:renew, sequence}`
and `:disconnect`.

A local wait expiry reports `:timeout` at `:await` with
`detail.scope == :local_wait`. Await the same ticket for the eventual result.
The native exchange shares one deadline across connection, send and response.
It clamps the remaining time to 5–60 seconds. Stops have independent budgets
but receipts stay ordered. An unresolved earlier request closes the binding
even if a later stop reached the guardian. A validated receipt or event
remains valid if the next receive fails. That failure revokes freshness and
leaves outstanding requests unresolved.

## Reading the last marker

When a read returns `eof?: true`, inspect `truncation`. A normal end has
`nil`. A drain deadline or native read failure yields `:drain_timeout` or
`:read_failure`, respectively. The marker advances no bytes. Check the final
`output_complete?` as well, since an earlier gap can precede a normal end.
