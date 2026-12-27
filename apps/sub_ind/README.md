# SubInd

**Development API.** Native custody can survive a controller exit. Recovery
requires the original host, namespace, guardian and persisted launch intent.
A new attachment grants custody only. It cannot restore application state
or prove an interrupted call completed.

On Windows, start the controller or agent from a native session that permits
Independent placement. A restrictive parent Job can refuse the launch.
Preserve any reservation and inspect it before attempting reclamation.
Keep containment and system policy enabled.

## Independent services

Configure a [private namespace](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md) first. Use fresh 16-byte
IDs. The caller supplies `persist`, which durably stores the anchor, exact
sensitive launch bytes and claim ID together before any reservation.

```elixir
alias SubInd, as: I
{:ok, client} = I.Client.new(route: :local)
claim = :crypto.strong_rand_bytes(16)
opts = [session_id: :crypto.strong_rand_bytes(16), operation_id: :crypto.strong_rand_bytes(16),
        deadline_ms: 60_000, drain_timeout_ms: 5000, stdout: :capture, stderr: :capture,
        output: %{bytes: 262_144, overflow: :block, retention_ms: 30_000}]
with {:ok, anchor, raw} <- I.plan(client, namespace_id, executable, args, opts),
     :ok <- persist.(anchor, raw, claim),
     {:ok, ^anchor} <- I.prepare(client, anchor, raw),
     {:ok, handle} <- I.connect(client, anchor, attach_id: claim) do
  I.start(handle, raw)
end
```

Never replay an uncertain START. Keep the original artifact and identity.

Finite workloads allow blocking capture up to a 24-hour runtime. Indefinite
operation requires explicit infinity and either a bounded drop-oldest stderr tail with discarded stdout or full
discard with blocking overflow. Loss is reported through gaps. Final retention
is 1-60,000 ms. Full discard reserves zero output bytes for either lifetime,
while every live session still occupies a slot.

Use SubInd for all session operations, including write, read, ack, wait and
forget. Forget requires confirmed cleanup and waits for the native settlement
record before releasing the attachment. Final retention still applies; forget
does not erase the native record or shorten its retention period. Handles
require the exact original namespace, ID and incarnation.
A connection cannot restart a lost owner. See the repository operator guide
for configuration, audit and capacity limits.

From apps/sub_ind run mix deps.get --only test and mix test. The application
builds subd_ind from source. For a combined deployment use the release steps
in integration/combined/mix.exs.

## Attach and recover

The first claim is a connect. Persist every new claim ID before sending it.
When a receipt goes missing, use a read-only inspection and compare the whole
anchor and the claim. The following example takes over a known accepted claim
after an explicit authorization decision.

```elixir
h = anchor.handle
{:ok, facts} = I.inspect(client, h.namespace, h.id)
true = facts["anchor"] == I.Contract.RecoveryAnchor.portable(anchor)
true = facts["attach_id"] == Base.encode16(last_claim, case: :lower)
epoch = String.to_integer(facts["attachment_epoch"])
next = :crypto.strong_rand_bytes(16)
:ok = persist_claim.(next, epoch)
{:ok, handle} = I.reconnect(client, anchor, attach_id: next, expected_epoch: epoch)
I.reconcile_start(handle)
```

Missing authority evidence leaves the outcome unknown. Only verified prepared
state with both claim fields null permits a first connect. Recovery fences the
old connection and cannot launch. Keep native capacity charged through loss.
Use `I.disconnect(handle)` to leave deliberately. Default retain never renews.
For a lease, add `detach_policy: :terminate_on_lease_expiry, lease_ms: 15000`
at plan. Call `I.renew(handle, sequence)` starting at 1 on each epoch before
expiry. An exact last duplicate returns the same receipt without extending.
Expiry stops input and initiates termination. Verify cleanup independently.

For asynchronous bootstrap use e.g. `I.submit(client, {:plan, namespace_id,
executable, args}, opts)`, then `I.await(ticket, 5000)` or consume
`{:sub_reply, ticket, result}`. The same rule covers prepare, connect,
reconnect and management. Bind the returned handle once per attachment with
`I.bind(handle)`. Attached commands include `{:start, raw}`, `:reconcile_start`,
`{:renew, sequence}`, `:disconnect` and the shared commands in the root guide.

## Remote client

Declare `extra_applications: [:ssl]` in the remote controller Mix application
so the runtime includes the TLS client modules.
Configure the [native service](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md#native-agent) separately.

```elixir
{:ok, _} = Application.ensure_all_started(:ssl)
host = "exec.example.org"
route = %{address: "192.0.2.10", port: 9443, certfile: client_cert, keyfile: client_key,
          cacertfile: server_ca, profiles: %{"worker" => profile_sha256}}
{:ok, client} = I.Client.new(route: {:agent, host}, routes: %{host => route})
I.plan(client, namespace_id, {:profile, "worker"}, args, Keyword.put(opts, :containment, :root))
```

Match the profile's exact literal argument list and containment. Use `:strong`
for a Windows Job, and `:root` or `:group` on Linux. Pass the remote client
through the same persistence, preparation and claim steps. The verified TLS
name is the stable host ID. Each attachment has a dedicated TLS stream.


## Local capacity and terminal inspection

`I.reconcile/0` observes the bounded local actor/connection ledger. A ledger
restart restores exact rows and monitors without tearing down unrelated
sessions. Each connection stays dormant until its original actor's grant,
owner registration and activation are committed. The credit returns only
after both local owners end; native Independent custody is accounted elsewhere.

Compare `I.inspect/3` against the saved plan before acting. A live or
terminal record carries the original portable `anchor` and separate
`lease_ms`. Compare both, including the original generation in the anchor.
The namespace's current generation can advance while an older session survives.
An unlocked terminal has null `attachment_epoch` and `attach_id`.

- For `settled`, verify the actual scope against the original requirement.
- For `never_started`, no domain was acquired. The reservation's default scope
  cannot prove a process was stopped.
- A missing row or an unlocked prepared record leaves the outcome unresolved.

Inspection grants no control and performs no operator audit. A terminal row
retains its original byte reservation in the record. Use `I.admission/2` for
current charges. Upgrade the agent and controller together for this inspection
shape. Older replies without complete identity fail validation.

`I.observation/1` reports actual scope, including `:strong` for a Windows Job.
A confirmed `proof_id` identifies one fresh observation of this attachment
and revision. Keep the original plan for recovery.

`I.await(ticket, timeout)` does not redispatch. Local wait expiry returns
`:timeout` at `:await` with `detail.scope == :local_wait`; retain the ticket to
observe its eventual completion. A native exchange computes one progress end
from the caller remaining time, clamped to 5–60 seconds, before connecting.
Each subsequent phase uses that same end. Stops have independent bounded
ends while receipt correlation remains FIFO. An unresolved predecessor closes
the binding even if a later stop may already have reached the guardian.
An already validated receipt or event is delivered before a subsequent receive
rearm failure. Transport loss then revokes freshness without erasing that
completed result; only the remaining pending requests become unresolved.
