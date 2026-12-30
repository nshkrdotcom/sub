# Foundation boundaries

Each workload has one native guardian. The Rust policy core decides from
explicit inputs; the guardian supplies time and orchestrates effects. Custody
owns exact OS identities and creation. Interaction owns selected endpoints
and byte progress. Wire validates bounded frames and exact launch bytes.
On the Elixir side, SubCore correlates requests and observations. Direct and
Independent supply their own launch, attachment and retirement rules.

For deployment and incident recovery, see [maintenance](maintenance.md).

## Products and native owners

All four execution modes (`Sub`, `SubInd` with `SubInd.Local`, `SubRemote`, and `SubIndRemote`)
live in the single `:sub` Mix package with strict compile-time `Boundary` separation across
`SubCore`, `SubCore.Host`, `SubAgent`, `Sub`, `SubInd`, `SubInd.Local`, `SubRemote`, and
`SubIndRemote`. When native helpers are enabled (the default), `:sub` compiles and verifies
both `subd` (`priv/installed-subd.json`) and `subd_ind` (`priv/installed-subd_ind.json`).
Remote-only controllers can opt out with `config :sub, native: false` or `SUB_NATIVE_MODE=none`
so no Rust toolchain or native binaries are required or bundled. Independent sessions start on demand.
Remote Direct uses a private agent child, challenge renewal and the same
guardian workload engine. Its authority ends on connection loss or expiry.

The native workspace contains eight private crates: `sub-core`, `sub-custody`,
`sub-interaction`, `sub-wire`, `sub-guardian`, `sub-native`, `sub-independent`
and `sub-agent`. The dependency-free policy core remains `no_std` and
unsafe-free. Custody and interaction are siblings; neither imports wire or
the other's runtime. Guardian composes them and owns attachment delivery.
Direct and Independent retain their separate VM and durable-authority rules.
The agent uses canonical wire validation and Independent operations while
enforcing the authenticated host's profile policy.

The controller's Connection owns FIFO ordering, generation and absolute
deadlines. TLS, local Unix sockets and the Windows Port bridge each implement
the same private carrier contract. Their endpoint state belongs to Connection;
Session remains available to handle timers and owner loss during attachment.
There is no public adapter registry or automatic carrier fallback.

## Acquisition and optional interaction

Before creation, prepare the owned child bindings and guardian resources.
Recheck the observed launch budget, stop intent and Direct VM identity before
entering the single-use launch permit. Creation stays synchronous on the
existing creator thread. Commit exact custody and the prepared interaction
immediately on success, before PID queries, reactor registration or publication.
A post-create error retains the root through cleanup and cannot become a
definitive no-execution receipt.

Closed stdin with both outputs discarded selects Disabled interaction.
It has null child bindings, no managed reader or writer, no retained-byte
allocation and no managed drain prerequisite. Input-only, capture-only,
merged and hybrid layouts prepare only their selected endpoints. Lost managed
resources remain a failed interaction with incomplete evidence; missing pipes
never imply Disabled or successful output completion. Custody capacity and
scope cleanup remain charged and observed independently of stream selection.

The synchronous create call has no hard response bound. If a Direct VM dies
inside it, target code can run before creation returns and the guardian
reconciles. Linux keeps its creator-thread and parent-death semantics, pidfd
root identity and distinct process-group limits. Windows retains private
Job assignment at creation and exact process waits. Neither contract promises
universal descendant containment or guardian-crash recovery. Terminal requests
still refuse before launch; PTY/ConPTY implementation is outside this version.

## Protocol and evidence

A native frame has a 24-byte base header followed by a required 48-byte
trace/attempt context. The header carries major 2, kind, flags 1, 64-bit request
and epoch, and four zero reserved bytes in network order. Check the handshake at attach,
then correlate connection, epoch, kind and request. Direct HELLO uses request 1
at epoch 0 and binds the original VM and session identities. Direct stays on
epoch 1. Only Independent supports challenge authentication and takeover.
Only unsolicited events use request zero. Each CREDIT receives one correlated response containing data, a gap, stream end, busy or error. The packet cap
is 262144 bytes, control cap 245760, chunk cap 65536 and credit cap 131072. The OTP port and its message queue use busy thresholds
of one and two maximum packets including the four-byte prefix. This leaves
room to submit a stop behind a large request without suspending the executor.
Unused IDs 0x15, 0x18, 0x19 and 0x33 are rejected. RELEASE at 0x1a is live
and carries terminal forget or Independent lease renewal. Channels are stdout 1 and stderr 2. ACK echoes channel and cursor.
Cursor text is canonical unsigned decimal through u64. Duplicate keys and
floating-point JSON fail. START hashes exact nested spec bytes.

A refusal or verified no-execution reply releases only the matching engaged
operation. Lost evidence requires reconciliation. Only confirmed current
custody permits terminal shrink or forget. Live acknowledgements and later
cleanup leave the frozen result unchanged. A forced pending Windows write
can have an unknown suffix. Kernel writes cannot prove application consumption.

## Following one output chunk

1. The guardian reads into bounded scratch space and retains bytes for the
   channel. A read credit identifies the channel, starting cursor and limit.
2. The guardian prepares the response in reusable scratch space, including
   its nine-byte channel and offset prefix. The validated outgoing packet
   owns its bytes while it waits for transport. Preparing a reply alone
   grants no acknowledgement rights.
3. The session reader yields the delivered interval. With `ack: :on_next`,
   the next demand acknowledges it before reading more. A halt leaves the
   last item available. A gap or truncated end needs an explicit decision.
4. An advancing ACK updates the channel and its observation sequence.
   Repeating the same ACK returns the current receipt. An invalid ACK
   returns an error. Neither creates another snapshot event.

The retention limit covers retained output bytes. Budget separately for
transport packets, OS pipes, unused page space and data the caller keeps.
The exchange keeps one event credit so a slow observer cannot accumulate
a queue of snapshots.

## Effects and cancellation

| Owner and site | Budget, interruption and positive evidence |
| --- | --- |
| Namespace, Session and Runtime.Connection | 32 startup tickets and 60 ordinary, 3 progress and 1 stop slots per session. Caller loss abandons the response. One stop can follow an ordinary request while its reply is pending. At submit, the progress end is now + min(60000, max(5000, caller remaining)); expired callers cannot begin an effect. The end is fixed across phases and events. Each stop has its own bounded end; FIFO replies cannot bypass missing predecessor evidence. Both local owners must end to return Independent credit. |
| Registry, Namespace and SessionSupervisor | One-for-all prevents a fresh registry from coexisting with old actors. Shared child loss tears down sessions. The ledger is an isolated one-for-one sibling. It restores exact bounded VM-lifetime rows and monitors without stopping unrelated actors. Unknown Direct custody remains charged to its original identity. Independent dormant owners must be registered and activated durably in this VM before opening local resources. |
| bootstrap bounded, guard, reserve and publish | Synchronous opens, ACL checks, digest reads, sync and rename may block. Guard wait is 250 ms. A timed-out worker can still commit. Verify the exact record and life lock. Interrupted publication remains debt. |
| startup register, acquisition and abort | Consume START once. Interrupted preparation keeps its charge. Independent acquisition has a 5 s budget and stays with the owner after peer loss. Recheck time and observed Direct VM state after preparation. Commit both resource halves before querying or registering the root. OS create itself is synchronous and unbounded. |
| Root wait, population, Grace and Cleanup | Sample exit before stop. Force has a 5 s budget after bounded grace. Require observed root status and empty scope. Timeout freezes uncertainty. Later observations can confirm it. |
| Interaction poll, guardian Outbox and attachment retirement | Disabled has no stream polls or drain. Managed pending polls consume no bytes. Ordered close drains one payload. A correlated whole-frame flush grants delivery rights; a valid consumer ACK advances retention separately. Disconnect revokes unacknowledged rights. Only captured readers affect output drain. |
| Reservation settlement and release | Retry known contention at 25 ms within the original retention window. Reclamation requires published settlement and a vacant lock. Standalone release tests observe VM death and exact root exit. |

## Unsafe operations and dependency review

Requalify custody, placement, attach and release after changing Tokio 1.54.2,
windows-spawn 0.1.0, rustix 1.1.6, libc 0.2.191 or windows-sys 0.61.2.

| Source | Lifetime and failure rules | Witness |
| --- | --- | --- |
| custody/src/linux.rs group_signal, Root, VmWatch | Borrow live pidfds. Prepare argv and environment before fork. Check parent and set death signal before literal execve. For groups, the child queues its pidfd over a private close-on-exec datagram socket before exec. A failed nonblocking send refuses execution. The parent already owns the raw child when it receives the descriptor. A failed runtime registration returns the pin to custody. AsyncFd owns a stable descriptor. Bound each adopted-child reap turn to 64 observations. Nonconsuming waitid peeks exclude the original root; only Child observes its status. A 25 ms wake maintains progress while the root lives. | Custody, launch refusal, group cancellation and VM death |
| custody/src/windows.rs Watch, exited, Root, vm_handle, identity, vm_dead and VmWatch | Boxed notification outlives callback. Disarm and drain the wait before closing its process. Query identity and Job population with live handles. The pinned launcher assigns the private Job at creation and commits infallibly after successful creation. | Custody, placement and cancelled waits |
| guardian/src/lib.rs inherited and interaction/src/lib.rs pair | Check pipe type, duplicate necessary ends and transfer each owned handle once. Abandoned overlapped input can have unobserved progress. | Wire, duplex and stalled write |
| independent/src/local.rs random, polling, pipe and peek | OS fills a bounded buffer. Borrow buffers and descriptors only during calls. Reject failed reads and stale peers. | Authenticated takeover and peer retirement |
| independent/src/bootstrap/linux.rs spawn and bootstrap_reader | Set a new session and close-on-exec boundary in the child. Take bootstrap stdin ownership once. | Claim proof and worker death |
| custody/src/windows_create.rs and independent/src/bootstrap/windows.rs | SID and ACL buffers live through creation. Free descriptors once. Check local file, directory, reparse and Job properties, wait on owned witnesses and transfer bootstrap handle once. | Private namespace checks, contested claims and placement refusal |
