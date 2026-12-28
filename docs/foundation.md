# Foundation boundaries

Each workload has a native guardian. The Rust policy core decides which
transitions are valid. The platform adapter supplies time and owns the OS
handles. On the Elixir side, SubCore correlates requests and observations.
Direct and Independent supply their own launch, attachment and retirement
rules.

For deployment and incident recovery, see [maintenance](maintenance.md).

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
| startup register, acquire_inner and abort | Consume START once. Interrupted preparation keeps its charge. Independent acquisition has a 5 s budget and stays with the owner after peer loss. Check time after cwd validation. OS create itself is synchronous. Watch direct VM identity across launch. |
| Root wait, population, Grace and Cleanup | Sample exit before stop. Force has a 5 s budget after bounded grace. Require observed root status and empty scope. Timeout freezes uncertainty. Later observations can confirm it. |
| Pipes poll, Outbox and attachment retirement | Pending polls consume no bytes. Ordered close drains one payload. Delivery credit requires submission. Disconnect revokes unacknowledged rights. Only captured readers affect output drain. |
| Reservation settlement and release | Retry known contention at 25 ms within the original retention window. Reclamation requires published settlement and a vacant lock. Standalone release tests observe VM death and exact root exit. |

## Unsafe operations and dependency review

Requalify custody, placement, attach and release after changing Tokio 1.54.2,
windows-spawn 0.1.0, rustix 1.1.4, libc 0.2.191 or windows-sys 0.61.2.

| Source | Lifetime and failure rules | Witness |
| --- | --- | --- |
| linux.rs group_signal, Root, VmWatch | Borrow live pidfds. Prepare argv and environment before fork. Check parent and set death signal before literal execve. For groups, the child queues its pidfd over a private close-on-exec datagram socket before exec. A failed nonblocking send refuses execution. The parent already owns the raw child when it receives the descriptor. A failed runtime registration returns the pin to custody. AsyncFd owns a stable descriptor. Bound each adopted-child reap turn to 64 observations. Nonconsuming waitid peeks exclude the original root; only Child observes its status. A 25 ms wake maintains progress while the root lives. | Custody, launch refusal, group cancellation and VM death |
| windows.rs Watch, exited, Root, vm_handle, identity, vm_dead and VmWatch | Boxed notification outlives callback. Disarm and drain the wait before closing its process. Query identity and Job population with live handles. The pinned launcher assigns the private Job at creation and commits infallibly after successful creation. | Custody, placement and cancelled waits |
| lib.rs inherited and streaming.rs pair | Check pipe type, duplicate necessary ends and transfer each owned handle once. Abandoned overlapped input can have unobserved progress. | Wire, duplex and stalled write |
| local.rs random, polling, pipe and peek | OS fills a bounded buffer. Borrow buffers and descriptors only during calls. Reject failed reads and stale peers. | Authenticated takeover and peer retirement |
| bootstrap/linux.rs spawn and bootstrap_reader | Set a new session and close-on-exec boundary in the child. Take bootstrap stdin ownership once. | Claim proof and worker death |
| platform/src/windows_create.rs and bootstrap/windows.rs | SID and ACL buffers live through creation. Free descriptors once. Check local file, directory, reparse and Job properties, wait on owned witnesses and transfer bootstrap handle once. | Private namespace checks, contested claims and placement refusal |
