# Foundation boundaries

## Source status

This is an unreleased and incomplete foundation source revision. The five Hex
packages and eight private Rust crates use the coordinated `0.2.0` version, but
no qualified release is delivered by this tree. Agent2 and the complete Remote
Direct facade are now implemented in source; their native/BEAM integration has
not compiled or executed in this environment.
Rust, Elixir, native Windows, mTLS and installed-package execution have not been
performed for the replacement. The source-level vector producer has run under
Python 3.13; its output alone does not qualify either implementation.

The following source gaps must close before a final host-only qualification
session can be assigned:

| Responsibility | Current source and required completion |
| --- | --- |
| Remote native service | Agent2 has physically separate mTLS control/data listeners, class-specific capacities, an exact one-use pair table, and a three-correlation relay. Actual adversarial mTLS, saturated data/handshake and late-old-EOF assertion producers remain incomplete. |
| Remote Direct owner | The agent invokes configured, verified standalone `subd remote-owner` with inherited asynchronous Windows control pipes or owned Linux pipes. The original helper process, route charge and exact wait survive late acquisition. Full native first-proof, 1/5/60-second lease, late-create and loss receipt families remain incomplete. |
| Remote Direct API | `SubRemote.spawn_async/5`, common Direct handles/facades and the common run/reduce collector are wired to the same Session. Real managed/custody-only/hybrid service consumers and all configuration matrix cells remain unqualified; missing causal producers still require source work. |
| Physical cancellation | Windows pending I/O retains original handles/buffers through actual completion and callback retirement. Independent control bridges have a finite Host owner and exact PID/creation-identity stop/wait; data disposal receipts also wait for actual actor DOWN. Full platform failure-cut producers and native-to-BEAM joined receipts remain incomplete. A timeout, `Port.close`, or cancellation request alone releases no charge. |
| Qualification and consumers | Known accepted SP2/agent1/inline-collector paths and route examples have been migrated. The canonical Foundation runner owns Q-02, the three explicit Q-05/Q-32 composition-refusal assertions, and Q-09 native factory, full/lean product, installed public/confidential intent and remote-profile producers. These new native/BEAM owners remain unexecuted here and require actual four-target qualification. Q-03/04/06/07/08, Q-25, complete native/foreign failure histories, and the full configuration matrix still require complete causal producer source. No missing capability may pass through an unsupported result or a legacy suite exit code. |
| Release | Complete the source above, compile and correct every target branch, create real locks/artifacts/signatures, and verify extracted package consumers. The existing producers and signing fixtures have not executed here. |

The source has been reviewed and corrected in several bounded passes, but those
passes do not establish source closure. The remaining sections describe current
implemented boundaries and retained operational contracts. Newly authored
Rust/Elixir code remains uncompiled here. No runtime module depends on an
external engineering report.

Each workload has one native guardian. The Rust policy core decides from
explicit inputs; the guardian supplies time and orchestrates effects. Custody
owns exact OS identities and creation. Interaction owns selected endpoints
and byte progress. Wire validates bounded frames and exact launch bytes.
On the Elixir side, SubCore correlates requests and observations. Direct and
Independent supply their own launch, attachment and retirement rules.

For deployment and incident recovery, see [maintenance](maintenance.md).

## Products and native owners

All four execution modes (`Sub`, `SubInd.Local`, `SubRemote`, and `SubIndRemote`)
are exposed by the single public application `apps/sub` (`:sub`) built over the four
internal core packages (`core/sub_core`, `core/sub_host`, `core/sub_agent`, and
`core/sub_ind_core`). When native helpers are enabled (default), `apps/sub` compiles
and verifies both `subd` (`priv/installed-subd.json`) and `subd_ind`
(`priv/installed-subd_ind.json`). Remote-only controllers opt out with
`config :sub, native: :none` or `SUB_NATIVE_MODE=none` so no Rust toolchain or local
helpers are required. Independent sessions start on demand.
The new standalone Remote Direct shell uses the same guardian workload engine
and a protected native controller lease. Its agent caller and BEAM public
lifecycle use the same native owner and Direct Session. Lease expiry is bounded authority loss; it does
not claim instantaneous revocation across a partition or observed OS cessation.

The native workspace contains eight private crates: `sub-core`, `sub-custody`,
`sub-interaction`, `sub-wire`, `sub-guardian`, `sub-native`, `sub-independent`
and `sub-agent`. The dependency-free policy core remains `no_std` and
unsafe-free. Custody and interaction are siblings; neither imports wire or
the other's runtime. Guardian owns custody and bounded interaction facts. Each Direct/Independent product shell owns its optional managed engine and joins typed facts, lifecycle effects and physical delivery receipts. Guardian has no dependency on the interaction engine.
Direct and Independent retain their separate VM and durable-authority rules.
The agent uses canonical wire validation and Independent operations while
enforcing the authenticated host's profile policy.

The controller's control Connection owns generation, correlation and original
absolute deadlines. It admits distinct ordinary, stop and progress classes;
their exact replies may arrive out of order. Local managed data is owned by
`SubCore.Host.DataLane`, and remote TLS data by `SubAgent.DataLane`, using pure
frame, binding and correlation rules in `sub_core`. Independent chooses these
effect shells through its static `open_data/5` and `close_data/1` provider
callbacks. Each data owner starts dormant, is registered under the original
ledger grant, and is activated only after authorization. Session remains
available to handle timers and owner loss during attachment.
There is no public adapter registry or automatic carrier fallback.

## Acquisition and optional interaction

Before creation, prepare the owned child bindings and guardian resources.
Recheck the observed launch budget, stop intent and Direct VM identity before
entering the single-use launch permit. Creation stays synchronous on the
existing creator thread. Commit exact custody immediately on success, before PID queries, reactor registration or publication.
A post-create error retains the root through cleanup and cannot become a
definitive no-execution receipt.

Closed stdin with both outputs discarded selects the absence of an interaction engine.
Custody prepares null child bindings, with no managed reader or writer, no retained-byte
allocation and no managed drain prerequisite. Input-only, capture-only,
merged and hybrid layouts prepare only their selected endpoints. Lost managed
resources remain a failed interaction with incomplete evidence; missing pipes
never imply an unselected engine or successful output completion. Custody capacity and
scope cleanup remain charged and observed independently of stream selection.

The synchronous create call has no hard response bound. If a Direct VM dies
inside it, target code can run before creation returns and the guardian
reconciles. Linux keeps its creator-thread and parent-death semantics, pidfd
root identity and distinct process-group limits. Windows retains private
Job assignment at creation and exact process waits. Neither contract promises
universal descendant containment or guardian-crash recovery. Terminal requests
still refuse before launch; PTY/ConPTY implementation is outside this version.

## Protocol and evidence

A native SP3 frame has a 128-byte fixed header, including its required 48-byte
trace/attempt context. It binds the control/data role, request, attachment epoch,
data generation and exact namespace/session/incarnation. Control has generation
zero; data has a positive generation. Check role and subject before correlating
the immutable request context. Direct HELLO uses request 1 at epoch zero.
Only unsolicited EVENT and protected native CHALLENGE use request zero. Each
CREDIT receives one correlated response containing data, a gap, stream end,
busy or error. The control packet cap is 262144 bytes, control JSON cap 245760,
raw chunk cap 65536 and credit cap 131072. Data WRITE/OUTPUT packets have a 65688
byte cap; other data metadata and pre-auth frames have a 4096 byte cap. Protected
CHALLENGE, PING, PONG, UNBIND_DATA, CANCEL and KILL packets also have a 4096 byte
cap. Control and data have separate output charges and endpoints; stop and
progress retain reserved admission while an ordinary request remains pending.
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

1. The product-owned interaction engine reads into bounded scratch space and retains bytes for the
   channel. A read credit identifies the channel, starting cursor and limit.
2. The product connects the typed retention ticket to its encoded response in reusable scratch space, including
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
| Namespace, Session and Runtime.Connection | 32 startup tickets and 60 ordinary, 3 progress and 1 stop slots per session. Caller loss abandons the response. Stop and protected progress retain separate physical request classes while an ordinary reply is pending. At submit, the progress end is now + min(60000, max(5000, caller remaining)); expired callers cannot begin an effect. The end is fixed across phases and events. Each exact reply consumes only its original request/context, even when another class completes first. All owned physical resources must retire before their Independent credit returns. |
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
| custody/src/windows_io.rs and custody/src/local_channel.rs | Exact OVERLAPPED storage, callback state and buffers outlive cancellation requests. Disposal waits for actual completion and callback retirement before closing the original handle. Product-specific platform assembly owns selected stdio endpoints. | Wire, duplex, stalled write and held actual cancellation callback |
| independent/src/local/windows.rs and local.rs | Retain current, retiring and unresolved control peers together. Private client acquisition retains the original caller's charge; listener retirement drains each original callback before capacity returns. | Authenticated takeover, old-peer callback hold and actual peer retirement |
| independent/src/bootstrap/linux.rs spawn and bootstrap_reader | Set a new session and close-on-exec boundary in the child. Take bootstrap stdin ownership once. | Claim proof and worker death |
| custody/src/windows_create.rs and independent/src/bootstrap/windows.rs | SID and ACL buffers live through creation. Free descriptors once. Check local file, directory, reparse and Job properties, wait on owned witnesses and transfer bootstrap handle once. | Private namespace checks, contested claims and placement refusal |

## One-shot launch bootstrap and native variants

Public `bootstrap: nil` or an omitted option supplies no launch record. A binary
of 0 through 4,096 bytes becomes canonical native `bootstrap: {bytes_hex: ...}`;
the native spec always contains this key, including null. Both reserved locator
names are refused in the resolved environment, with Windows case folding.
Linux normalizes the owned reader above fd2 before child stdio setup; Windows
uses the launcher's explicit `env_handle` transaction under the private Job.
The parent never prefills the pipe. Root is committed before delivery begins.
The original startup end caps the asynchronous write, including partial progress.
START completes only after delivery succeeds or fails. Metadata exposes computed
length/digest and written prefix, not the record. Successful OS write is distinct
from SDK parsing or application readiness. Failed delivery retains the same Root
and cleanup obligation.

The default `managed` feature links the selected endpoint engine. The full helper
still creates no engine for a null layout. `cargo build --locked -p sub-native
--no-default-features` and the corresponding `sub-independent` command select
lean helpers. Their product shells refuse a managed layout before native create.
The actual compiler-artifact closure is checked for each variant; manifest
inspection alone is not qualification. Acquisition/registration and stream-failure
witnesses moved with their concrete engine owner into `native/direct/src/session`.
The Rust pure core carries only fixed-size `InteractionFacts`/`InteractionEffects`.
