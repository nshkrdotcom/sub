# Native ownership and maintenance

Use this guide when installing helpers, recovering a disconnected worker or
checking whether a reservation can be released. For a first launch, see the
[Direct examples](../apps/sub/guides/getting-started.md) or the
[Independent setup guide](../core/sub_ind_core/guides/getting-started.md).

## Qualification

Run these commands from the workspace root on each supported host.

| Command | Coverage | GitHub Actions |
| --- | --- | --- |
| `mix qualify --routine` | Production feature checks, rustfmt, Clippy, default Rust tests and `mix ci` | Branch pushes and pull requests |
| `mix qualify --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS` | Routine checks plus slow, network and measurement cases, custody, wire, startup, release, detached source checks and collection of an actual isolated package run | Provisioned full qualification |

Run the full workflow on the candidate revision before tagging a release.
CI caches Cargo dependencies and Hex package downloads. An empty cache is
supported. Full qualification resolves locked dependencies before the offline
source checks. Detached checks use fresh consumer builds.

Start the Windows run inside `scripts/dev.ps1`. Keep the configured signed Cargo target
directory. Finish any separate experiments using those binaries before
rebuilding, since a running Windows process can hold its executable open.

Install rustfmt and Clippy for the toolchain pinned in `native/rust-toolchain`.
The workflow reads that pin and the repository’s `.tool-versions`.
Cargo metadata supplies package identities. Each helper builds separately
so the check sees the features that actually ship. Cargo and Git diagnostics
remain visible on stderr, separate from their machine-readable output.

The workspace driver runs the regular Mix projects with additional test
selectors and uses the compiled SubCore project for both native protocol
scripts. This keeps the frame codec and its dependencies in the same build
as the application. The bare OTP check exercises the outer executable port
on its own. Oversized-packet and invalid-handle cases deliberately provoke
native errors. Each check must still exit successfully.

Read `SUB_TEST_PLACEMENT_RESULT` alongside the test totals. A restricted
Windows Job exercises refusal and marks live Independent tests as skipped.
A live host skips the restricted Job case. Selecting slow tests preserves
these prerequisites.

Ordinary `mix test` excludes slow recovery, measurements and network tests.
Use `mix qualify` for the complete local run, including the ignored Rust
Independent deadline and catalog tests. In `integration/combined`, use
`mix test --include slow` for the multi-VM recovery cases or
`mix test --include network` for the application channel.

The native Direct test `controller_loss_at_launch_boundary` checks both
sides of the last controller observation on Linux and Windows. It orders
controller exit explicitly and verifies refusal or cleanup of the acquired
root. It requires no slow executable and places no limit on OS creation time.

Retention tests check byte and allocation bounds.
Use `cargo test --locked -p sub-core --test retention -- --nocapture`
from `native/` to inspect latency measurements separately from correctness.
Use `SUB_TEST_PLACEMENT_POLICY=require-independent` to require live placement.
Local network tests do not exercise a separately provisioned two-host agent.

When upgrading a pre-split checkout, preserve any live installations and
recovery records first. Start with fresh Mix build directories for the
consumers. An old `_build/prod/lib/sub_ind_core/priv` can still contain the local
helper. The release check rejects that stale controller installation.

The release checks launch the installed system outside the checkout with
an OS-only search path. The Direct consumer also observes VM death from an
external process. The source checks compile each product without its sibling.
Use the narrower commands below to diagnose one phase. Record the full run
separately from those partial results.

## Supported deployment

This workspace has one public application (`apps/sub`) and four supporting core Mix
projects (`core/sub_core`, `core/sub_host`, `core/sub_agent`, `core/sub_ind_core`).
Local Direct and Independent source maps cover x86_64 and aarch64 Linux GNU
and Windows MSVC. Each target still requires its own native execution evidence.
Remote-only controllers set `config :sub, native: :none` (or
`SUB_NATIVE_MODE=none`) to start OTP TLS without Cargo or local helpers. The remote
execution host separately installs verified `sub-agent` and `subd_ind`.

| Project | Native compiler | Installed native owner |
| --- | --- | --- |
| `core/sub_core` | None | None |
| `core/sub_host` | None | None |
| `core/sub_agent` | None | None |
| `core/sub_ind_core` | None | None |
| `apps/sub` (default `native: :prebuilt`) | `Mix.Tasks.Compile.SubNative` / `:sub_native` | `:sub`, products `subd` (`priv/installed-subd.json`) and `subd_ind` (`priv/installed-subd_ind.json`) |
| `apps/sub` (`config :sub, native: :none`) | No-op (`:sub_native` skipped) | None (pure BEAM remote-only controller) |

Build from the checkout or assemble a source distribution into a new directory.

```sh
elixir scripts/qualify.exs assemble /absolute/fresh/output
elixir scripts/qualify.exs sources
elixir scripts/qualify.exs releases
```

The output contains a staged tree and `sub.tar.gz`. Keep the unpacked
`apps/sub`, four cores, build support, release hook and eight-crate workspace
together. The archive includes Rust source even for remote controllers.
This is a path dependency distribution. No Hex publication is implied.
Git inventories include nonignored untracked files. Review them before
distribution. Outside Git use a clean source tree without generated output.

Each helper is built with the workspace lock and checked separately for
unwanted custody, TLS and test features. Release assembly selects only
the two manifest-bound helpers and verifies their copies. To change an
existing consumer to remote-only mode, set the build configuration above
and run `MIX_ENV=prod mix deps.compile sub --force` before assembly.
The release option `:sub_native`, if supplied, must agree with compilation.

Full qualification exercises local commands and verifies both remote
constructors with Rust tools removed from PATH in a separate controller
build. On restricted Windows it checks Independent refusal and preserves
the reservation for reconciliation. Failed retirement also preserves
namespace and audit evidence. For real network operations follow the
[two-host procedure](../integration/combined/README.md).

## Custody and failure boundaries

Direct and Independent owners retain native process authority.
A bridge or controller cannot launch a replacement workload during attachment.
The BEAM actor handles correlation, local ownership and bounded request slots.
An accepted request is not proof that its side effect completed. A missing
receipt is not permission to resend START or invent a write offset, or release
uncertain custody. The state-request reconciliation contract below is distinct.

Independent execution retains streams in bounded RAM. Use at most 256
trusted namespace bindings with unique IDs and canonical private paths.
Provision an empty private directory named by the lowercase hex ID and a
separate private audit directory for operator recovery. Linux requires
owner-only 0700 directories. Windows requires private ACLs on a local fixed
drive. Never take these paths from a workload.

```elixir
config :sub, :independent_namespaces, [
  %{id: namespace_id, path: namespace_path, priv: application_priv,
    package_version: "0.1.0", sha256: verified_helper_digest,
    mode: :current, audit_dir: private_audit_directory}
]
```

Local clients are constructed with `SubInd.Local.client/0,1`. Configure
`:independent_namespaces` under `:sub` explicitly; there is no automatic
configuration fallback. The host default remains under `:sub_ind_core`.
For current bindings, `application_priv` is the expanded
`:code.priv_dir(:sub)` path and the package version belongs to `:sub`.
Keep old immutable priv paths only as explicit retained bindings. Do not rename
historical pins or replace a binary beneath its live owner.

External callers such as `Snakepit.Sub.Independent.valid?/1` and its `route?`
helper must adopt the provider binding with the constructor change. The local
route discriminator remains `:local`, but that atom alone is insufficient:
the client must carry the trusted provider. Remote clients bind `SubIndRemote`.
Use `SubInd.Local.client()` for local operation and retain the canonical
`SubInd.Client` struct; the private adapters are not a consumer extension API.

Current bindings use the bundled installation. Verify and pin the digest at
deployment. A changed helper needs a fresh namespace for new work. Mark the
original binding `:retained` and keep the original installation, manifest and
package version available for inspection, takeover, control and retirement.
Never mix writers or start new work through that binding. Account for each
namespace separately. Direct always uses the bundled installation.

Use `SubInd.list(client, ns)`, `SubInd.inspect(client, ns, id)` and `SubInd.admission(client, ns)` for read-only
observations. A final workload result may precede durable publication. Short-lived
inventory and local claim commands wait up to 250 ms per contended admission
lock within the caller's deadline. A lock timeout returns local `namespace_busy`
with `retry: :safe`. Inspection leaves pending publication files untouched.
The in-process agent lookup remains nonblocking. The generation is the current
admission fence. Survivor rows
keep their original incarnation. An observation cannot authorize control.
`SubInd.resume_maintenance(client, ns, generation)` finishes only a published deletion list and works
on retained installations. Full retirement requires positive quiescence.

### Operator recovery after loss of application data

Use `SubInd.reclaim(client, namespace_id, session_id, incarnation, operation_id: id, reason: reason)`
only as the trusted local or authorized agent principal. Use a fresh 16-byte ID per action and a
non-sensitive reason of 1-256 UTF-8 bytes. The audit store serializes operators
across processes. Flush and atomic publication of intent precede takeover.
Retries must pass the same target, reason and ID. A missing receipt requires
reconciliation. No PID-only cleanup or manual deletion of debt.

A confirmed terminal receipt reports charges at observation time. Final
retention may hold resident credit for 60 seconds, longer than a 30-second
maintenance request. Read admission again for current capacity. Tombstones
occupy record slots until turnover or retirement.

Budget 1,024 entries of up to 4 KiB each in a journal and another full snapshot for replacement, plus the lock. Each snapshot is bounded at 4,195,392 bytes.
Completed receipts are eligible for pruning after 24 hours. After expiry
reassess the target before acting. Pending intents never expire automatically.
An unavailable or full audit store blocks new operator mutations. Recover the
store before retrying. Never delete an intent to free a slot. Guarantees cover
process interruption. Power loss and filesystem rollback are outside scope.

Native admission and BEAM-local admission are separate. A VM has at most
64 Independent local actor/connection records, not 64 native reservations.
A local credit returns only after both original owners have ended. An owner
starts dormant; the ledger records its exact grant and activation before it
can open a port or socket. The ledger lives outside the client restart group
and reconstructs its monitor set from bounded VM-lifetime persistent rows.
A ledger restart does not tear down the live client group or discard rows.

`SubInd.reconcile/0` reports local capacity and phases. `Sub.reconcile/0`
reports Direct capacity, original outstanding phases, oldest unresolved age
and a safe next action. These observations never clear physical custody on
process absence. Direct dead engaged rows remain uncertain; only a validated
final for the original identity and operation permits terminal shrink. Dead
reservations known never engaged may retire. Lowering configured capacity
never discards existing obligations or silently enlarges the limit. Recover
Independent native custody with its exact persisted anchor; an absent local
actor or terminal row is never a substitute for physical cleanup evidence.

Direct indexes live monitors by grant. When an actor exits, the ledger
checks the grant, monitor reference and actor before changing the row.
A restart rebuilds the monitors from VM-lifetime records. Keeping those
records outside the ledger process preserves uncertain obligations if the
ledger itself dies. An ETS table owned solely by that process would lose
them at precisely that point.

A successful Independent forget can precede release of the native lifetime
lock. Check the host’s admission report before counting the slot as free.
Do not remove a reserved directory to make room for another worker.

A Direct actor requires a successful ledger write before replying to terminal
wait, retained-byte shrink or forget. If the ledger fails during that call,
the actor ends and callers observe loss. A final write that reached the
VM-lifetime store remains terminal through restart; an interrupted write that
did not reach the store retains conservative engaged debt after actor loss.

An Independent client retires as soon as the local owner and last
subscriber leave and all calls, parked readers and native operations settle.
A disconnected client with interested parties keeps a 2000 ms reconnect
window. A successful reconnect invalidates the old timer token. Both the
actor and the executor must exit before their slot returns. Native custody
and retention continue independently.

A native prepare may return a bounded `prepare_refusal` receipt with schema 1,
stage `bootstrap`, effect `not_reserved_by_attempt`, a fixed reason and the
exact requested anchor. A complete, successful command receipt is required;
the BEAM validates its full anchor and maps only known reasons. `guard_busy`
maps to `namespace_busy`, and `record_limit` or `resource_limit` to
`quota_exceeded`; retry `safe` means retry of the same intent only, not proof
that an earlier attempt had no effect. `identity_exists` and
`metadata_unverifiable` require reconciliation (`session_exists` and
`namespace_unverifiable` respectively). `invalid_endpoint` means the native
endpoint is unusable (for example, a Linux socket path exceeding its byte
limit); it maps to `invalid_spec`, retry `never`, before reserving the identity.
The agent carries this correlated refusal over authenticated transport.
Incomplete or mismatched receipts,
unknown reasons, generic exit errors and uncertain post-reservation publication
or launch remain `outcome_unknown`. No stderr interpretation or implicit
retry is used. A terminal artifact mismatch remains distinct.

The repository tests and numbered C5 evidence describe the actual exercised
failure boundaries, repeated pressure trials, native peer and process witnesses,
and resource measurements. In particular, a positively witnessed unread response
does not by itself demonstrate a pending kernel write. Do not represent a gate
as independently accepted without the independent review.

### Private native namespace generation lifecycle

One guarded schema 1 catalog called generation holds all record rows and turnover inventories. A replacement is flushed before atomic rename. The lifetime lock, credential and IPC endpoint are separate physical resources.
Readers reject any other schema. Provision one stable private namespace
directory on the local filesystem. Keep the directory, generation fence and
admission lock in place while any issued anchor can exist. The public SubInd.plan/5
operation takes a client, namespace ID, executable, arguments and options.
It obtains the current verified helper's native generation and uses
that 128-bit value as the private handle's incarnation. It may initialize an
empty never-issued namespace but does not reserve or START a workload. The
caller must persist the complete returned anchor before preparing. A plan is
admissible only during that generation; a session ID can be reserved at most
once in it. Public direct handles and selection are unchanged.

Independent planning accepts only the workload specification, not a local owner,
owner-death policy, or transport selection. Local ownership is
adopted from the connection or reconnection caller; private owner death detaches.
The reservation records the platform default until START seals the verified
specification. Sealing publishes the requested containment in the same record
transition. The record alone cannot establish that launch succeeded.
A plan and its recovery anchor do not carry a BEAM PID. Supply a fresh attach_id on
connect and both a fresh attach_id and expected_epoch on takeover. Bootstrap
accepts trace and a timeout or deadline up to 60 seconds. Unknown or duplicate
options fail validation. See the [client guide](../core/sub_ind_core/README.md).
Direct spawn keeps its owner, owner-death, transport and timeout options, but
duplicate spawn keywords are invalid rather than silently selecting one value.

### Record turnover and retirement

All incarnations together share 256 records, 32 resident reservations and
2 GiB of retained-byte reservations. Only planning checks for turnover.
At the ceiling the native admission guard protects a full census. Vacant
PREPARED entries can settle as never started. Only vacant terminal records
are removable. RESERVED and SEALED debt and locked records stay charged.
A failed prepare or START never rotates the namespace.

Publish the checked successor incarnation and two sorted inventories before
deletion. Each slot stores a 32-character session ID and the 64-character digest
of the complete immutable anchor. The catalog permits 256 rows of up to 4096 bytes and
a total of 1,076,224 bytes. Budget a second copy for replacement.
New reservations require the
current incarnation. Survivors retain their original anchor and lifetime lock.

After interruption the next planner resumes only the published deletion list.
Admissions wait while deletion is pending. Exact survivors can attach and
settle. Unknown entries, changed identities and missing survivors fail closed.
Explicit `SubInd.retire_namespace(client, namespace_id, incarnation, operation_id: id)` requires
positive quiescence. Resume interrupted full retirement with its original
incarnation. Keep the guard and fence in place. Same-principal tampering, disk
rollback, owner loss, host reboot and power-loss durability are outside scope.

### Mutation identity and reconciliation

On the session protocol, START and ordered WRITE carry 128-bit operation IDs.
START binds its original admitted spec digest for the incarnation. Use
`SubInd.reconcile_start/2` to resolve a lost receipt. A WRITE ID binds offset, length
and payload digest within the retained 4096-record history. It cannot reuse the
START ID. An exact retained repeat returns its current receipt; a conflicting
retained ID is refused. A write at an old accepted offset is refused even after
history eviction; the ID is not a permanent deduplication ledger. Do not reuse
an evicted ID at a fresh offset. Reconcile retained writes through
`SubInd.write_status/2` or `SubInd.await_write/3`. Kernel write progress does not
establish application consumption or exactly-once application effects.

CLOSE_STDIN, CANCEL and KILL are monotonic state requests in both profiles. No
operation ID is accepted or generated for them. CLOSE_STDIN has an empty wire
map and queues the existing ordered barrier; its receipt and authoritative
status distinguish `stdin_close_requested` from `stdin_closed`. Closing can be
accepted while a write is pending. Cancellation or natural exit can close stdin
without a CLOSE request. The status fields are not per-caller attribution.
CANCEL and KILL carry containment scope only (the internal owner-death CANCEL
may identify its reason). The accepted `control_request` rank is none, cancel,
kill; repeating a request or requesting a lower rank does not issue a fresh
signal or restart grace. Explicit KILL may escalate CANCEL, without resetting
its cleanup budget or first termination reason. Observe completion through root
and cleanup/final facts, not the accepted request rank. A pre-START abort or
failed launch still requires the applicable negative receipt and native custody
evidence; request acceptance never establishes no-effect settlement.

On a missing state-request reply, obtain an authoritative snapshot on the
original attachment or exact-anchor recovery. A matching desired state is
sufficient even without per-caller attribution. If still necessary, repeat the
same state request; do not turn retrying CANCEL into KILL. A local timeout
remains distinct from transport loss and from the effect. A caller deadline
bounds its wait, not an already-sent correlated exchange. The executor owns a
separate absolute progress end computed once at submission from the caller's
remaining time, clamped to 5–60 seconds. One CANCEL or KILL can follow an
ordinary request before its reply arrives, using the next request ID and the
same epoch. Its own progress end is independent. The owner validates replies
in FIFO order and closes the binding if the earlier receipt cannot be observed. START, implicit-offset discovery, forget and other stops
remain serialized. A stop that might have been sent requires reconciliation
after loss. A queued call that expires before dispatch is safe to retry.
An unresponsive owner or blocked send can still delay acceptance. Never
infer completion from sending a stop or abandon accepted writes on timeout.
For an independent session, recover the exact anchor and observe native state
before repeating control. Native request-failure telemetry reports the actual
adapter (`port`, `socket` or `tls`), wire operation, lifetime, error stage and outcome;
it contains no payload, credential, endpoint or raw native error details.
Stale snapshots do not establish acceptance. Obsolete token-bearing state requests are explicitly
rejected; there is no dual wire contract. Final results remain immutable.
A validated Independent receipt or event is delivered at its original current
epoch before opening the next receive window. If that rearm fails, transport
loss follows as a separate ordered fact. Only still-pending requests fail;
completed results and immutable final evidence remain known while connection
freshness becomes stale.

## Native agent

From native/ build the needed artifacts with the toolchain pinned in rust-toolchain.

```text
cargo build --locked --release -p sub-native --bin subd
cargo build --locked --release -p sub-independent --bin subd_ind
cargo build --locked --release -p sub-agent --bin sub-agent
```

Use the installed development signing environment on Windows. Verify the
resulting executable hashes and signatures before staging. The last two
binaries from the Cargo target's release directory suffice on an agent host.
Use the .exe suffix on Windows. Keep subd local to the original VM. The
product compilers stage their own selected helper only. The service runs as
`sub-agent /secure/host.json` or `sub-agent.exe C:\secure\host.json`.
Use a dedicated service identity with exclusive access to its namespace,
audit directory, sibling lock and private key. Do not register its namespace
for local callers. Protect configuration and all pinned files from replacement
including by workloads. Admit only trusted executables and literal arguments.
The service is not a sandbox. Independent workloads require Independent placement.

Example JSON templates use lowercase hex SHA-256 placeholders and absolute paths.
Install an immutable profile, pin its exact file bytes, and replace the client
map key with SHA-256 of the allowed DER leaf certificate. Issue the server
certificate for the configured DNS host ID. Provide PEM chains, private key
and trusted client CA locally. Require mutually verified TLS 1.3 with ALPN
`sub-agent-control/2` on the control listener and `sub-agent-data/2` on the
separate data listener. Both numeric routes must be reachable and use the same
pinned server identity. Agent1 and SP2 are refused. Never send a private native
IPC credential to a client.

```json
{"executable":"/opt/worker","executable_sha256":"EXECUTABLE_HASH","cwd":"/srv/work",
 "env":[],"allowed_argv":[["--pipe"]],"containment":"root"}
```

```json
{"control_listen":"192.0.2.10:9443","data_listen":"192.0.2.10:9444",
 "data_endpoint":"tls://192.0.2.10:9444","host_id":"exec.example.org",
 "ca":"/secure/clients.pem","cert":"/secure/server.pem","key":"/secure/server.key",
 "direct_helpers":{"full":{"path":"/opt/subd","sha256":"DIRECT_HELPER_HASH"},
   "lean":{"path":"/opt/subd-lean","sha256":"LEAN_HELPER_HASH"}},
 "profiles":{"worker":{"path":"/secure/worker.json","sha256":"PROFILE_HASH"}},
 "clients":{"LEAF_HASH":{"principal":"operator","rights":["observe","launch","attach","takeover","control","reclaim","maintain"],
   "profiles":["worker"],"namespaces":["1234567890abcdef1234567890abcdef"]}},
 "namespaces":{"1234567890abcdef1234567890abcdef":{
   "dir":"/secure/1234567890abcdef1234567890abcdef","audit_dir":"/secure/audit",
   "guardian":{"path":"/opt/subd_ind","sha256":"GUARDIAN_HASH"},
   "principal":"operator","retired":false}}}
```

A profile's optional `stdin` field has exactly two values: `"pipe"` and
`"closed"`. Absence means pipe. A caller's requested mode must match the profile;
closed mode is never granted merely by passing `stdin: :closed`. Null, duplicate
and unknown policy values fail. Adding `"stdin":"closed"` changes the profile's
exact pinned digest. Deploy the matching pin on both sides. The client compares
the returned raw layout with its request before prepare; a legacy peer that
silently drops closed input is rejected. Prepare and START revalidate the same
bytes and authority. A detach does not close a pipe; a recovering controller
may still need it.

Remote Direct profiles additionally have a closed `direct` policy containing
`variant`, `lease_ms`, allowed `stdin`, `stdout`, `stderr` and `overflow` lists,
`max_output_bytes`, `max_retention_ms`, `allow_unlimited_workload`,
`allow_idle_timeout` and exact `cancel_plans`. An example policy is:

```json
{"variant":"full","lease_ms":5000,"stdin":["pipe","closed"],
 "stdout":["capture","discard"],"stderr":["capture","discard","merge"],
 "overflow":["block","drop_oldest","terminate"],"max_output_bytes":1048576,
 "max_retention_ms":5000,"allow_unlimited_workload":false,
 "allow_idle_timeout":false,"cancel_plans":[[["kill",0]]]}
```

This object is the value of the profile's `direct` field. `allow_bootstrap`
separately authorizes the optional opaque bootstrap. A lean profile admits only
closed stdin and discarded stdout/stderr. Deploy the independently verified
standalone `subd` selected by that profile; the agent does not contain the Direct
engine. The client route has exactly `address`, `port`, `data_address`,
`data_port`, `server_name`, `certfile`, `keyfile`, `cacertfile` and `profiles`.

Grant only required rights. Direct admission requires `direct`. Independent
attach needs observe and control, with launch
for a first claim or takeover for recovery. Use retired bindings for recovery
and maintenance completion. The agent generation charges at most 64 native
routes and 16 per authenticated principal, including live, retiring and unresolved
routes. Control and data each have a 64-connection ceiling and 16 ordinary
handshakes; control additionally reserves eight progress handshakes. TLS setup
uses one original five-second end. Buffer accounts are separate: 24 MiB ordinary
control, 32 MiB data and 8 MiB progress, at one conservative MiB per connection.
The byte ceiling can bind before the connection count. Filesystem/profile work
has 24 ordinary and eight reserved progress slots. Actual disposal releases a
charge; timeout, cancellation and a logical UNBIND acknowledgement do not.
These ceilings are independent of native namespace limits. On restart inspect
the original Independent guardian; Direct cannot reattach or relaunch to hide
the original result's uncertainty.


### Terminal observations and transport budgets

Local and agent inspection recheck the original principal, host, artifact
and profile. An authorized live or terminal row includes the portable v2
anchor and a separate lease duration. A missing row has neither. Deploy
matching controller and agent builds. The persisted v2 identity is unchanged.
Both prepare and attach requests carry an explicit `lease_ms` (null for retain).
The agent compares it with the validated start specification before reservation
and with the original record before connect or takeover. A mismatch must leave
the controller and epoch unchanged. Update both endpoints together. Older
request shapes are rejected.

An unlocked `settled` or `never_started` record has no attachment epoch or
claim. Match the full saved anchor and lease before retiring a consumer
intent. Require matching acquired scope for positive cleanup. A definitive
negative excludes START for the original reservation, even when its default
scope differs from the request. Absence alone cannot exclude delayed dispatch.
An unlocked prepared record remains unsettled.

Operator reclaim is a separate audited action. Retry that action with the
same operation ID and reason. A replay describes its original observation.
Check current capacity independently. Once a generation is retired, preserve
unresolved intents when original evidence is unavailable.

Agent management envelopes admit budgets of 1–60,000 ms. A relay is a separate
long-lived connection. Ordinary and stop descriptors have independent send
ends. Three exact correlation classes cover ordinary work, stop and protected
progress. Stop/PONG may complete before pending START, but neither substitutes
for its acquisition evidence. Every class keeps its own original end. During START
authorization one stop may queue under its own end; failed or expired
authorization never forwards an unauthorized START or skips its request ID.
Async management jobs retain admission through actual child exit or bounded
filesystem work completion, including after a caller stops waiting.

## Remote Direct qualification

The authored `integration/combined/test/foundation_remote_test.exs` histories
exercise the common Remote Direct lifecycle and Run collector, then withhold
the original controller's proof while a second remote process observes its
original native OS wait handle. The source-owned Q-07 producer selects those
histories through `scripts/foundation.exs`; its actual pinned host input and
profile requirements are documented in `scripts/foundation/README.md`.
The additional remote Independent agent-restart history remains required, so
the two Direct histories alone cannot satisfy Q-07. These new histories have
not yet executed on the required native hosts. See
[Direct custody](../apps/sub/guides/remote-agent.md#direct-custody) for rights and
the standalone-helper configuration.

## Single-custody agents

Run from native with the pinned toolchain. Deploy the resulting sub-agent binary from a separate target directory per role.

```sh
cargo build --locked --release -p sub-agent --no-default-features --features direct --target-dir target/direct-agent
cargo build --locked --release -p sub-agent --no-default-features --features independent --target-dir target/independent-agent
```

Direct-only requires an empty namespaces map and explicit namespace grants on the client. Independent-only requires subd_ind and rejects Direct. The default build accepts both modes with separate rights. Use the signed environment on Windows.

## Migration to one public application

Use `SubInd.Local.client()` from `apps/sub` and configure local installations under `:sub` (`:independent_namespaces`). The shared controller runs in `core/sub_ind_core`. Retain original immutable installation paths and digests for existing workloads. Use `SubIndRemote.client` for Independent and `SubRemote.client` for Direct with the same authenticated route options, setting `config :sub, native: :none` on remote-only controllers. Both Independent providers use the same `SubInd` workflow. No custody mode is inferred from credentials.

## Detached package result for full qualification

The full source gate consumes an actual completed DIST-C05 artifact-worker run:

```sh
mix qualify --package-artifacts ABS_CAPSULE/artifacts.json --package-results ABS_RESULTS/results.json
```

Prepare and export packages with the single `snakepit.packages` coordinator, run
all thirteen graphs in its source-inaccessible worker, then return the unchanged
capsule and results. The full Sub gate delegates read-only collection to that
coordinator and checks those results against the current complete sources. It
does not prepare and verify on one worker. `mix qualify --routine` remains the
local source/compiled regression subset and does not require that package report.

The hosted GitHub job runs routine checks for pushes, pull requests and manual
dispatch. A manual dispatch with `full: true` also selects the four self-hosted
runner labels `sub-foundation-linux-x86_64`, `sub-foundation-linux-aarch64`,
`sub-foundation-windows-x86_64` and `sub-foundation-windows-aarch64`. Each must
already provide the exact reviewed checkout and absolute environment paths
`SUB_QUALIFICATION_CHECKOUT`, `SUB_PACKAGE_ARTIFACTS`, `SUB_PACKAGE_RESULTS` and
`CARGO_TARGET_DIR`, along with approved tools, offline caches and the applicable
signing policy. The job runs the source-owned full command against those actual
inputs. It does not install a replacement or manufacture detached results.
The full source command remains one component of the complete Foundation
matrix and experiments; a successful workflow alone does not close that matrix.
