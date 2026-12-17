# Native ownership and maintenance

## Native helper transport

On Windows, framed BEAM ports use actual stdout pipe EOF rather than the
process-exit event to detect a closed native connection. OTP may deliver that
exit event before the last pending stdout read. Workload exit codes still come
from the native lifecycle protocol, never from the port process itself.

For one-line version, capability and process-identity queries, the native
helper supports `--await-receipt`: it flushes its response and waits for a
single-byte receipt before exiting. The client checks both the complete line
and the actual exit status, under a fixed deadline. The normal CLI remains
unchanged. This avoids timing-dependent probe failures without retrying failed
commands or using delays to guess when output was delivered.

## Ownership

The `subd` executable has direct, guardian, bridge, retained-reader and short-lived
administrative roles. Direct and detached owners share the same native lifecycle
reactor. The bridge relays bounded frames; it cannot launch a replacement workload.
The BEAM actor owns client-side request correlation, owner monitoring and bounded
notifications, not process containment or a durable session database. The native
storage worker serializes manifest publication and retained-stream operations.

Linux creates a process group (or controlling PTY) before exec and pins process
identity. A delegated cgroup path uses descriptor-relative control files, verifies
membership before exec, and has a separate custodian. The custodian watches the
original guardian using its creation identity and pidfd, and retains the leaf's
control descriptors after validating its identity. Normal strong cleanup is not
confirmed until the custodian has independently observed an empty leaf, removed
it and exited successfully. Loss of the custodian triggers immediate containment
cancellation and an unconfirmed cleanup result. A parent-death guard prevents a
child stranded during launch from proceeding after guardian loss; it is not a
tree cleanup guarantee. Qualification requires a writable delegated cgroup v2
root with the requested controllers enabled; ordinary process-group tests do not
establish strong containment correctness.
Windows uses direct Win32 creation because suspended-create/assign/resume leaves a
creator-death window outside the job; creation-time job-list and handle-list
attributes remove that ordinary gap. The job owner retains the original root
handle. ConPTY is created using the same startup attribute path. OS-internal
rollback, nested jobs, inherited descriptors, terminal closure and process-group
observability require external native qualification, not just successful builds.

## Native records

Recoverable sessions use an exclusive session lifetime lock, a short namespace
admission lock, bounded metadata and segment files. The write-before-publish rule
for START, and publish-before-trim rule for ACK, are correctness barriers. A
retained result is immutable after final publication. Do not edit native records
from Elixir or promote an abandoned temporary file. Inspect unknown/corrupt records
without guessing a PID, automatically respawning or deleting evidence. Reconcile
using the same protected namespace and original incarnation. Native locks, not a
heartbeat or a PID's apparent presence, establish local writer ownership.

Live inspection uses a one-shot authenticated observer exchange. It does not
allocate a controller epoch, reset output delivery credit, detach another
client or accept subsequent commands. The existing version-one controller
proof and transcript remain unchanged. Observer authentication uses the same
transcript with the separate `SP1/observer` HMAC domain and forbids takeover;
its single `SNAPSHOT_REPLY` has epoch zero. An authenticated snapshot or a
validated locked manifest, never a cached attachment flag, supplies recovery
evidence. Failed observation remains uncertainty, not proof of workload loss.

An accepted launch with a failed running publication reports `outcome_unknown`.
The guardian retains process authority and retries the original running receipt
with bounded backoff, without re-executing START or cancelling solely because
publication failed. Live status exposes `durability_pending?`; a recovery
report can identify pending persistence without interpreting it as process loss.
A prepared guardian with no accepted START publishes a definitive no-start
record after authenticated controller disconnect or a 60-second prepare limit.

New recoverable records carry native boot evidence when available: the Linux
kernel boot UUID or the Windows process telemetry `BootId` ([query API](https://learn.microsoft.com/en-us/windows/win32/api/winternl/nf-winternl-ntqueryinformationprocess),
[structure](https://learn.microsoft.com/en-us/windows/win32/devnotes/process_telemetry_id_information_type)).
Only a validated, unlocked nonterminal record with positively differing boot
evidence receives the `host_restarted` reason. Missing legacy boot evidence or
an unavailable provider does not establish a restart. This reason does not
prove descendant cleanup, authorize deletion, or trigger a new launch.

IPC handshakes and complete frames have finite deadlines. An otherwise idle
live controller is not automatically displaced; explicit takeover invalidates
its epoch and wakes its connection worker. A retained reader releases its
session lock after 30 seconds without a valid request. Readers can reconnect
and replay according to the persisted cursor; writes are not automatically
reissued.

The guardian sends lifecycle events independently of client requests. The
attachment owns one unacknowledged event and one coalesced pending transition.
The client acknowledges the native sequence separately from each subscriber's
acknowledgment. Subscribers receive snapshots and lifecycle transitions, not raw
output. The bridge re-resolves the same incarnation if final publication races its live
endpoint connection; only failed attachment handshakes can be retried.
Final results remain available through status or the retained reader even
if the guardian exits before sending its last notification. Cancellation snapshots
include stage delivery outcomes, including unsupported or failed native signals.

Use `mix sub.doctor` to probe installed capabilities and `mix sub.recover --report
--state-dir PATH` for read-only recovery evidence. Native inspection uses bounded, key-ordered pages;
unknown names and deletion remnants are represented by opaque keys. A report
spans multiple observations rather than an atomic namespace snapshot. See the
package recovery guide for capacity agreement and terminal retention settings.
Avoid performing administrative mutations
against a live controller. Preserve versioned native executables and compatible
state readers across upgrades, and stop or drain sessions before deleting an old
release. Do not treat an incompatible record as permission to re-execute commands.

## Build and packaging

From `apps/sub` run `mix sub.prereqs`, `mix deps.get`, `mix test`. The ordinary test
entrypoint is fail closed. Native source build compiles the current executable and
fixture; tests use the exact fixture installed into the application build priv.
Each supported target needs real local tests. From `native`, use Cargo's formatter,
Clippy and locked workspace tests. The independent `integration/port_only` project
uses the base as a path dependency with `SUB_NATIVE_MODE=source` for checkout tests.

For initial local integration, the independent consumer can be built and tested
without signing or publishing a package. Compile it with `SUB_NATIVE_MODE=source`,
then assemble its production OTP release and execute `SubPortConsumer.release_smoke`
through the release launcher from outside the checkout. This checks direct and
recoverable execution, terminal replay, explicit forgetting and the release-local
native installation. It does not establish the signed or compiler-free distribution
contract. On an existing developer checkout, `MIX_DEPS_PATH` can select the already
fetched base dependency sources; the consumer's own lock and build directory
remain independent. Do not re-resolve dependencies just to run this check.

Local Windows development signing is opt-in and documented in
[Windows native development signing](windows-signing.md). The development
compiler wrapper signs only emitted PE files before Cargo uses them. Mix verifies
these signatures before reading the final bytes, installs by exact SHA-256 and
checks the installed file before publishing the local manifest. Signed caches
are separate from unsigned caches and identified by certificate, compiler and
signing-tool sources. Do not mutate an installed guardian or its recovery pin.
Neither the personal development signer nor its narrow local trust exception is
accepted as release qualification. Local signing remains a build concern, never
a runtime concern.

**Future public publication gate:** the protected release workflow is the
reserved place for trusted, timestamped distribution signing and final-byte
provenance. Configure its release signing identity and approved provider when
preparing the first public release, complete qualification, and explicitly
authorize publication of the corresponding GitHub assets and Hex archive. The
current workflow stages qualified artifacts but does not publish them. Release
manifest/staging commands reject an active personal signing session. No personal
certificate, development wrapper or signing cache belongs in the package.

The release pipeline consumes actual target-built and signed assets. Manifest
identity includes package version, source commit, protocol major, target, exact
size and SHA-256; a qualified release must be backed by target conformance evidence.
Do not publish a placeholder manifest. Dispatch `release.yml` on the qualified
`v<package-version>` tag. Its protected signing environment requires a trusted
Windows code-signing certificate (`SUB_WINDOWS_SIGNING_PFX` and
`SUB_WINDOWS_SIGNING_PASSWORD`); missing credentials or invalid signature and
timestamp stop staging. The workflow signs provenance for the exact final bytes
and verifies source-bound attestations before manifest generation. No repository
or Hex publication is performed by the staging workflow.

`mix sub.manifest --assets DIR --output FILE --tag TAG` records the real sizes,
digests, release URLs and checked-out commit of the two qualified binaries.
`mix sub.stage --output DIR --manifest FILE --assets DIR` stages only executable
source crates, the selectively staged resolved lockfile, package docs and verified assets.
Use `--no-bundle` when a real Hex size check requires distribution by manifest and
cache instead. The workflow builds and inspects the actual Hex archive, produces
an SPDX SBOM, and tests its extracted contents in an independent consumer on both
native targets in source and precompiled modes, including an offline bundled
installation and `mix release` execution. Review SBOM completeness and third-party
licenses before publication. The base package must never include NIF code, test
fixtures, companion or integration projects.

An initial source tree needs genuine Cargo and Mix lockfile generation; commit them
before qualification. Never claim format, lint, test, platform or distribution
success without actual results. Maintain separate build output and state directories
on each native filesystem. Release only after both native CI targets, crash and
containment checks, and clean consumer tests are successful.

## Runtime measurement workload

Run the standalone measurement workload after the ordinary native test build,
from `apps/sub`, using `MIX_ENV=test mix run --no-compile scripts/profile.exs
--iterations 4 --bytes 262144`. On Windows set `MIX_ENV` only for that invocation.
The workload emits newline-delimited JSON to standard output: environment and
exact build identity, individual direct/recoverable samples, separate write
acceptance/completion observations, first observed byte after input submission,
per-stream read/ACK rates, live and final native statistics, live reconnect and
replay, retained-reader attachment, cancellation under saturated output, batch
percentiles and BEAM resource/scheduler/mailbox counters. The echo fixtures check
independent output hashes and monotonic cursors, and terminal cleanup must
release the native namespace charges. The first-byte measurement includes the
first write completion observation; it is not an isolated kernel latency.

Before the timed echo batches, the workload runs a capacity scenario in each
lifetime. It holds 31 real live workloads, races two independently identified
callers for the last reservation, checks all 32 exact live roots, and verifies
that an extra admission is rejected. Only explicitly safe bootstrap contention
is retried, with the same session ID and a shared deadline. Finalizing one root
with unacknowledged output must still prevent another full reservation; after
ACK of both streams, a new root must be admitted without forgetting the
terminal result. The remaining 31 roots must still exchange correct output.
Recovery accounting and process quiescence are checked after cleanup. The
2 GiB boundary is a logical reservation, not an attempt to allocate 2 GiB of
actual payload. This scenario runs once per invocation, not per soak batch.

A finalized direct session reports remaining retained bytes with a successful
native ACK, allowing its local admission charge to shrink before the caller
receives success. An older helper without that observation remains conservative.
A successful forget also retires an inactive direct admission slot before returning; active or uncertain sessions cannot use this release path.
The direct memory ring releases empty allocations and compacts excess capacity
on trimming; allocator and OS resident memory need not immediately fall by the
same amount.

The small default batch is a correctness-checked baseline, not a latency SLO,
resource-leak certification or soak result. A longer run accepts `--seconds`
(up to 259200) and repeats finite batches until the monotonic duration has
elapsed, recording raw results and bounded per-batch percentile summaries.
Redirect output to a native local file outside the checkout for long runs.
Measure on the intended deployment filesystem and hardware, retain raw data,
and review quiescent counters and native OS process/handle/thread observations
before qualifying memory budgets, tail latencies or soak duration. The workload
uses no fixed-delay readiness assumptions and never removes unresolved native
recovery evidence.


The native fixture sampler reports resident bytes and thread counts for the
BEAM and visible live processes whose executable paths match the installed
helper or workload fixture. Linux additionally reports open file descriptor
counts; Windows reports process handle counts. Individual unavailable counters
are null. The workload requires a valid BEAM observation, records the exact
live echo workload, and waits for the matching helper and fixture processes to
exit after each batch. The census excludes the sampler itself and never emits
command lines, environment variables or executable paths. Run without other
workloads using the same exact executable paths. This is a bounded local
observation, not a system-wide leak detector: inaccessible processes, renamed
images and other executable builds are outside its visibility.

## Native crash tests

The native reactor/storage test executable exercises separate-process guardian
termination at five controlled boundaries: before starting publication, after
starting publication, after root creation, after running publication and after
final publication. The private gate and workload witness are compiled only in
the test executable. The parent kills its exact child process while the gate
is held and checks the unchanged durable record, refusal of duplicate session
creation, conservative recovery classification, exact root termination when
applicable and retained output for a confirmed final record. Unresolved records
cannot be forgotten through the native store. These tests do not exercise the
wire handshake, power failure, host reboot, the platform-internal creation or
resume window, or every descendant containment condition.

The platform test executable separately terminates a real creator process at
actual native launch gates. Linux covers the fork child before the parent-death
guard and immediately before exec after guard/parent validation. For the first
case, the parent test releases the blocked child only after creator death, so
it must reject authorization through the actual parent identity check rather
than a closed pipe. Windows covers the boundary before process creation, after
atomic suspended creation in the job, before resume, and after resume. The
parent pins the exact child identity and observes its death; a separately
written witness proves whether user code entered execution. These gates are
compiled exclusively in the platform test binary. The tests cover ordinary
headless group/job launches; they do not qualify all delegated cgroup,
credential-transition, service, nested-job or descendant escape conditions.
