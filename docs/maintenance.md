# Native ownership and maintenance

## Ownership

The `subd` executable has direct, guardian, bridge, retained-reader and short-lived
administrative roles. Direct and detached owners share the same native lifecycle
reactor. The bridge relays bounded frames; it cannot launch a replacement workload.
The BEAM actor owns client-side request correlation, owner monitoring and bounded
notifications, not process containment or a durable session database. The native
storage worker serializes manifest publication and retained-stream operations.

Linux creates a process group (or controlling PTY) before exec and pins process
identity. A delegated cgroup path uses cgroup membership and a separate custodian.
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

Use `mix sub.doctor` to probe installed capabilities and `mix sub.recover --report
--state-dir PATH` for recovery evidence. Avoid performing administrative mutations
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

The release pipeline consumes actual target-built and signed assets. Manifest
identity includes package version, source commit, protocol major, target, exact
size and SHA-256; a qualified release must be backed by target conformance evidence.
Do not publish a placeholder manifest. Generate a dependency SBOM and review
third-party licenses before publication. `mix sub.stage --output DIR --manifest FILE
--assets DIR` stages only executable source crates, the regenerated real lockfile,
package docs and verified assets. Then run `mix hex.build` in the staged directory,
inspect the archive, and test it as a fresh dependency (precompiled without Rust,
explicit source mode, offline cache, and actual release runtime). The base package
must never include NIF code, test fixtures, companion or integration projects.

An initial source tree needs genuine Cargo and Mix lockfile generation; commit them
before qualification. Never claim format, lint, test, platform or distribution
success without actual results. Maintain separate build output and state directories
on each native filesystem. Release only after both native CI targets, crash and
containment checks, and clean consumer tests are successful.
