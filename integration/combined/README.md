# Combined consumer and authenticated host witnesses

This test project exercises the four modes of `:sub` in one VM. Full qualification also builds separate local and remote-only releases from the checkout and the source archive. The live two-host checks below require explicit host setup.

`test/application_channel_test.exs` adds a bounded application TCP fixture on
loopback. It must observe stdin EOF before publishing readiness. Direct and
local Independent run it with all streams discarded or captured diagnostics.
The test rejects a wrong application token, drops and recovers Independent
control while the same application socket remains useful, and closes the
application socket while custody remains live. This small fixture is a test
application, not a new Sub wire protocol or authentication service.

## Separate authenticated agent qualification

Provision the execution-host agent, signed or otherwise verified helpers,
private namespace and approved profile files first. Keep disposable namespaces
and credentials outside the repository.

For a fresh test namespace, initialize its generation on the execution host
with the pinned `subd_ind independent-generation DIR NAMESPACE_HEX` before
running inventory or inspection. Check the returned artifact and namespace.
The generation operation is for disposable setup here. Never use it to probe
an existing deployment. Include `SystemRoot` in the Windows application
profile environment for the loopback socket fixture.

The fixture uses `exec.test` as the agent host ID. The controller credential
directory must contain
`peer.pem` (trusted CA), `client.pem`, `client.key`, and a separately unauthorized
`other.pem` / `other.key` pair. Profile digests are the lowercase SHA-256 of the
exact approved bytes. Configure the agent principal and namespace authorization
as described in [the agent guide](../../apps/sub/guides/remote-agent.md).
All endpoints must be explicitly permitted by the deployment; the fixture
does not create a tunnel or change firewall policy.

Run from `integration/combined` in the test environment after its dependencies
and native fixtures are prepared. A launcher must retain stdin and stdout for
the causal handshakes below:

```sh
MIX_ENV=test mix run test_fixtures/agent.exs CREDENTIAL_DIR AGENT_ADDRESS AGENT_PORT DATA_ADDRESS DATA_PORT SERVER_NAME NAMESPACE_HEX WORKER_PROFILE_SHA256 root EXECUTION_HOST_MARKER
```

Use `strong` in place of `root` for a Windows execution host. The approved
`worker` profile selects the existing startup fixture, permits its `echo` and
`flood` arguments and supplies `SUB_STARTUP_TOKEN` in its explicit environment.
Omitting the profile's stdin field preserves the pipe default. The launcher
must respond to `retire` only after the exact native lifetime lock is vacant,
and to `restart PID` only after restarting the agent while preserving the
original guardian, namespace and pinned installation. Respond with `continue`.
The fixture checks profile and principal refusal, lost prepare/START/attach
responses, late write evidence, agent restart, same-root takeover, output,
cleanup and lease expiry. `SlowAttachWitness` also holds a real TLS handshake
at ClientHello, distinguishes stop admission from transmission, observes caller
expiry and death, and releases the peer before checking both local actor exits
and the unchanged prepared native record.

For approved closed input and a hybrid application channel, provision two
profiles named `closed-worker` and `pipe-worker` with otherwise matching
executable, arguments, environment and containment. The former explicitly
sets `"stdin":"closed"`; the latter omits stdin or sets `"pipe"`. Both must
authorize the separate `direct` right and permit `run-eof` as well as the fixture arguments `application MARKER TOKEN`. Run:

```sh
MIX_ENV=test mix run test_fixtures/agent.exs closed CREDENTIAL_DIR AGENT_ADDRESS AGENT_PORT DATA_ADDRESS DATA_PORT SERVER_NAME NAMESPACE_HEX CLOSED_PROFILE_SHA256 PIPE_PROFILE_SHA256 root EXECUTION_HOST_MARKER APPLICATION_TOKEN
```

The closed witness first proves the pipe profile refuses the request and that
tampering with the planned stdin bytes cannot reserve work. It saves the
original recovery anchor and raw launch bytes privately before preparation.
When it emits `application-endpoint MARKER`, read the atomically published
marker on the execution host. Supply one JSON line with the application's
explicitly reachable endpoint, for example `{"address":"127.0.0.1","port":12345}`
for a permitted same-host run. The fixture binds loopback on the execution
host; a cross-host run needs an independently provisioned permitted forwarding
route. This is separate from the authenticated agent endpoint. Preserve the
actual route in the qualification evidence.

The witness validates EOF, wrong-token refusal, application traffic across
control detach and takeover, stale-epoch refusal, continued custody after an
application disconnect, final diagnostics and confirmed cleanup. Run both
host directions where required. A local TLS or forwarded application result
does not by itself establish direct cross-host reachability. Preserve original
records and logs on failure; never rerun an uncertain START with new identity.

The agent fixture uses the two physically separate agent2 TLS roles. Pass
numeric control/data addresses and the independent certificate identity. Its
closed Direct profile must grant the selected closed/discarded layout through
an explicit `direct` policy and use a configured verified standalone `subd`.
The fixture invokes the common spawn/wait/forget facade; it has no hidden
64 KiB legacy collector. The package Run witness instead requires an approved
pipe/capture profile and explicit collector bounds.
