# Independent port-only consumer

This project depends on `apps/sub` without the deferred NIF companion or any
library test fixture. Build it with `SUB_NATIVE_MODE=source` on the native host.
Run `mix test` and assemble a production release with `MIX_ENV=prod mix release`.
The release carries its own native executable and needs neither Mix nor Rust at
runtime. `SubPortConsumer.release_smoke/0` exercises direct and recoverable I/O
inside the release.

## Two-VM recovery smoke

Use the release launcher with `eval SubPortConsumer.release_restart_start`,
then with `eval SubPortConsumer.release_restart_resume` in a new VM. Set
`SUB_CONSUMER_RESTART_DIR` to a new, absent absolute local state directory under
an appropriate private parent. The first invocation starts a recoverable `sort`
process, writes one line and emits a `SUB_RESTART` line with the native identity,
PID and attachment epoch. Let the first invocation exit normally without
killing or detaching the workload. For the second invocation set:

- `SUB_CONSUMER_RESTART_DIR` to the same directory;
- `SUB_CONSUMER_RECOVERY_DIR` to the same directory (runtime configuration);
- `SUB_CONSUMER_RESTART_EXPECTED` to the text after `SUB_RESTART `.

The second VM waits for automatic non-takeover recovery, checks the same root
and incarnation with one new attachment epoch, and then completes the exchange.
It acknowledges output, forgets the verified terminal result and removes the
empty test namespace. The first VM's marker is test evidence only: the native
store supplies the actual recovery identity. No application-side journal is
used. A three-minute workload deadline limits abandoned test processes; on
failure preserve uncertain native records. Use only a new dedicated namespace.

The release entrypoints also emit `SUB_CONSUMER_VM` with the controller's OS
PID, distinct from the workload PID. External acceptance runners should record
stdout and stderr in files, wait for the controller to exit with a finite
process-level deadline, and check its exit status before launching the next
VM. Waiting for the whole process tree or for inherited output pipes to close
is not a valid controller-exit check: the recoverable subprocess is expected
to survive. A controller timeout is a failed test, not successful recovery.

The smoke uses the regular platform sort executable and does not depend on a
shell, a native test fixture, privileged containment or a signed distribution.
