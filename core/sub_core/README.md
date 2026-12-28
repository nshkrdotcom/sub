# SubCore

[Direct](../../apps/sub/README.md) and [Independent](../../apps/sub_ind/README.md)
share SubCore’s frame codec, request limits, delivery rules and session
transitions. Applications use the product that owns their workload.

The pure exchange computes state and effects from explicit inputs. The
session interpreter handles timers, monitors and lazy reads. Each product
supplies its own read and ACK operations and retains control of its lifetime.

Build all three directories from the same revision. SubCore has no application
callback or native compilation step. To check the shared contracts here, run
`mix deps.get --only test` and `mix test --warnings-as-errors`.
See [protocol and evidence](../../docs/foundation.md#protocol-and-evidence)
for the native boundary.
