# SubCore

[Direct](../../apps/sub/README.md) and [Independent](../../apps/sub_ind/README.md)
share SubCore’s frame codec, request limits, delivery rules and session
transitions. Applications use the product that owns their workload.

The pure exchange computes state and effects from explicit inputs. The
session interpreter handles timers, monitors and lazy reads. Each product
supplies its own read and ACK operations and retains control of its lifetime.

SubCore is the canonical dependency of Direct, the Independent controller and
its optional local provider. It has no application callback, native compiler,
Cargo source or executable requirement. `SubCore.Host` contains dormant
artifact verification and native command helpers used only by native products;
the remote controller does not import that boundary. `SubCore.Context` owns
request randomness separately from pure frame decisions. ETS, clocks and
monitors remain explicit coordination effects.

Build the four workspace products from the same reviewed revision, or use
their detached versioned dependencies. To check the shared contracts here,
run `mix deps.get --check-locked` and `mix test --warnings-as-errors`.
See [protocol and evidence](../../docs/foundation.md#protocol-and-evidence)
for the native boundary.
