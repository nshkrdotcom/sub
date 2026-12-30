# SubCore

[Direct](https://github.com/nshkrdotcom/sub/blob/main/apps/sub/README.md) and [Independent](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/README.md)
share SubCore’s frame codec, request limits, delivery rules and session
transitions. Applications use the product that owns their workload.

The pure exchange computes state and effects from explicit inputs. The
session interpreter handles timers, monitors and lazy reads. Each product
supplies its own read and ACK operations and retains control of its lifetime.

SubCore supplies shared contracts for all four execution modes. It has no application callback, native
compiler, Cargo source or executable requirement. `sub_host` owns the local
Host boundary and `sub_agent` owns remote TLS and authenticated exchange. The Context module owns
request randomness separately from pure frame decisions. ETS, clocks and
monitors remain explicit coordination effects.

Build the workspace from one reviewed revision. To check the shared contracts here,
run `mix deps.get --check-locked` and `mix test --warnings-as-errors`.
See [protocol and evidence](https://github.com/nshkrdotcom/sub/blob/main/docs/foundation.md#protocol-and-evidence)
for the native boundary.

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
