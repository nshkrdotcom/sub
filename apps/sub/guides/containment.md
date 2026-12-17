# Containment

The containment request describes the process scope that Sub should manage,
not a security sandbox for hostile programs. Use the requested mechanism only
when the runtime and operating-system configuration support it.

| Request | Linux | Windows |
| --- | --- | --- |
| `:root` | Root process identity | Root process handle |
| `:group` (default) | Isolated process group | Job Object; may report `:strong` |
| `:strong` | Delegated cgroup v2 | Non-breakaway Job Object |

Probe `Sub.capabilities/0`, and use
`required_capabilities: [containment_actual: :strong]` when a weaker actual
mechanism is not acceptable. A request that cannot be honored must fail before
executing the workload. On Linux, a delegated cgroup needs an appropriate
writable subtree and enabled controllers; a process group does not contain
processes that deliberately escape it. On Windows the enclosing job or service
may constrain the actual launch. Check the negotiated capabilities in status.

`limits: %{memory_bytes: n, cpu_seconds: n, pids: n}` specifies OS-backed limits.
Linux ordinary containment uses per-process limits for memory and CPU; the
process-count limit requires a delegated cgroup. Windows uses Job Object limits.
Read accounting samples with `Sub.stats/1`; fields and units are platform
specific. Limits do not represent guarantees about all system resource use.

The final result distinguishes root exit from confirmed cleanup of the requested
scope and output completeness. Do not infer descendant cleanup from a root exit
code or an unavailable guardian. Use trusted workloads for initial local
integration; qualify specialized containment, service configurations and
credential transitions on the intended host before relying on them in production.
