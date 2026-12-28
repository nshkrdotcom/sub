> This research proposal explores which claims need a model, a fault injection or a real host.
> For the implemented contracts, see [the architecture guide](../foundation.md). Formal verification remains future work.


# Verifying Sub

### A layered proof, model-checking, and adversarial testing program for the Rust owner, Elixir client, and actual operating-system machinery

**Technical strategy — December 2026**
**Status:** recommended verification architecture and qualification plan; no proof, harness, benchmark or platform run is asserted to have passed.

## Executive decision

Sub is particularly well suited to a combination of mathematical proof and executable adversarial testing because its proposed architecture concentrates irreversible decisions in two deterministic functional cores, while leaving a deliberately explicit boundary to the operating system. The strongest program is not one grand proof of the whole system. It is a chain of specific, inspectable assurance claims at the boundaries where the system could otherwise lie about what it knows or has done.

I would select the following **primary stack**, in this order:

| Layer | Primary method | Why this is worth doing |
|---|---|---|
| Human-reviewed semantics | L1–L9, A1–A7, one small executable specification | Prevents proof of the wrong contract |
| Unbounded mathematical safety | Lean 4, inductive invariants and refinement | Theorems about arbitrary legal traces, not only selected inputs |
| Interleavings, crashes and progress | TLA+ / TLC on a deliberately small composition model | Finds counterexamples in attachment, commit, timeout and scheduling interactions |
| Rust implementation link | Charon + Aeneas via direct integration or hax's Lean backend; qualify a small slice first | Prove properties of a model extracted from actual Rust rather than a hand-translated lookalike |
| Rust bit-level checks | Kani on selected arithmetic and transition guards | Strong evidence for fixed-width boundaries, panics and bounded data structure properties |
| Both pure implementations | Proptest, StreamData and shared executable trace corpus | Shrinking, conformance, meaningful regression evidence |
| Composed cores and drivers | Deterministic schedule/fault simulation using the real reducers | Explores timing and fault combinations without flaky sleeps or a full OS per trace |
| Runtime and parsers | Coverage-guided fuzzing, selected concurrency checking, mutation testing, Miri where supported | Finds bugs that live outside the abstract model |
| Physical system | Crash-cut tests and externally witnessed Linux/Windows qualification | Establishes assumptions about custody, storage, handles, and real process failure |

Only the first three are canonical specification/proof infrastructure; even there, the temporal model should be a small projection, not another full implementation. Kani and extraction are selective. The production dependency-free Rust core should remain dependency-free. All extra tools belong in verification or test-only environments.

**Main recommendation:** start with L2 (single acquisition) and L8 (debt conservation) as a vertical proof slice crossing the owner, catalog, client observation and actual OS launch boundary. Then expand only where the assurance return is high. Do not spend months formalizing the existing filesystem inventory machinery if it is about to be deleted.

---

## 1. Basis, claims and scope

Source: `sub(20261221-011028).zip`, working tree at base commit `72b0744d21cc94948644c1f50033c9f2b535dcb0`. The target is the proposed complete Rust transition authority and Elixir observation/coordination reducer, transactional Independent catalog and exact VM-lifetime obligation ledger. The final storage engine remains open. Refer to [Core Laws](Sub_Core_Laws.md) for the normative proposed laws and to [Theory of Effectful Authority](Sub_Theory_of_Effectful_Authority.md) for formal foundations.

The uploaded `native/Cargo.toml` requires Rust 1.98 and uses Tokio, Serde, `bytes`, `sha2`, `rustix`/`libc` on Linux and `windows-spawn`/`windows-sys` on Windows. `.tool-versions` pins OTP 29.1.2 and Elixir 1.20.5-otp-29. Those versions matter: proof extraction tools often require their own pinned rustc internals, and instrumentation-based BEAM tools may lag new OTP releases. I have checked upstream tool documentation as of this study, but have not compiled or qualified any against Sub's pinned toolchains. Do not treat support for Rust or Erlang generally as demonstrated compatibility with this repository.

The following existing assets should be leveraged rather than replaced wholesale:

| Current asset | What it establishes or exercises |
|---|---|
| `native/core/src/{owner,lifecycle,input,retention}.rs`, `native/core/src/lib.rs` | Small, dependency-free native policy modules; a `no_std` boundary |
| `core/sub_core/lib/sub_core/exchange.ex::step/3`, `core/sub_core/lib/sub_core/{observation,delivery}.ex`, `apps/sub/lib/sub/core/admission.ex` | Pure client coordination and validation; facts injected from shell |
| `apps/sub/test/core/purity_test.exs` | Existing Elixir core-purity check |
| `native/tests/contracts/frames.json`, `native/tests/contracts.rs`, `core/sub_core/test/protocol_test.exs` | Shared wire-contract evidence |
| `native/tests/retention.rs` | Native retention boundary, page/ACK tests, and flat-byte oracle |
| `native/independent/src/startup/tests.rs`, `native/independent/src/bootstrap/tests.rs` | Native lifecycle, uncertainty, admission and persistence interruption scenarios |
| `apps/sub/test/conformance/*`, `integration/combined/test_fixtures/mutation_recovery.exs` | Real client transport, cross-VM recovery, actor failure, startup and custody |
| `native/tests/custody/{main,linux,windows}.rs`, `native/examples/startup_fixture.rs` | Native physical-process witnesses |
| `.github/workflows/native-port.yml`, `integration/port_only/qualify.exs` | Linux/Windows test and assembled standalone consumer qualification |

The current CI explicitly sets `SUB_TEST_PLACEMENT_POLICY=allow-restricted` on hosted Windows and `require-independent` on Linux. A green Windows CI result under restricted placement is not full Independent qualification. Preserve this distinction in any verification report.

### 1.1 Use a vocabulary of evidence

| Label | Claim actually supported |
|---|---|
| **Model proved** | A theorem is checked for the stated mathematical semantics and assumptions, potentially all trace lengths |
| **Implementation refinement proved** | A stated implementation representation/translation is proved to implement part of that model under documented assumptions |
| **Bounded exhaustive check** | Every state/execution in the explicitly stated finite model or unwinding scope was checked |
| **Generated conformance passed** | The tested real implementation matched the oracle on sampled or enumerated traces |
| **Platform witnessed** | A specified real binary, OS, configuration and fault schedule produced independent evidence |
| **Assumption / open** | Necessary premise not yet established, or verification tool could not complete |

A model proof is not a source proof. A source proof is not automatically a binary proof. A platform run is not an exhaustive theorem. Reporting those labels is part of engineering quality.

```mermaid
flowchart TB
    L[Human-approved laws and assumptions] --> S[Executable abstract semantics]
    S --> P[Lean induction and refinement]
    S --> T[TLA+ composition model and counterexamples]
    S --> V[Canonical trace vectors]
    P --> X[Rust extracted-function refinement]
    T --> V
    V --> R[Real Rust reducer]
    V --> E[Real Elixir reducer]
    R --> J[Composed deterministic simulation]
    E --> J
    J --> A[Adapter contracts and fault injection]
    A --> K[Real Linux and Windows witnesses]
    X --> K
```

## 2. Foundation: one semantics, not five reference implementations

### 2.1 Canonical specification structure

Create a verification package outside the production runtime (names below are proposed):

```text
verification/
  README.md                  # claims, versions, limits, how to reproduce
  lean/
    SubSpec/Types.lean        # exact IDs, commands, observations, effect outcomes
    SubSpec/Owner.lean        # semantic state and executable step
    SubSpec/Client.lean       # local coordination and observation relation
    SubSpec/Admission.lean    # durable and VM-local obligation semantics
    SubSpec/Laws.lean        # L1-L8 statements and proof decomposition
    SubSpec/Refinement.lean  # representation/trace relations
    SubSpec/Trace.lean       # executable test oracle and serialization boundary
  temporal/
    Sub.tla                 # reduced composition; no byte buffers or OS details
    Sub.cfg                 # explicit finite configurations
  traces/
    schema.md               # semantic trace protocol; separate from SP1 wire
    corpus/                 # small minimized regressions; no huge generated dump
  qualification/
    claims.md               # law-to-evidence ledger, real platform results
```

These are conceptual boundaries, not instructions to create a directory for every theorem. Start with a handful of modules and split only when the proof/readability benefit is clear. No production dependency on Lean, a model checker or a verification service.

The abstract semantics should have two different transition functions, not a Rust state machine copied into Elixir. Owner semantics defines authorized facts and effects. Client semantics defines local calls, scheduling, terminal caller replies, connection identity and justified owner observations. A relation between them is checked, rather than equality of fields. Both use a common typed semantic vocabulary.

Choose mathematical natural numbers, finite maps and abstract byte strings for the first proof. Prove a separate representation relation for machine integers, bounded maps and paged buffers. For a packet's exact raw-byte commitment, the abstract model must represent the raw bytes as well as the normalized semantic specification. Don't erase a property through abstraction and then congratulate the model for satisfying it.

### 2.2 Keep environment assumptions honest

The owner receives a fact such as `Acquired(handle-id)` or `ScopeEmpty(scope-id)`. The model is entitled to assume the qualified adapter supplied a sound fact; it is not entitled to assume every START succeeds, every signal cleans up, every commit returns definitively, or every accepted operation replies before timeout. Each assumption A1–A7 from the lawbook must map to an evidence source. The proof must include explicit adverse inputs at all boundaries where they are legal.

| Assumption | Qualification or proof obligation |
|---|---|
| A1: exact identity, trusted principal | Authentication transcript tests, stale/reused ID rejection, OS handle and private namespace witnesses |
| A2: authorized effect entry and correlation | Permit consumption proofs, fake-driver and actual-driver conformance, duplicate/late completion tests |
| A3: transactions and persistence | Competing native processes, ambiguous commit, crash/reopen and physical-resource bounds |
| A4: sound OS observations | Actual root/scope/handle witnesses, failure before and after OS creation, platform-specific containment |
| A5: transport integrity and hostile malformed bytes | Raw wire fuzzing, typed message conformance, stale/duplicate/wrong correlation tests |
| A6: time and bounds | Checked arithmetic, logical-clock tests, allocation/queue measurements and adapter bounds |
| A7: conditional progress | Explicit fairness and response hypotheses in the temporal model, blocked-output and contention integration witnesses |

A3 cannot imply atomicity between database commit and process creation. A4 cannot be proved by treating the callback that asserts cleanup as its own independent witness. A7 is not a premise for safety.

## 3. Prove the laws in Lean 4

[Lean 4](https://lean-lang.org/) is my preferred common proof language. Its dependent type theory can express typed identities, inductive trace semantics and invariants directly. Tactics construct proof terms that the kernel checks; this allows automation without trusting every tactic as an oracle. See the [Lean language reference](https://lean-lang.org/doc/reference/latest/) and [Theorem Proving in Lean 4](https://lean-lang.org/theorem_proving_in_lean4/).

### 3.1 Use induction, not an oversized proof architecture

For an executable transition function, define reachability by initial state and successive legal inputs. Strengthen the desired theorem until the state invariant can be proved locally. The standard induction is simple:

```lean
-- Schematic theorem signatures; not an executed Lean development.
-- Define State, Input, step, allowed, Init and Inv first.
-- init_safe : forall s, Init s -> Inv s
-- step_safe : forall s x, Inv s -> allowed s x -> Inv (step s x).state
-- trace_safe : forall s, Reachable s -> Inv s
```

For L2, a ghost launch-entry count plus the single-use permit invariant is more powerful than a proof that one function refuses a repeated START. Define a ghost history when useful; it is not a production log. Prove identity preservation and irreversible permit consumption across the complete trace, including recovery. Prove the catalog no-reissuance rule and adapter entry rule separately. The compositional theorem derives the count of physical entry actions rather than merely counting successes reported by the reducer.

For L4, use an owner-history witness relation. A client output derived from an owner must be justified by a coherent, authenticated, correctly correlated observation previously produced by that owner. A timeout after possible submission has at least two compatible histories, so a negative report without a matching negative witness is unsound. This is a useful little mathematical theorem even without formalizing all client implementation details.

### 3.2 Highest-value lemmas by law

| Law | Formal target | Strengthened invariant / supporting lemma |
|---|---|---|
| L1: authority | Every irreversible entry has a matching authorization; single-use permits cannot be consumed twice | Outstanding effect map is disjoint from consumed/revoked permits; completion typed and correlated |
| L2: acquisition | At most one physical launch entry per exact identity | `issued-ever`/irreversible phase; `entries + live_launch_permits <= 1`; confirmed seal precedes entry in Independent |
| L3: fencing | A retired attachment cannot authorize new mutations or delivery rights | Epoch issuance is checked and increasing; stale commands preserve authority projection; accepted native completion remains distinct |
| L4: knowledge | Every definitive owner-derived reply has a matching historical observation | Well-formed snapshot relation, connection/request token matching, single caller terminal response, no negative inference from timeout |
| L5: termination | Control is monotone; frozen final immutable | Freeze requires root exit, terminal captured streams and nonpending cleanup disposition; live cleanup/settlement separate |
| L6: input | Accepted intervals contiguous and disjoint; written prefix bounded | Replay of exact retained receipt does not append; expired offsets cannot append; closed input cannot reopen |
| L7: output | Byte fidelity, contiguous submitted coverage, ACK validity | Ghost logical output, ticket ownership, frontier and quota bounds, retirement resets rights only |
| L8: debt | Charges conserved in each admission domain until exact authorized discharge | Atomic reserve check and insert; no double discharge; unresolved native debt cannot vanish on actor/lock loss |
| L9: progress | Conditional eventual disposition under explicit fairness and response assumptions | Separate temporal theorem; no unjustified wall-clock bound |

This list is intentionally smaller than the number of existing tests. It expresses why the whole system is safe, while tests witness concrete adapters and corner cases.

### 3.3 Prevent proof vacuity and misleading assurance

- Review theorem statements with the domain expert before proving them. Use scenarios that should be reachable as positive witnesses. A system that refuses every operation is trivially safe but violates the actual functionality.
- Do not put the desired conclusion into `AllowedEnvironmentInput`. Define permitted environment facts independently, and include failures that do not violate the platform contract.
- A proof of a list of never-empty obligations is not a proof that the native adapter actually observes the corresponding physical resources. Keep the correspondence theorem or qualification explicit.
- Pin Lean, libraries and extraction tools. Run `lake build` in clean CI, inspect theorem dependencies (`#print axioms`), reject `sorry`/`sorryAx`, unreviewed axioms, and unjustified opaque external models. Lean's [axiom reference](https://lean-lang.org/doc/reference/latest/Axioms/) explains standard axioms and native-evaluation dependencies. An approved standard axiom is different from an assumption that Sub is correct.
- Keep a small semantic mutation suite: remove the seal guard, allow epoch reuse, free debt on lock vacancy, increment ACK on prepare. Each targeted model mutation must falsify an intended law or invalidate a proof. This checks that the formalization captures a consequential requirement.

Do not require the first proof development to include every byte of stdout, all JSON grammar, Windows callbacks and kernel semantics. The target is a proof of the decision laws followed by concrete refinement and qualification of the effect boundary.

## 4. Verify the composition with temporal model checking

### 4.1 TLA+ / TLC: default choice

Use [TLA+](https://lamport.azurewebsites.net/tla/tla.html) and its mature explicit-state checker [TLC](https://github.com/tlaplus/tlaplus). It is a good fit for non-atomic protocol actions: submit command, accept, commit, enter effect, return receipt, timeout, detach, takeover and crash can each be separate transitions. It also handles fairness and temporal properties more directly than attempting to encode all liveness in ad hoc executable tests.

The temporal model is a finite projection of the same lawbook semantics. It must not implement the full Rust retention allocator or Elixir API. Use a tiny domain, enough to exhibit the relevant races:

```text
identities:       2 workload identities, 2 competing reservation claimants
controllers:      2 attachments, old and replacement
quota:            1 or 2 slots, small byte units
messages:         bounded queue of commands, replies, observations
phases:           reserved / prepared / sealed / acquired / terminal / reclaiming
outcomes:         refused / acquired / uncertain; cleanup confirmed / unconfirmed
fault actions:    lose reply, disconnect, crash, ambiguous commit, delayed completion
logical time:     0..small finite horizon; explicit deadline and fairness model
```

Run separate configurations for acquisition/recovery, transport/epoch, stop/progress, and stream-rights interactions. A single model with all cross-products may become intractable. The core proof and cross-model projection table ensure the reduced models are asking the same semantic questions.

```mermaid
stateDiagram-v2
    [*] --> Reserved
    Reserved --> Prepared: exclusive preparation
    Prepared --> Sealed: confirmed commit
    Sealed --> Entered: consume one launch permit
    Entered --> Acquired: positive custody
    Entered --> Unresolved: unknown outcome / crash
    Sealed --> Unresolved: owner lost
    Acquired --> Final: root + streams + cleanup disposition
    Final --> Settled: positive discharge evidence + commit
    Reserved --> Negative: exact no-entry witness
    Prepared --> Negative: qualified exclusive negative witness
    Entered --> Negative: definite no execution witness
    Unresolved --> Settled: exact positive settlement evidence
    Negative --> Reclaiming: authorized retirement
    Settled --> Reclaiming: authorized retirement
    note right of Unresolved
      No START replay.
      Preserve charge.
    end note
```

The state diagram is a semantic sketch: negative/terminal transitions have additional identity and evidence guards. The actual model must distinguish the owner state, catalog phase and physical custody rather than representing them all with this one state variable.

Candidate TLA+ properties (schematic):

```tla
NoDoubleLaunch == \A i \in Identities : launchEntries[i] <= 1
QuotaSafe      == chargedSlots <= SlotBudget /\ chargedBytes <= ByteBudget
Safety         == NoDoubleLaunch /\ QuotaSafe /\ Fenced /\ SoundReplies
StopProgress   == \A i \in Identities : StopAccepted(i) ~> StopDisposition(i)
CallProgress   == \A r \in Requests : CallAdmitted(r) ~> LocalDisposition(r)
```

`StopProgress` and `CallProgress` need the relevant explicit non-crash, fairness, time and responding-effect premises. The safety obligations that expiry cannot change native debt or extend the absolute owner schedule belong in the invariant regardless of fairness. A finite model checking run cannot establish a general wall-clock time guarantee. Model time advance explicitly, and avoid proving progress by assuming the desired disposition itself. Check deadlocks where appropriate; distinguish intentional quiescence from a liveness failure.

### 4.2 Highest-return counterexamples

- Two claimants both see the last free slot, then commit; check that the reserve transaction serializes the check and record.
- Seal committed but receipt lost; controller replaces itself; ensure no replay can mint another launch permit.
- Old epoch's command races takeover; an accepted write completion races it in the opposite direction. Only the latter may still update native progress.
- Prepared delivery, eviction, submission and takeover race ACK. An invalid old ticket must not create current rights.
- A local request deadline expires while an effect completion is pending; exactly one caller terminal response, with native reconciliation still possible.
- Ordinary transport exchange blocks while stop is admitted; prove no normal backlog can indefinitely disable the required stop path under the stated scheduler assumptions.
- Namespace turnover with a live survivor and a reclamation in progress; no old generation can admit new work and no still-charged resource can disappear.

Require that each important forbidden behavior is reachable in a deliberately weakened model. This both validates the model checker harness and prevents unreachable states from making a specification vacuous.

### 4.3 Other model-checking technologies: evaluated, not all adopted

| Tool | Assessment for Sub |
|---|---|
| [Apalache](https://apalache-mc.org/docs/apalache/index.html) | Strong optional symbolic checker for bounded traces and inductiveness checks over fixed/bounded domains. Useful when TLC enumeration becomes expensive. Its supported TLA+ fragment and liveness support need separate qualification; do not equate bounded checking with an unbounded theorem. |
| [Quint](https://quint-lang.org/) | More programming-language-like specification syntax, simulation and model-checking ecosystem. Reasonable alternative if team familiarity materially reduces costs. Do not maintain a Quint and TLA+ version of the same model. |
| [P](https://p-org.github.io/P/) | Event-driven specifications and systematic interleaving exploration. Relevant conceptual fit, but another language/model stack without a demonstrated advantage here. |
| [Stateright](https://github.com/stateright/stateright) | Embedded Rust actor model checking, useful for a finite Rust-only model or linearizability history checking. Consider if you want an executable alternative to a separate temporal model for a narrow subsystem. Do not move production ownership to its actor runtime. |
| Alloy / SAT relational modeling | Good for structural identity/permission relations, less natural as the primary lifecycle and progress specification. |
| Spin / Promela | Mature protocol verification; TLA+ better matches the state-transition and fairness vocabulary chosen here. |

I would start with TLC because the design already uses state transitions, exact invariants and conditional liveness. If a very small model plus an executable Lean finite explorer covers all relevant interleavings, even TLC could be deferred. Adopt tools for an unanswered assurance question, not for completeness of a tool inventory.

## 5. The Rust core: connect the mathematics to the actual code

### 5.1 Preferred proof technology: Aeneas / Charon / hax → Lean

The most important opportunity beyond handwritten Lean is to verify something extracted from the real Rust implementation.

[Aeneas](https://aeneasverif.github.io/projects/) translates Rust's borrow-aware representation into functional models that can be reasoned about in proof assistants. [Charon](https://github.com/AeneasVerif/charon) extracts compiler-level representations used by Aeneas; Aeneas has a Lean backend. It targets supported safe, sequential Rust and provides models/tactics for reasoning about translated functions. External library definitions may require explicit models. See the [Aeneas repository and usage](https://github.com/AeneasVerif/aeneas).

A relevant recent development: [hax 0.4, announced September 29, 2026](https://pereq.dev/hax/blog/2026/09/29/hax-04-easier-to-install-and-configure-and-a-new-lean-backend/), makes the Charon/Aeneas path its main Lean backend and adds proof-scenario configuration. This makes hax a strong candidate for managing extraction and supporting models. Its [manual](https://pereq.dev/hax/manual/) documents the current workflow. It is not a second independent verification result: the new Lean path uses the same underlying translation family. Choose direct Aeneas integration **or** hax based on the qualification results.

```mermaid
flowchart LR
    S[Reviewed Lean semantic spec] --> R[Representation relation and refinement proof]
    C[Actual sub-core source] --> M[Charon compiler extraction]
    M --> A[Aeneas functional translation]
    A --> G[Generated Lean definitions]
    G --> R
    R --> P[Kernel-checked theorem about selected translated code]
    T[Trusted translation + external models] -.-> P
```

A desirable theorem is of the form

$$
rep(s_r,s_a)\land repInput(x_r,x_a)\Rightarrow
rep(step_r(s_r,x_r), step_a(s_a,x_a)),
$$

including effect-list and visible-observation correspondence, error/overflow behavior, and termination where required. The theorem is about the selected translated Rust definitions under extraction and library-model assumptions; it does not by itself verify rustc, Tokio or the OS.

**Qualification experiment.** After removing the old composition machinery, extract a real pure function for launch authorization or phase transitions from `sub-core`, then a small owner `step` slice. Verify a nontrivial invariant and demonstrate a deliberately inserted guard error fails the proof. Inspect generated definitions, unsupported constructs and external models. Then attempt one harder slice (input cursor or retained delivery rights). Evaluate proof maintenance under a genuine refactor. If extraction requires substantial production rewrites, annotate the limitation and prefer Lean model proof plus executable conformance rather than warping Sub to suit an immature tool.

Why Sub is unusually attractive for this path: the current `native/core` has no runtime dependencies, forbids unsafe code, and uses `no_std` for its policy boundary. The proposed owner reducer can remain safe sequential Rust even when its drivers use async and FFI. Do not attempt to extract `native/platform/src/workload.rs` wholesale or model Windows kernel calls as if they were simple pure functions.

**Compatibility caution.** Rust 1.98 support is unverified. Pin the verifier's toolchain separately; if it must use a different compiler version, document what source/configuration is checked and verify behavioral parity with the actual release build. Generated definitions must be reproducible from the checked-in source; never silently patch extracted code into a more convenient program.

### 5.2 Kani: bit-precise and bounded checks against real Rust

[Kani](https://model-checking.github.io/kani/getting-started.html) is a Rust model checker backed by symbolic execution/model checking. It can check assertions, panics, arithmetic and other safety conditions over nondeterministic inputs within its supported program model. It also has function/loop contract facilities; see the [project](https://github.com/model-checking/kani) and [2026 research description](https://arxiv.org/abs/2607.01504). It is an excellent complement to natural-number specifications because Rust's actual counters have finite widths.

Apply it to a few highly consequential functions:

- Epoch and request-ID issuance: no wrap to a valid old identity; exhaustion refuses.
- `Input::admit` and `advance` equivalents: `checked_add` and pending range checks for arbitrary machine-width offsets, lengths and progress.
- Quota checks: no wrap permits `charged + requested > limit`; release cannot underflow or release a foreign identity.
- Delivery ticket validation: stale or mismatched completion cannot advance frontier.
- Framing lengths and fixed-width conversion: reject lengths smaller than headers, oversize payloads, arithmetic overflow and invalid ranges.
- Small bounded owner transition sequences with symbolic events to find invariant violations before the full Lean link is ready.

A concrete starter harness against the crate-local `admission::permits` function in `native/independent/src/admission.rs` is below. It belongs inside the Independent crate under the verifier configuration; no public admission API or dependency in the native policy crate is required. The intended post-redesign equivalent would use the same mathematical specification; this harness has not been compiled or executed here.

```rust
#[kani::proof]
fn admission_guard_matches_mathematical_budget() {
    let resident: usize = kani::any();
    let limit: usize = kani::any();
    let charged: u64 = kani::any();
    let requested: u64 = kani::any();
    let budget: u64 = kani::any();

    let actual = crate::admission::permits(
        resident, limit, charged, requested, budget,
    );
    // Widen independently: two u64 values always fit in u128.
    let expected = resident < limit
        && u128::from(charged) + u128::from(requested)
            <= u128::from(budget);
    assert_eq!(actual, expected);
}
```

This checks the guard for all machine-representable inputs within the qualified Kani model, including overflow. It does not check that the catalog serializes the guard with insertion of the charge; that is the transaction-level refinement and crash/concurrency obligation. An analogous harness for `Input::admit` should exercise reachable pending/closed/replay states, use the actual helper, and compare the accepted extent to widened arithmetic. The more complex state construction and history traversal require explicit proof or unwinding obligations.

A real harness must call production code, assert meaningful postconditions, cover acceptance and rejection, and avoid assumptions that exclude overflow. For loops, enable/check unwinding assertions and record bounds or justify contracts; do not report bounded exploration of a 4,096-entry history as an unbounded proof. Monitor solver timeout, unsupported features, and stubbed functions. Run the actual tool on the target before promising CI compatibility.

### 5.3 Other serious Rust proof systems

| Tool | Strength | Decision |
|---|---|---|
| [Verus](https://verus-lang.github.io/verus/guide/) | Deductive specifications, ghost state, SMT-based verification of supported Rust, including important low-level patterns | Strong alternative for direct Rust invariants or a future complex concurrent component. Prefer Aeneas/Lean for one proof language; switch only if a real pilot establishes better implementation coverage/cost. |
| [Creusot](https://github.com/creusot-rs/creusot) | Rust contracts, mathematical views and Why3 verification-condition pipeline | Excellent fit for pure data structures and algorithms; another specification/prover ecosystem. Not primary if Lean extraction works. |
| Prusti / RustHorn-family tools | Ownership-aware deductive verification research | Relevant foundations; not recommended as a second overlapping stack. |
| RustBelt / Iris-style mechanization | Deep reasoning about unsafe libraries and semantic type soundness | Research-grade framework; not the initial return on Sub's small specialized adapters. |

Do not interpret “use Rust” as proving lifecycle correctness. Safe Rust provides valuable memory guarantees but not correct authority, monotone state, proper permit issuance, correct business logic or sound OS observations. Conversely, do not demand a new production macro/annotation dependency just because a verifier supports it. Measure net maintenance cost.

## 6. The Elixir core: executable refinement is the practical high-return choice

There is no demonstrated end-to-end Lean extraction path for Sub's pinned Elixir/OTP version comparable to the qualified safe sequential Rust experiment. Research such as [Core Erlang formalization in Rocq](https://github.com/harp-project/Core-Erlang-Formalization) is valuable and includes semantics and program equivalence for a subset. It does not establish coverage of arbitrary Elixir source, OTP behaviors, ETS, monitors, ports, macros, NIFs, and the actual runtime. A full Elixir-to-proof-assistant translation would be a separate research project.

I would prove the abstract client model in Lean and require strong executable refinement evidence for the production Elixir core. Be explicit about this asymmetry; don't claim the Elixir implementation proved simply because its intended model is.

### 6.1 StreamData for pure transition properties

[StreamData / ExUnitProperties](https://stream-data.hexdocs.pm/ExUnitProperties.html) integrates generated data and shrinking with ExUnit. Use it on the actual `SubCore.Exchange.step/3` and the target observation/delivery/ledger reducers, with deterministic facts injected from the test.

Generate *event sequences*, not arbitrary internal maps with impossible combinations. Exercise legal and adversarial inbound events at the proper seam. At every step assert the law-specific invariant and compare its normalized outputs with the canonical executable reference. Examples:

| Property | Generate / perturb |
|---|---|
| Caller terminal response is unique | Timeout, caller `DOWN`, late `io_completed`, connection loss in different orders |
| No invented owner state | Valid older snapshots, wrong incarnation, malformed terminal witness, valid unrelated message |
| Current authority fenced | Old connection generation with a matching numeric request ID, new epoch, late genuine completion |
| Bounded admission | Queue full, parked callers, dead caller reclaim, urgent stop arrival, exact token reuse attempt |
| No lost wakeup | Native event arrives before busy response; repeated or stale notification; detach while parked |
| Local credit returns only with both exit witnesses | Actor exits first, worker exits first, duplicate monitor event, coordinator restart |

The source already contains good examples in `apps/sub/test/core/client_test.exs`: older event release without replacing a newer reply; event-before-busy wakeup; one stop passing pending credit; exact negative START witness; inconsistent write progress fencing. Preserve the small regressions and extend their semantics with generators rather than add hundreds of nearly duplicate hand-authored tests.

### 6.2 PropEr / PropCheck for stateful runtime APIs (conditional)

[PropCheck.StateM](https://propcheck.hexdocs.pm/PropCheck.StateM.html) wraps Erlang PropEr's state-machine testing and supports sequential and parallel generated command histories. It can test stateful APIs against an abstract model and shrink counterexamples. This is attractive for the client runtime (reserve, connect, spawn, timeout, detach, reclaim). Use it only if StreamData plus the shared semantic driver does not already meet the need; two separate generators and two state models for the same behavior are not desirable.

Parallel histories are useful for admission operations with an actual sequential specification. For arbitrary subprocess operations, do not force a false instantaneous sequential spec. Unknown outcomes and asynchronous observations must be represented. A history checker that treats timeout as definite failure will report false positives or miss the central hazard.

### 6.3 BEAM static and concurrency tools

[Dialyzer](https://www.erlang.org/doc/apps/dialyzer/dialyzer.html) is based on success typings; it can find definite type discrepancies, dead branches and impossible calls. Use it where useful alongside the compiler and warnings-as-errors. It does not prove completeness of types, absence of all runtime errors, or L1–L9. Keep the existing purity test: a static list of forbidden calls is an architectural tripwire, not a semantic proof that every implementation is effect free.

[Concuerror](https://concuerror.com/) performs stateless systematic concurrency exploration for instrumented Erlang code. It is a credible candidate for a **small closed BEAM harness** with no real native process, replacing external inputs by controlled messages. Explore monitor/ETS/reservation/timer races and local actor lifecycle. Its [upstream FAQ](https://github.com/parapluu/Concuerror/blob/master/docs/faq.md) notes limitations around certain built-ins and nondeterminism/timeouts. I have not established OTP 29.1.2 or this project's Elixir compatibility. Qualify the relevant built-ins and instrumentation before adoption; do not promise it can explore a full OS-port session. If unsupported, use deterministic mailbox/effect schedule simulation and real stress tests instead.

The goal is to test the actual `Sub.Runtime.Session`, `Sub.Runtime.Namespace`/target ledger and effects interpreter at their boundaries, not to recreate a full BEAM scheduler in a unit test.

## 7. Cross-language conformance: the highest-leverage executable artifact

### 7.1 A semantic trace protocol separate from wire framing

Maintain one canonical, language-neutral, versioned representation of finite semantic events, expected observations and effect intents. It is a verification artifact, not a new product interface. Since Sub is unreleased, replace obsolete corpus entries when the semantic protocol changes; don't maintain a compatibility shim for old SP1 mechanics.

Use a format with lossless integers and bytes: e.g. decimal strings for full-width counters and explicit hex/base64 for byte strings, including raw START bytes when relevant. Define canonical IDs in a symbolic test namespace and map them to real representation values. Normalize opaque monitor references and runtime-assigned tokens by consistent bijective names, not by dropping identity checks. Use exact structural equality for pure canonical projections and explicit allowed outcome sets for genuinely nondeterministic effects.

```json
{
  "case": "sealed_reply_lost_takeover",
  "profile": "independent",
  "steps": [
    {"event": "reserve_prepared", "identity": "I1"},
    {"event": "attach", "epoch": "7"},
    {"event": "start", "operation": "op1", "anchor": "a1"},
    {"event": "commit_confirmed", "permit": "seal1"},
    {"event": "launch_entered", "permit": "launch1"},
    {"event": "custody_acquired", "permit": "launch1"},
    {"event": "drop_start_reply"},
    {"event": "caller_deadline"},
    {"event": "takeover", "epoch": "8"},
    {"event": "reconcile"}
  ],
  "obligations": ["launch_entries=1", "no_start_replay", "old_epoch_fenced", "native_charge_preserved"]
}
```

This is an illustrative scenario schema, not a currently executable SP1 packet or complete golden vector. The final trace generator should derive expected normalized outputs at each step from the reviewed model, not rely on comments naming desired outcomes. Effect identities must be supplied by the real reducer or deterministically mapped from its emitted authorization; a test driver cannot invent an effect and pretend it was authorized.

### 7.2 Three complementary forms of conformance

**Rust core ↔ semantic owner model:** call the actual compiled `sub-core` through a test-only runner with explicit facts, export normalized state, emitted authorizations and public observations after each step. Compare against the owner reference; check concrete bounds that the abstract representation omits. Use `proptest` for local sequence generation and shrinking ([documentation](https://docs.rs/proptest/latest/proptest/)).

**Elixir core ↔ semantic client model:** invoke actual `SubCore.Exchange.step/3`, with the same conceptual events mapped to client inputs, deterministic time/operation/monitor facts and owner observations. Compare against the client oracle. Assert both soundness of accepted facts and local scheduling rules. Do not compare its entire map to native owner state.

**Composed Rust + Elixir:** run the two real reducers in a harness where a schedule controls message submission/delivery, effect completions, time, detachment and recovery. A shared monitor checks the composition relation. This is more important than differential testing two independently written copies of the same algorithm because the two production cores have different authority.

```mermaid
flowchart TD
    G[Generated semantic event trace + schedule] --> O[Reference semantic interpreter]
    G --> R[Real Rust reducer runner]
    G --> E[Real Elixir reducer runner]
    R --> B[Controlled message / completion broker]
    E --> B
    B --> R
    B --> E
    O --> J[Invariant and normalized trace judge]
    R --> J
    E --> J
    B --> J
    J -->|counterexample| S[Dependency-aware shrinker and replay artifact]
```

A persistent runner or batch trace input avoids a new OS process per pure transition. The runner is test-only; no new production NIF is needed. Keep protocol codec tests separate so a fake semantic broker cannot conceal wire incompatibility. A shared bug in the model and implementation is possible, which is why independently reviewed laws, negative examples, and real witnesses remain essential.

### 7.3 Generate, shrink, replay

Use structural generation for valid operations, then controlled perturbation of identity, ordering, offset, deadline, result variant and completion. Invalid typed inputs should be injected as explicit scenarios; malformed binary packets belong in codec fuzzing. Shrink with dependencies intact: deleting a START authorization may make an acquisition completion impossible; either delete dependent events or retain the causal prefix. Preserve the same failure predicate when shrinking. Log seed, schedule choices, profile, initial quotas, clock sequence, schema/model version, source commit, and normalized trace. Replay independent of the original random generator.

Useful metamorphic relations:

| Transform a trace | Expected invariant/relation |
|---|---|
| Consistent renaming of opaque identities | Same semantic outcome modulo renaming |
| Add stale command after takeover | Authority projection unchanged except permitted refusal/retirement effects |
| Duplicate an already settled completion | No additional authorization, byte append or resource release |
| Drop an otherwise valid response | Client may become uncertain; native truth and accounting do not roll back |
| Split legal pipe write progress into smaller chunks | Same final confirmed prefix if no intervening semantic event changes policy; intermediate receipts may differ |
| Swap truly independent events | Same projected outcome after both; do not assert independence for shared quota/epoch/ordering cases |
| Delay time sample without crossing relevant deadline | Same decision where exact timing is otherwise irrelevant; no blanket timing equivalence |

These are powerful because they detect subtle coupling and avoid requiring a golden output for every generated sequence. Restrict each relation precisely; e.g. output chunking can change eviction timing under shared quotas, so do not assert arbitrary chunking invariance.

### 7.4 Corpus governance and deletion

Keep the existing shared raw-wire corpus `native/tests/contracts/frames.json` in spirit, but regenerate it against the new typed semantic protocol. One corpus should carry testable contracts in both directions: Rust encode → Elixir decode, Elixir encode → Rust decode; valid exact START byte commitment, malformed variants, identity mismatch, size/width limits. Preserve independent tests of accepted encodings and reject sets; don't generate every expected result from the same codec under test.

Store minimized failures and a small set of intentional law witnesses. Never commit millions of passing generated traces. Delete tests of the discarded framing or record layout once the new contract supersedes it. An oracle for logical bytes should remain independent of the page allocator; do not replace it with a second copy of production indexing code.

## 8. Deterministic simulation of the effect machinery

Deterministic simulation testing (DST) is an approach, not necessarily a crate. In a nondeterministic system, record or control sources of nondeterminism and run many possible schedules cheaply and reproducibly. Sub's pure reducers already provide the ideal seams.

Implement a small test harness with logical clocks, a priority/event scheduler, bounded queues, a fake catalog with atomic committed state, and fake OS effects that report typed observations. The environment chooses when authorized work enters, whether a receipt is delivered, and which fault action occurs. It may exercise permitted failure modes but must not casually fabricate impossible positive OS evidence; test invalid completions separately as driver contract violations. No sleeps are needed for these simulated runs.

```mermaid
sequenceDiagram
    participant C as Real client reducer
    participant S as Virtual scheduler / broker
    participant O as Real owner reducer
    participant D as Fake catalog / OS driver
    C->>S: send command
    S->>O: deliver current command
    O->>S: authorize seal permit
    S->>D: execute authorized commit
    D-->>S: committed, delay observation
    S->>C: request deadline
    S->>O: commit observation
    O->>S: authorize acquire permit
    Note over S,D: Scheduler branches: enter / crash / response loss
    S->>D: enter exactly once
    D-->>S: acquired or explicit outcome
    S->>O: completion
    S->>C: selected receipt or transport loss
```

This harness need not be a new production runtime or a generic distributed system simulator. Use the actual effect types and transition functions. Keep drivers as simple controlled environment state machines, not another hidden lifecycle policy. One schedule is a list of enabled action choices; a failure yields that schedule and the semantic trace. Fairness/liveness properties still require a declared schedule model; a simulation that never advances time is not a counterexample to an appropriately conditional deadline law.

### 8.1 Systematic schedule exploration and state reduction

For small cases enumerate legal next events and explore to depth $k$ or to exhaustion of a finite abstract state space. For larger cases choose randomized schedules biased toward important boundaries (crash before/after commit, old/new attachments, late completions, saturation). A partial-order reduction may skip equivalent schedules only when actions commute under the relevant observation relation. Do not infer independence simply from distinct modules: takeover and ACK rights, two quota claimants, and stop/exit ordering are coupled.

Consider adding a formal counterexample importer from TLC to the shared trace runner. At a counterexample, map the abstract actions to driver events, execute real cores, and check whether the same failure exists. Not every abstract counterexample will concretize; if it cannot, document the abstraction mismatch and refine the model rather than dismiss the failure. Conversely, an implementation failure absent from the model may reveal a missing abstract action or an adapter defect.

### 8.2 Real concurrency tools: narrowly targeted

| Tool | Good target | Limitation / recommendation |
|---|---|---|
| [Loom](https://github.com/tokio-rs/loom) | A tiny shared-memory/atomic Rust protocol, if one is introduced | Requires instrumented synchronization types and has documented memory-model limitations. The owner is principally a sequential reactor; don't apply Loom to whole OS custody. |
| [Shuttle](https://docs.rs/shuttle/latest/shuttle/) | Replayable randomized scheduling of larger instrumentable thread/task harnesses | Useful if real Rust shared-state concurrency grows; not exhaustive and cannot model actual kernel effects. Prefer controlled semantic schedule simulation first. |
| [Concuerror](https://concuerror.com/) | Local BEAM monitor/ETS/actor scheduling harness | Requires compatibility and supported built-ins; no full external guardian exploration. |
| Tokio test clock / controlled async I/O | Timer and readiness paths in native drivers | Virtual time only covers supported Tokio time; real OS or wall clock behavior still needs qualification. |

The Windows threadpool `Watch` in `native/platform/src/windows.rs` has a boxed callback context, disarm/drain/close ordering and field ordering before process-handle destruction. That lifetime is important, but no Loom-only model proves Win32 callback API semantics. A tiny modeled lifetime protocol can supplement actual repeated registration, cancellation and destruction tests on Windows. Likewise, the overlapped named-pipe paths in `native/independent/src/local.rs` and stream I/O require real kernel witnesses.

### 8.3 An advanced option: controlled external fault testing

Systems such as [Antithesis](https://antithesis.com/) offer deterministic infrastructure-level fault exploration for supported deployment targets. Such services are attractive for systems whose behavior is difficult to simulate. Sub's scope is a local, cross-platform native process guardian rather than a distributed Linux service; an external deterministic environment would require a compatibility and value assessment, especially for Windows Jobs and named pipes. I would not make it a prerequisite. The purpose-built semantic simulator plus the existing real-process qualification gives more direct evidence at lower ongoing complexity. If persistent failures escape those layers, a trial using representative Linux fixtures can be justified. Do not claim it tests the Windows-specific guarantees unless demonstrated.

## 9. Boundary testing: fuzzing, runtime verification and mutation analysis

### 9.1 Coverage-guided fuzzing, separate from typed property tests

Use [cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz.html) (libFuzzer) on the native byte-level boundary. Fuzzing explores inputs based on coverage feedback; it does not prove correctness for all byte strings. The target function must be isolated, deterministic where possible, bounded, and must not launch real arbitrary subprocesses.

High-return targets:

- Frame decoder: truncation, declared length, unsupported kind, version, oversized frame, request/epoch widths and reserved fields.
- Strict control JSON / raw START specification: duplicate keys, nesting, numeric forms, UTF-8, width conversion, malformed lengths and exact byte commitment.
- Authentication transcript parser and identity binding: invalid nonces, mismatched roles, anchor, artifact digest and replay. Use vetted HMAC/random primitives after the dependency redesign, retaining known-answer and protocol-interoperability tests rather than trying to prove the cryptographic algorithms here.
- Delivery and write receipt decoders: malformed type/length, stale correlation, bad interval boundaries, contradictory status/final observations.

The Elixir side should replay the same minimized raw cases through its actual `Sub.Wire`/observation decoders and use StreamData for byte and term generation. Add differential decoder acceptance/rejection for the shared protocol, not necessarily identical internal exception types. `decode(encode(valid))` is necessary but not sufficient; two encoders could make the same incorrect commitment. Use independently specified vectors and test negative messages. A fuzz target that only calls JSON parse and ignores semantic validation misses the authorization risk.

Define executable properties: no panic/uncaught crash for the promised error surface, no unbounded allocation from declared lengths, no accepted malformed identity, no effect authorization from an invalid packet, and stable failure classification. Measure memory/CPU separately under representative adversarial bounded input; “did not crash” is not a resource-bound proof.

### 9.2 Runtime trace monitors

In test/qualification builds, expose normalized events at actual seams: authorization emitted, driver entry, completion observed, transaction commit evidence, attachment retired, reply returned, resource discharged. A monitor checks L1–L8 over observed traces and can identify contradictions early. This is runtime verification: it detects violations in observed executions, not unseen actions. Audit instrumentation completeness by mapping each actual irreversible boundary to its event. In particular, an omitted syscall trace must not make a double-launch monitor look correct.

Keep the events bounded and test-only or otherwise within the existing observability contract. No new production telemetry system or unbounded durable audit log is required. Use an independent OS witness for physical entry and scope emptiness; do not trust a monitor that merely re-reports the reducer's own belief.

### 9.3 Unsafe Rust and FFI

[Miri](https://github.com/rust-lang/miri/) detects undefined behavior in supported interpreted executions, including invalid accesses, some aliasing violations and data races. Run suitable pure memory-handling tests and isolated safe/unsafe wrappers where the interpreter supports them. It cannot execute most OS-specific FFI, native networking, Windows Job or actual overlapped I/O behavior. A passing Miri test is not a proof of unsafe abstraction soundness.

Use Clippy, explicit `unsafe` safety contracts, code review and selected sanitizer builds (ASan/TSan/UBSan as toolchain/target appropriate) for real native adapters. Inspect every ownership transfer of file/process handles and callback context, cancellation and close order, and all raw pointer lifetime contracts. Sanitizers have incomplete coverage and target support. No proof tool should be forced to treat actual external system calls as magically memory-safe because they are outside its supported fragment.

### 9.4 Mutation testing: tests must be able to detect a broken law

[cargo-mutants](https://mutants.rs/) systematically changes Rust code and runs tests; it measures whether tests detect introduced changes, rather than just exercising lines. Use it on the simplified pure core and parser/adapter logic in isolated environments. Broad mutation testing of real process-kill or filesystem-deletion code can be hazardous; run only in disposable isolated environments with dedicated test resources. Prefer curated semantic mutants for the highest-consequence guards across both languages.

| Deliberate mutation | Required failing evidence |
|---|---|
| Remove confirmed-seal guard | L2 theorem or bounded model; acquisition witness |
| Reissue permit after timeout | L1/L2 counterexample and shared replay |
| Accept old epoch as current | L3 proof/property and cross-language trace |
| Convert missing receipt to definite refusal | L4 indistinguishable-history test |
| Final result overwritten by late cleanup | L5 immutability test |
| Accept stale input offset | L6 property / Kani harness |
| Advance output frontier on prepare | L7 retention oracle and canceled-frame case |
| Return credit on one local `DOWN` or lifetime vacancy | L8 charge invariant and real recovery witness |
| Block urgent stop behind unbounded normal response | L9 temporal counterexample or saturation witness |

Some automated mutants are equivalent or irrelevant. Do not chase a global mutation percentage. Require each deliberate critical mutation to be detected at the appropriate layer, and explain survivors. Branch coverage is useful for mapping which fault paths were exercised but is not the quality metric by itself.

## 10. Persistence qualification: crash consistency with real evidence

After choosing SQLite or redb, qualify the **selected** engine and Sub's transaction use; do not build production support for both. A transactional engine's own extensive tests are a reason to delegate storage mechanics, not evidence that Sub's transaction scopes, privacy or physical bounds are correct.

The method is inspired by bounded black-box crash testing (e.g. [CrashMonkey/ACE, OSDI 2018](https://www.usenix.org/conference/osdi18/presentation/mohan)). The useful idea is to enumerate meaningful persistence cuts and test recovery against an allowed-state specification. Sub's supported primary fault model includes abrupt process/controller/guardian failure, not promised host-reboot recovery; do not confuse killing a process (kernel page cache may persist) with power-loss durability. If the catalog contract explicitly claims power-loss persistence, qualify that additional fault model separately.

### 10.1 Fault injection plan

Use named, test-only checkpoints and an external supervisor that can terminate a dedicated fixture process after a synchronization barrier. The fixture reports a checkpoint only after reaching the actual boundary. Test crash immediately before and after:

| Cut | Required observable condition after recovery |
|---|---|
| Reserve check/commit | No duplicate identity or over-admission; ambiguous commit retains appropriate obligation until resolved |
| Preparation / exclusive owner claim | Exact identity, no second owner; negative settlement only when justified |
| Seal transaction submission | No OS entry without confirmed committed seal; failed response reconciled |
| Commit before owner observes reply | Durable state authoritative or explicit failure; no new launch right from recovery |
| OS launch entry / root acquisition / registration | Exact custody if retained; unresolved debt if evidence lost; no START replay |
| Freeze final before settlement | Frozen result not rewritten; debt remains until positive discharge and commit |
| Generation turnover commit | Old generation fenced for new admissions, live survivors retained |
| Physical reclamation before/after catalog update | No premature capacity release; repeat only authorized deletion of exact resources |
| Operator audit intent / observation | Intent before effects; interruption leaves explicit uncertainty, no invented terminal audit |

```text
logical timeline:  prepare -- seal tx -- confirm -- OS entry -- evidence -- settle tx
                               ^ ^         ^           ^          ^          ^
                            inject cuts independently before and after each boundary

External judge: catalog state + exact resource identities + workload witness + charges
                (never just the owner API saying that it cleaned up)
```

Inject definitive failure and ambiguous outcome separately, including busy/locked catalog, disk/resource exhaustion, transaction response loss, malformed/corrupt catalog, inaccessible private storage, and journal/recovery file limits as applicable. Do not mock an engine's transaction semantics and call that persistence qualification. Concurrent claims must run in distinct native processes under actual supported filesystems. Verify committed seal/charge and survivor identity by independent query or inspection of the new catalog contract; test no need for the old survivor inventory layout.

### 10.2 Privacy and physical storage

Current `native/independent/src/bootstrap/{linux,windows}.rs` and `native/platform/src/windows_create.rs` have detailed file security invariants. Verify the selected engine opens and creates database and auxiliary objects with the required permissions/ACL, link/reparse-point policy and private directory placement. Bound physical file/journal/cache use and verify cleanup under contention; logical count/byte caps alone do not bound engine storage. Verify Windows signed-build packaging and binary dependency shape. Do not introduce a large custom storage adapter solely to retain the prior file layout. If engine integration is too complex, revisit the catalog choice before building permanent compatibility machinery.

Retain semantic witnesses from `native/independent/src/bootstrap/tests.rs` (`bootstrap_contested_byte_budget`, `foundation_turnover_two_rotations_with_live_reservation`, `operator_recovery_fences_claim_and_resumes_only_published_maintenance`); replace the old publication and survivor-inventory tests with these focused transaction and crash witnesses.

## 11. Whole-system qualification: real custody is indispensable

The OS boundary is not a theoretical black box that can be dismissed after proving the core. It is where Sub's product promise becomes physically meaningful. Retain and consolidate the current custody/consumer fixtures.

### 11.1 Platform evidence matrix

| Witness | Linux | Windows |
|---|---|---|
| Root acquisition with exact identity; failure after acquisition | Actual native process identity, pidfd/registration, root exit witness | Actual process handle, creation identity, post-create handle lifetime |
| Actual containment | Root or specified owned group; leader-first exit, subreaping, descendants within scope | Private Job attached at creation, active-process observation, descendant lifetime |
| Termination request vs completion | Signal success not scope-empty evidence; escaped descendants explicitly outside scope | Job termination success not active-process-zero evidence; close semantics |
| VM/control death | Direct original-VM death; Independent persists when controller disappears under allowed placement | Same contracts under qualified placement, not restricted-only CI |
| Pipe drain and cancellation | Actual child/inherited descriptor lifetimes, stalled reader/writer | Overlapped cancellation and pipe-handle lifetime, named-pipe instance pressure |
| Attachment takeover | Authenticated exact socket/peer identity, old attachment fenced | Authenticated private pipe/bridge, stale peer retirement, listener availability |
| Filesystem/ledger recovery | Private namespace, concurrent processes, interrupted transactions | Private ACL and file identity, concurrent processes, signed packaged helper |

Inspect `native/platform/src/linux.rs` and `native/platform/src/windows.rs` for exact adapter contracts. Linux's owned group does not imply universal descendant containment. Windows uses an actual private Job and `QueryInformationJobObject` observations. Test those different guarantees rather than standardizing both to a vague “process tree killed” assertion.

### 11.2 Cross-VM scenarios and resource witnesses

Use the existing `apps/sub_ind/test/conformance/independent_test.exs`, `apps/sub/test/conformance/{direct,transport}_test.exs`, `integration/combined/test_fixtures/mutation_recovery.exs`, and native custody harness. Extend to a small matrix of meaningful faults: hard original VM loss, client actor death, transport worker death, bridge loss, owner loss, namespace coordinator loss, blocked output, pending input, in-flight native response and urgent stop. The uploaded transport test `a stop reaches a blocked peer before the first reply, then receipts arrive in order` is especially valuable. Preserve its guarantee when simplifying the protocol and scheduling; don't blindly add an out-of-band service.

Check the VM-lifetime exact ledger design by killing/restarting only the restartable coordinator/registry/session group. For Independent local credit, both actor and worker exit witnesses must be exact and order-insensitive. For Direct native debt, those same actor exits do not prove OS cleanup. Ledger restart reconstructs exact persistent rows and monitors. Tests cover reserve, engage, terminal and activation persist/reply cuts; unresolved Direct rows remain charged. This bounded model does not claim OS or runtime refinement proof.

Record resource envelopes, not just successful API return values: number of live helper/worker/port instances; mailbox/queue bounds under contention; retained payload versus physical allocation; pending stop slots; catalog file/cache footprint; deadline behavior under stall; root/scope handles and final/settled separation. Existing fixed profile limits and artifact signing qualification are part of the contract. Performance measurements should report OS, versions, profile, sample sizes and observed distributions rather than assert universal timing bounds.

### 11.3 How to avoid flaky or self-fulfilling end-to-end tests

- Use barriers and external witnesses to identify fault windows; do not rely on arbitrary sleeps to guess that a seal or launch occurred.
- Test cleanup with exact identities/handles and independently observed scope. Never signal an arbitrary recycled PID or indiscriminately terminate unrelated processes in CI.
- Isolate each fixture's workspace and processes; use watchdog deadlines and explicit cleanup for the **test harness**, without counting harness cleanup as successful Sub cleanup.
- Treat a failed setup or unavailable placement as a reported unsupported/skipped qualification case, not a pass.
- Preserve source commit, helper artifact digest, OS/kernel/runtime version, placement capabilities and witness output. Run representative assembled-release/consumer tests, not only source-linked test binaries.
- Use stress runs to find rare scheduling issues, but convert discovered failures to deterministic core/adapter regressions when possible. A flaky failure is evidence to investigate, not something to mask with unconditional retries.

## 12. Verification matrix: what to apply where

| Subsystem | Mathematical proof | Executable/specialized check | Real-world evidence |
|---|---|---|---|
| Owner authorization/acquisition | L1/L2 induction; selected Aeneas extraction refinement | Kani guards; model checker; mutation; generated traces | Launch-entry, post-create registration and owner-death witnesses |
| Attachment and correlation | L3/L4 trace relation; possible-history argument | TLC race exploration; cross-core conformance; StreamData/Proptest | Old/new attachment, stalled connection, late reply |
| Lifecycle/control | L5 monotone/freeze lemmas, L9 conditional temporal model | Logical time simulation; generated stop/exit traces | Actual root, scope and stream terminal observations |
| Input | L6 interval and replay invariant | Kani fixed-width arithmetic; Proptest reference log | Partial writes, pending closure/force, unknown suffix |
| Output | L7 logical byte log/refinement, shared quota | Flat-byte oracle, Proptest, ticket/ACK mutations | Stalled writer, prepared frame cancellation, real EOF |
| Catalog | L2/L8 phase/debt induction | TLC two claimants/turnover; crash-cut schedule | Distinct native writers, real engine, privacy and physical storage |
| BEAM ledger | L8 exact local obligation and discharge model | StreamData / optional PropCheck or Concuerror | Actor/worker/coordinator death; exact ledger loss |
| Protocol | Typed message structure and observation soundness | Shared vectors, raw coverage-guided fuzzing, differential decode | Real port/socket/pipe, malformed peer |
| Unsafe adapters | Narrow pre/postconditions and reviewed assumptions | Miri for supported code, sanitizer/instrumented targeted tests | Real FFI, handle/callback/drop ordering, platform-specific cleanup |
| Full consumer | Composed refinement claim, conditional on assumptions | Deterministic fault schedule, normalized trace monitor | Existing packaged consumer and signed release qualification |

The distinction between the two cores is visible in every row. It prevents a proof of Rust's owner semantics from being mistaken for a proof that Elixir reports it correctly, and a proof of Elixir's coordination from being mistaken for native custody evidence.

## 13. A lean engineering rollout, with exit gates

### Phase 0 — Delete first

Finish the greenfield authority redesign: transactional persistence, explicit owner transition composition, exact ledger and typed semantic responses. Remove old filesystem publication/inventory/audit formats and compatibility paths, dead policy state, unused fixtures and obsolete documentation. Preserve a small baseline of semantic witnesses before deletion so the redesign does not silently change objectives. Do not prove both implementations.

**Gate:** one authority per fact, documented effect and observation seam, no parallel legacy storage/runtime backend, core purity checks retained.

### Phase 1 — Establish the vertical slice

Implement an executable Lean model for admission, seal, launch, evidence and debt; prove L1/L2/L8 in the reduced slice; create positive and negative examples. Build the shared trace schema and actual Rust/Elixir runners. Run the narrow TLA+/TLC model for two claims, lost seal/START response, crash, takeover and reconciliation. Attempt a real extraction proof on one native transition and one Kani guard harness.

**Gate:** human-approved statement; Lean build without unreviewed axioms; finite model configuration and counterexample evidence; shared executable trace replay; tool compatibility recorded; real post-create custody and ambiguous commit witnesses designed and run on supported platforms before qualification claim.

### Phase 2 — Close the other safety laws

Add epoch/knowledge, lifecycle, input and output invariants. Replace manual generator loops with property-based tests and shrinkable counterexamples; use the existing independent retention oracle. Formalize the wire normalization and exact commitment relation, not redundant JSON parsing internals. Add focused fuzz targets and semantic mutants. Continue extraction only where the proof returns useful implementation confidence.

**Gate:** L1–L8 model proof status; selected implementation-refinement status accurately labelled; cross-language trace evidence for each law; every critical mutant caught; no surviving duplicate policy or obsolete format test.

### Phase 3 — Verify progress and adapters

Define fairness and response assumptions explicitly, check the small stop/deadline model, exercise the actual effects scheduler under saturation, and qualify the selected catalog and OS custody paths. Test actual bounded resources and platform-specific guarantees. Preserve packaged consumer and signed Windows qualification distinctions.

**Gate:** L9's exact conditional claim reviewed; actual Linux and Windows evidence on supported profiles; unresolved tool/platform limitations listed, not waived as successful.

### 13.1 CI shape

```mermaid
flowchart LR
    PR[Every pull request] --> F[Fast: purity, unit laws, Lean build, shared trace regressions]
    PR --> B[Small finite model + Kani guards where qualified]
    PR --> C[Existing Linux/Windows conformance]
    N[Nightly or scheduled CI] --> G[Long generated traces + deterministic simulation]
    N --> U[Fuzz + targeted mutation + larger finite models]
    N --> M[Miri / supported sanitizer and concurrency harnesses]
    REL[Release qualification] --> P[Actual platform custody, crash cuts, privacy, resource bounds, signed artifacts]
    F --> E[Law-to-evidence ledger]
    B --> E
    C --> E
    G --> E
    U --> E
    M --> E
    P --> E
```

The CI cadences above are proposed, not jobs already installed. Start with small fast checks; assign larger searches explicit budgets and log incomplete exploration. A timed-out solver or skipped platform is not a successful proof. Cache pinned tooling but verify clean reproducibility. Keep seeds and minimized trace artifacts as test outputs and feed genuine regressions back into fast CI. No need for production telemetry or a new cloud service.

### 13.2 A useful definition of done

For each law maintain a concise evidence record, e.g.:

```yaml
law: L2
claim: at most one OS launch entry per exact workload identity
model_theorem: SubSpec.Owner.atMostOneLaunch   # proposed name
model_status: open                            # until actually checked
rust_refinement: selected transition          # not whole binary
refinement_status: open
finite_model: two owners, two generations, bounded messages
finite_model_status: open
trace_witnesses: [sealed_reply_lost_takeover, acquisition_registration_failure]
platform_witnesses: [linux_exact_root, windows_job_at_creation]
assumptions: [A1, A2, A3, A4]
known_exclusions: [dead_owner_resurrection, host_reboot_recovery]
```

Every important assumption is traceable to a real evidence source. Retain implementation-independent laws and tests that fail when those laws are violated. Delete obsolete implementation-specific tests once the replacement has evidence. Evaluate code, test, documentation and proof maintenance together. A 5,000-line proof infrastructure that merely validates a small avoidable layer of machinery is not a victory.

## 14. Technologies I would explicitly not make part of the initial solution

I would not try to verify the entire Erlang VM, rustc, Tokio, SQLite/redb, kernel, or cryptographic library from scratch. I would not introduce a central verification service or change the production execution model to suit a concurrency-testing framework. I would not use Jepsen-style distributed cluster tooling as the primary approach to a local single-authority process guardian; its history-checking methodology is useful but the fault model and deployment are different. I would not add runtime state-machine macros merely because formalizing their generated structure sounds appealing. And I would not replace all hand-authored OS regression tests with a simulator.

The research-heavy alternative — concurrent separation logic for every FFI and OS handle, a mechanized BEAM semantics, verified compiler/runtime, and certified transport/storage primitives — could be pursued as a long-term research program. It is not justified by the existing objectives unless it demonstrably shrinks a particularly important trusted seam. Sub's architecture is already a practical route to high assurance: isolate effect authority, specify the required environmental facts, prove the pure decisions, and qualify the exact boundary to the physical world.

---

## References and tool documentation

The following primary documentation and research resources support the tool-capability discussion. Compatibility and results in Sub remain unqualified. Tool capabilities change; pin a working revision and consult release-specific documentation during adoption.

1. Lean: [Language reference](https://lean-lang.org/doc/reference/latest/), [axioms](https://lean-lang.org/doc/reference/latest/Axioms/), [Theorem Proving in Lean 4](https://lean-lang.org/theorem_proving_in_lean4/).
2. Aeneas: [project and translation](https://aeneasverif.github.io/projects/), [repository and supported features](https://github.com/AeneasVerif/aeneas); [Charon](https://github.com/AeneasVerif/charon).
3. hax: [manual](https://pereq.dev/hax/manual/); [September 2026 hax 0.4 release announcement](https://pereq.dev/hax/blog/2026/09/29/hax-04-easier-to-install-and-configure-and-a-new-lean-backend/).
4. Kani: [getting started](https://model-checking.github.io/kani/getting-started.html), [repository](https://github.com/model-checking/kani), [2026 paper](https://arxiv.org/abs/2607.01504).
5. Deductive alternatives: [Verus](https://verus-lang.github.io/verus/guide/), [Creusot](https://github.com/creusot-rs/creusot).
6. Temporal modeling: [Specifying Systems](https://lamport.azurewebsites.net/tla/book.html), [TLA+ tools](https://github.com/tlaplus/tlaplus), [Apalache](https://apalache-mc.org/docs/apalache/index.html), [Quint](https://quint-lang.org/), [P](https://p-org.github.io/P/), [Stateright](https://github.com/stateright/stateright).
7. BEAM: [StreamData / ExUnitProperties](https://stream-data.hexdocs.pm/ExUnitProperties.html), [PropCheck.StateM](https://propcheck.hexdocs.pm/PropCheck.StateM.html), [Dialyzer](https://www.erlang.org/doc/apps/dialyzer/dialyzer.html), [Concuerror](https://concuerror.com/) and its [FAQ](https://github.com/parapluu/Concuerror/blob/master/docs/faq.md), [Core Erlang formalization](https://github.com/harp-project/Core-Erlang-Formalization).
8. Rust testing: [Proptest](https://docs.rs/proptest/latest/proptest/), [cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz.html), [Loom](https://github.com/tokio-rs/loom), [Shuttle](https://docs.rs/shuttle/latest/shuttle/), [Miri](https://github.com/rust-lang/miri/), [cargo-mutants](https://mutants.rs/).
9. Mohan, J., et al. (2018). *Finding crash-consistency bugs with bounded black-box crash testing*. OSDI. [USENIX paper and presentation](https://www.usenix.org/conference/osdi18/presentation/mohan). Methodological inspiration for crash-cut qualification, not a direct assertion of cross-platform tool compatibility.
10. Classical formal foundations and additional references are in [the companion theory monograph](Sub_Theory_of_Effectful_Authority.md) and [Authority, Evidence and Effects](Sub_Authority_Evidence_and_Effects.md).

## Final recommendation

Start with Lean + a small temporal model + one executable cross-language trace suite. Pilot the Aeneas/hax extraction path on actual safe sequential Rust, use Kani for the finite-width obligations, and use Proptest/StreamData for the real functional cores. Compose them under a deterministic effect scheduler, add focused raw-protocol fuzzing and critical mutations, and preserve real native custody and crash-cut tests as non-negotiable evidence. Keep every qualification claim scoped to what was actually established.

The success metric is not the number of tools installed or the number of theorems proved. It is a smaller Sub whose most consequential semantic promises have explicit laws, convincing implementation links and physical witnesses, with no unexamined gap between them.
