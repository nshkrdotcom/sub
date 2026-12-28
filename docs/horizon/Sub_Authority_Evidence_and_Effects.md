> This research proposal explores how a caller can tell which operation a receipt belongs to.
> For the implemented contracts, see [the architecture guide](../foundation.md). Formal verification remains future work.


# Authority, evidence and effects

*TECHNICAL MONOGRAPH  /  VOLUME 02*

> Markdown edition of the companion PDF (December 2026). Original text, laws, references and section order preserved; diagrams redrawn inline. PDF page references in this edition identify pages in the original PDF.

A formal-methods reading of Sub’s proposed process-custody architecture.

Why is supervising a subprocess so much harder than calling spawn, reading stdout and waiting for an exit code? Because the interesting object is not a process identifier. It is a contract between independently failing components about who may cause an effect, what evidence exists that the effect occurred, and what obligations remain when evidence is missing.

```mermaid
flowchart LR
  C["Elixir client reducer<br/>coordination + knowledge"] -->|typed commands| O["Rust owner reducer<br/>native semantic authority"]
  O -->|receipts / snapshots| C
  O -->|commit| D["Transactional catalog<br/>persistent admission facts"]
  D -->|commit observation| O
  O -->|effects| E["OS effect adapters<br/>handles + observations"]
  E -->|facts| O
```

**No shadow owner:** the client cannot invent a fact; the catalog is not OS custody.

*Figure 1. The intended architecture: a native owner with a pure transition authority, a replaceable Elixir observer/controller, a transactional catalog, and effect drivers.*

> A central result of the design analysis: purity makes the decisions inspectable; refinement connects those decisions to real execution; evidence determines what may be asserted. None of the three substitutes for the others.

### How to read this study

Each section begins with an operational intuition and then develops the deeper formal concept. The examples are grounded in Sub, but the vocabulary transfers to distributed services, operating systems, storage engines and protocol verification. The companion lawbook defines the proposed normative laws L1–L9. This study explains why those particular laws deserve the proof budget.

Based on the uploaded working tree at base commit 72b0744d21cc94948644c1f50033c9f2b535dcb0 and the proposed greenfield redesign. This is an original technical analysis and specification proposal, not a peer-reviewed paper or completed verification result. References distinguish current repository seams from target architecture. No source modifications or proof execution were performed.

## A process library is a protocol

*01  /  THE SYSTEM AS AN AUTOMATON*

Start with a familiar idea: a state machine has a memory and rules for reacting to inputs.

In a simple counter, the state is a number, an input is increment, and the next state is the old value plus one. A subprocess guardian is the same kind of mathematical object, but its inputs include START, authenticated attachment, OS exit observations, pipe progress and deadlines. Its outputs include receipts and requests to execute effects. Once all inputs are explicit, the transition function is testable without a running subprocess.

```mermaid
flowchart LR
  A["1. Decide: pure transition"] --> B["2. Execute: one effect identity"] --> C["3. Observe: typed completion"]
  C -->|correlate| D["State advances only by reducer"]
  D -->|next step| A
  X["Crash / timeout may cut between stages"] -.-> B
```

*Figure 2. A reducer proposes an effect; the environment performs it; a correlated fact re-enters the reducer. Crashes may intervene between these stages.*

### Deep dive: labeled transition systems and I/O automata

A labeled transition system consists of states and labeled steps. A trace is the ordered history of steps; observable behavior is a projection of that history. Lynch and Tuttle’s input/output automata [1] add a distinction between environment inputs, component outputs and internal actions, making composition a first-class concern. Sub is naturally described by an owner automaton, client automaton, catalog automaton and OS/transport environment. They synchronize on typed events rather than sharing all state.

The pure Rust reducer can be deterministic given the complete supplied input, while the composed system is nondeterministic: the environment decides when an exit is observed, whether a write completes, whether the transport disconnects, and which of several ready events arrives first. A total reducer should define refusal or stuttering behavior for every well-typed adverse input rather than silently assume a convenient order. The OS adapter should not be represented as a magical deterministic oracle.

Repository anchors: native/core/src/lib.rs and owner.rs; native/platform/src/workload.rs next, step, apply_next, dispatch; core/sub_core/lib/sub_core/exchange.ex step/3. The redesign moves semantic composition into the native reducer, not OS handles into the core. Lawbook L1.

## The functional core is a policy interpreter

*02  /  PURITY AND EFFECTS*

Pure computation is valuable because its outcome depends on the explicit arguments, not hidden environmental state.

A functional core need not avoid efficient mutation internally. Rust can update owned structures in place while remaining observationally a pure transition. The requirement is that the transition does not read an ambient clock, open a socket, acquire an OS process, or smuggle semantic decisions through a callback. Elixir’s Client.step/3 already exemplifies this: time, operation identity and monitor reference arrive as facts.

### Deep dive: an effect algebra, not a framework

The output of a reducer can be treated as a small instruction language. An algebraic data type enumerates actions such as CommitSeal, AcquireRoot, ObserveRoot, PollWrite and SendDelivery. Their arguments include exact identity, parameters and preconditions. An interpreter maps those instructions to native operations. Completions inhabit explicit outcome types; they are not merely strings or generic success/error values.

```text
Owner.step : State × Event → State × List Effect
Driver : Effect × World → World × Completion
Next event : Completion(effectId, outcome)
```

This resembles a reified effect system: the program describes effects as data before interpreting them. It is not a claim that the implementation is a free monad, an algebraic-effect handler or an event-sourced system. Those abstractions are unnecessary unless they enable genuine simplification. The essential benefit is an inspectable authorization boundary and a deterministic replay model for policy decisions.

### The difficult detail: linear obligations

Acquisition permits and delivery tickets behave like single-use capabilities. In the mathematical model they may be represented as tokens consumed by a transition; Rust ownership can help encode some local single-use constraints, but cannot by itself prove nonduplication across persistent storage, transport and process restart. A typed completion must match the intended outstanding effect, and the driver must retain custody after physical success before performing fallible registration. These are the premises of the authorization theorem, not consequences of referential transparency.

Anchors: native/platform/src/workload.rs acquire_inner, register, finalize; native/core/src/owner.rs; core/sub_core/lib/sub_core/exchange.ex step/3; native/core/src/lib.rs. Lawbook L1–L2. Further reading: concurrent axiomatic reasoning and inductive proofs [2, 8].

## One semantics; two different representations

*03  /  CONCURRENCY AND REFINEMENT*

The Rust and Elixir cores should be synchronized in meaning, not in their internal fields.

The native owner knows whether a write was admitted and which scope it owns. The client knows which caller requested a write and which validated reply it has seen. Treating these as identical replicas would either require the client to invent owner facts or require the owner to manage BEAM caller bookkeeping. Neither is desirable.

```mermaid
flowchart TD
  C["Concrete execution: Rust + BEAM + effects"] -->|implementation steps| D["Next concrete state: queues, buffers, handles"]
  C -->|projection| A["Abstract state: identity, evidence, debt"]
  D -->|projection| B["Next abstract state: legal semantic transition"]
  A -->|zero or more abstract steps| B
```

*Figure 3. A refinement mapping relates implementation transitions to abstract ones. A queue update or parser step can be a stutter at the semantic level.*

### Deep dive: simulation and trace inclusion

A concrete implementation refines an abstract specification if its observable traces are allowed by the specification. Abadi and Lamport [3] formalize refinement mappings and the role of auxiliary variables. For Sub, choose an abstract state with session identity, accepted intent, attachment authority, custody evidence, stream positions and debt. Concrete state also contains transport buffers, mailboxes, handles and staging data. Map only the semantic facts into the abstract state.

A forward simulation starts by relating initial states. For each concrete step, exhibit zero or more legal abstract steps and re-establish the relation. Some operations need a history witness: an authenticated response may accurately describe an earlier owner state even when the owner has advanced. This is why the client relation includes a bounded observation/correlation state and, in proofs only, a ghost history. It need not equal the current owner projection.

Two independently tested reducers can still disagree at their composition boundary. The correct target is a common message semantics plus preservation of the client/owner relation under delay, stale completion, malformed input and abandonment. Conformance traces should compare normalized results, not raw internal state dumps.

Anchors: core/sub_core/lib/sub_core/{exchange,observation,delivery}.ex; native/platform/src/workload.rs snapshot; native/tests/contracts/frames.json. Lawbook L3–L4. Refinement is stronger than matching test vectors; test vectors are evidence, not universal proof.

## A missing reply cannot settle an effect

*04  /  KNOWLEDGE AND FAILURE*

Imagine that a caller sends START and then its request timer fires. What can it conclude? Very little about the native world.

```mermaid
flowchart TD
  A["History A: START accepted"] -->|reply lost| C["Client observation: timeout, no receipt"]
  B["History B: START not accepted"] -->|not admitted| C
  C --> D["Same observation; different underlying states"]
```

*Figure 4. Two indistinguishable histories at the client boundary. A definite success or definite failure based on the timeout alone would be unjustified.*

In one history, the owner accepted the mutation and the response was lost. In another, the request never reached admission. Both produce the same client observation. If a client unconditionally retries the mutation, it may duplicate an irreversible effect in the first history. If it claims success, it lies in the second. Explicit uncertainty is the only generally sound answer until stronger evidence arrives.

### Deep dive: epistemic indistinguishability

Consider the set of world histories consistent with the messages the client has received. The client knows a proposition only if it is true in every such history. An exact negative START witness can rule out execution; a correlated accepted receipt rules out non-admission but may leave physical completion undecided. A timeout changes what is known about local elapsed time, not what is known about kernel effects. This is a useful operational reading of distributed knowledge [10], without requiring a modal-logic implementation.

Knowledge of past facts can persist while freshness is revoked. After disconnection, “a root was observed running” may remain historically true, but “the root is currently running” is not warranted. Epoch fencing prevents obsolete authority; coherent sequence validation prevents regression of observations. Neither makes a remote snapshot magically current.

This is the classic remote-call failure ambiguity [4]. Sub is not solving distributed consensus: there is one native authority per workload. The general impossibility of perfect failure knowledge in an asynchronous environment explains conservative reconciliation, not a reason to add a consensus system.

Anchors: SubCore.Exchange timeout_result, accept_snapshot, stale; SubCore.Observation.decode; docs/maintenance.md “Mutation identity and reconciliation”; independent_test.exs recovery and stale generation cases. Lawbook L3–L4.

## The seal is a logical fact, not a process

*05  /  CRASH CONSISTENCY*

A database transaction can atomically change metadata. It cannot atomically create an OS process as part of that same commit.

```mermaid
flowchart LR
  A["reserve: charge"] --> B["seal: commit"] --> C["enter: OS launch"] --> D["observe: root acquired"] --> E["settle: evidence"]
  B -.-> F["Possible crash: retain unresolved debt; never replay START"]
```

*Figure 5. A logical seal establishes authorization; physical acquisition and settlement require independent observations.*

### Deep dive: linearization and the crash cut

Linearizability [5] makes a concurrent object behave as if each operation takes effect at a point between invocation and response. A transactional catalog can make reservation admission linearizable under its serialization and failure assumptions: there is a single logical commit that accounts for the identity and quota. It does not make the composite START operation an atomic kernel-and-database transaction. START has separately visible accepted and physical-effect states.

| Crash or interruption cut | Sound conservative interpretation |
| --- | --- |
| Before confirmed seal | No launch may have been authorized; exact refusal or reconcile ambiguous commit. |
| After seal, before observed entry | Retain debt unless exact non-entry evidence authorizes terminal transition. |
| After OS create, before receipt | Custody may exist; never replay launch on this anchor. |
| After exit, before settlement | Root exit alone cannot discharge all scope or persistent obligations. |
| After terminal commit, before removal | Finish only authorized physical reclamation under exclusion. |

The catalog commits logical facts; the reducer still defines when they authorize effects. Transactional storage removes survivor-file inventories and staging logic, not crash reasoning. A3 is a storage refinement contract; A4 is a custody witness contract. A committed seal does not prove acquisition.

Anchors: native/independent/src/admission.rs Phase; native/independent/src/bootstrap.rs; native/platform/src/workload.rs register and acquire_inner; native/independent/src/startup.rs begin_settlement and queue_settlement; docs/maintenance.md record turnover. Lawbook L2 and L8. SQLite/redb selection is intentionally outside the model.

## An epoch is a revocable permission

*06  /  AUTHORITY AND NON-INTERFERENCE*

Session identity says which workload we are discussing. An epoch says which attachment is currently entitled to control it.

Suppose a controller attaches at epoch 7 and starts a write. It disappears, and a replacement attaches at epoch 8. There are now three different questions: can epoch 7 authorize another write, can an already accepted write finish, and can an old delivery response authorize acknowledgement by epoch 8? The answers are no, yes, and no.

### Deep dive: capabilities, fencing and the frame property

A capability is an unforgeable or protected reference that carries authority. Sub’s authenticated attachment is capability-like: identity and credentials establish who can request takeover, and the current epoch fences subsequent mutations. An epoch number by itself is not a secret capability. Authentication, exact identity and currentness all matter. Use separate types for session identity, namespace generation, attachment epoch, local connection generation and operation identity.

Fencing is a safety condition on acceptance: an event originating from the old authority cannot authorize a new effect after revocation. A useful non-interference theorem states that processing a stale command preserves the projection of protected state and emits no protected mutation effect. It may still close a connection, record diagnostics or consume bounded parsing resources. The frame property specifies what must remain unchanged when an unrelated transition occurs.

### Worked trace: accepted work outlives authority

```text
e7: WRITE(op, offset) accepted -> permit p
e7: disconnect; delivery rights revoked
e8: authenticated attach
OS: completion(p) -> update exact receipt
e7: WRITE(newOp) -> reject
e8: query op -> observe completed receipt
```

If a reducer were to reject all completions from a retired attachment indiscriminately, it would lose real progress on an already accepted operation. If it accepted all such messages, it could transfer obsolete authority. The fix is to type the source of an event: attachment-originated command versus internal completion of a previously authorized effect. This is a deeper design seam than simply increasing an integer.

Anchors: native/core/src/owner.rs attach, retire; native/independent/src/local.rs authentication; native/core/src/retention.rs retire_attachment; SubCore.Exchange connection generation and correlation. Lawbook L1, L3, L7.

## Safety is not progress

*07  /  SAFETY, LIVENESS AND TIME*

Safety says that something forbidden never occurs. Liveness says that something desired eventually happens.

If Sub launches a second root from a single admitted START, a finite prefix already demonstrates the safety violation. If it never completes a legitimate cancellation, no finite waiting time alone establishes that it will never complete unless the contract specifies a bound. Alpern and Schneider’s formal treatment [6] provides the conceptual split. We use it to prevent strong safety guarantees from being confused with environmental progress promises.

### Deep dive: invariants, fairness and ranking functions

An inductive invariant is a property true initially and preserved by every allowed step. From those two obligations, induction gives truth for every finite reachable prefix. A conditional liveness proof needs more: a fairness condition for enabled work, or a decreasing ranking function that cannot decrease indefinitely. For example, a finite pending-call queue and scheduled absolute deadlines can bound local dispositions, provided the scheduler actually runs the expiry handler.

| Claim | Necessary condition |
| --- | --- |
| No duplicate launch | Safety; no scheduler fairness needed. |
| No new stale-epoch mutation | Safety; no transport availability needed. |
| Caller receives a disposition | Local scheduler and deadline/caller semantics. |
| Cancellation is observed promptly | Owner can run; dedicated admission; bounded adapter blocking or explicit limitation. |
| Cleanup eventually confirmed | Actual OS scope empties and sound observations eventually return. |

Sub’s absolute grace/force schedule and separate request deadlines express different temporal obligations. A timeout may freeze an unconfirmed final result; it does not convert a live scope into an empty one. A stop command’s reserved scheduling slot avoids ordinary-queue starvation, but it cannot make an indefinitely blocking OS call return. A proof of bounded abstract transitions is not a wall-clock guarantee unless execution-time and scheduling bounds are also justified.

Anchors: native/core/src/lifecycle.rs Grace, Cleanup; native/platform/src/workload.rs next and outbox progress; SubCore.Exchange expire/pump; modified transport_test.exs stop-before-first-reply case. Lawbook L5, L9. See Lamport [7], chapters on liveness and fairness.

## Debt is a conserved quantity

*08  /  RESOURCES AS INVARIANTS*

Resource admission is easiest to reason about when the objects being counted are obligations rather than live processes.

Suppose a namespace can admit 32 resident reservations. A guardian crashes and its lock becomes vacant. If the system decrements the counter automatically, it is assuming that the associated process and scope have vanished. The actual guarantee depends on the OS profile and available evidence. Sub correctly keeps certain vacant reservations charged as debt.

### Deep dive: a resource algebra and ghost accounting

Model a ledger as a finite map from exact identities to nonnegative charges. Adding a reservation consumes capacity; discharging it returns capacity once. Addition of independent disjoint obligations is associative and commutative, so total charges can be computed without depending on enumeration order. This is a resource-accounting algebra; it does not require a full separation-logic framework. The proof may use a ghost map even if a concrete implementation stores optimized counters, but recovery cannot reconstruct actual missing obligations from a ghost variable.

```text
used = sum(charge[id] for outstanding id)
0 <= used <= configured capacity
reserve: checked add a new obligation
discharge: remove exactly the evidenced obligation
```

The target VM-lifetime ledger retains exact local actor and worker obligations when its admission coordinator restarts. Native Independent reservations instead survive in the durable catalog. The two cannot share a discharge predicate: local actor death may end local resource use without ending native custody. Separate metadata-record limits, charged retained-byte reservations and actual allocated memory. A charge budget is not automatically a proof of physical memory or disk usage.

### Why “more recovery” is not always safer

If a catalog is corrupt or the authoritative ledger is genuinely lost, there may be no sound way to determine which obligations remain. A fail-closed admission fence is then a correct outcome, despite poor availability. Restoring the exact ledger makes more recoveries possible; forgiving unknown debt makes the model false. This is the difference between preservation of authority and preservation of a mere count.

Anchors: native/independent/src/admission.rs permits, Phase::charge; native/independent/src/bootstrap/management.rs; apps/sub/lib/sub/runtime/ledger.ex and apps/sub/lib/sub/core/admission.ex. Lawbook L8. Existing native limits: 256 records, 32 resident reservations, 2 GiB reserved bytes; docs/maintenance.md.

## The log is logical; retention is physical

*09  /  ORDERED STREAMS*

A bounded stream may lose bytes, but it must not lose the meaning of its offsets.

```text
Logical stream positions (illustrative, not to scale)
0             ack             earliest               retained end    next
|-- ACKed -----|--- evicted -----|--- retained bytes -----|-- lost tail --|

Delivery rights are per attachment; ACK persists across takeover.
A gap describes unavailable positions, not reconstructed bytes.
```

*Figure 6. Retention is a partial view of an append-only logical stream. Acknowledged and lost intervals remain distinguishable even if their bytes are no longer stored.*

A mathematical stream is a sequence of bytes indexed by natural numbers. The concrete guardian stores only a finite retained window. Its specification can refer to the full sequence as ghost history, permitting a precise statement that delivered bytes agree with the original interval. There is no requirement to store that ghost history at runtime.

### Deep dive: refinement of a bounded representation

For captured output, the abstract produced extent never shrinks. ACK is monotone; retained intervals can shrink by acknowledgement or eviction; a per-attachment delivery frontier records contiguous submitted coverage. The representation relation says that each retained byte equals the abstract byte at its offset. If the interval was evicted or discarded, return a typed gap. If the stream terminated, report an end only at a valid terminal position.

A delivery ticket is a small transactional protocol: preparing a read may copy bytes before eviction, submitting it may advance contiguous coverage, and acknowledgement may release storage. Those are different state changes. The target typed read response should preserve this separation while deleting the unnecessary pair of generic data frame and correlated receipt. On takeover, the old unacknowledged coverage is revoked, not the confirmed ACK.

For input, accepted and confirmed-written offsets similarly separate authorization from physical progress. A bounded receipt history cannot establish all-time deduplication of arbitrary reused IDs at new offsets; refusal of old offsets closes the replay hole within the documented contract. Successful kernel writes still do not prove application consumption: that guarantee belongs to an endpoint that understands the application [9].

Anchors: native/core/src/{retention,input}.rs; native/platform/src/streaming.rs; core/sub_core/lib/sub_core/delivery.ex; native/tests/retention.rs flat-byte oracle. Lawbook L6–L7.

## Factor state, not authority

*10  /  COMPOSITION AND STATE SPACE*

A single transition authority does not require a single enormous match over every combination of state.

The current native core has independent policies for owner lifecycle, cleanup, input, retention and admission. These are useful factors. The redesigned owner reducer should retain their local invariants and own the cross-factor transitions, rather than dissolve the modules into a giant controller. A global state can be a product of small state spaces; only some combinations are reachable.

### Deep dive: relational invariants and non-interference

A local invariant says that the input offsets are ordered. A relational invariant says that acquiring a root requires a sealed admission and that finalization requires terminal stream evidence and root exit. The latter cannot be proved from each factor in isolation: the composition must preserve a relation across factors. This is the reason to centralize semantic transitions, rather than merely extract more pure helpers.

```text
Inv(O) = LocalInput(O.input) AND LocalOutput(O.output)
         AND CustodyMatchesAdmission(O)
         AND FinalRequiresWitnesses(O)
```

Use a rely/guarantee-style decomposition [11]: a component may rely on another component preserving an agreed relation, but it must prove its own guarantee under that rely. The driver relies on the reducer issuing a well-formed permit; the reducer relies on sound driver evidence. Neither may simply assume the end-to-end theorem. Close the compatibility argument by establishing both local obligations and showing that all interleavings maintain the shared invariant. Owicki and Gries [2] give a useful early formulation of interference checks.

### A practical way to control proof size

Define a frame condition for each event: which semantic factors may change? If an ACK leaves acquisition and control untouched, its proof need not re-derive their internals. If two transitions are independent, show that executing them in either order yields equivalent projected facts; if they share a quota, a delivery right or a permit, retain both orders in the model. This is the intuition behind partial-order reduction, not permission to prune inconvenient schedules.

Anchors: native/core/src/{owner,lifecycle,input,retention}.rs and native/independent/src/admission.rs; native/platform/src/workload.rs Workload::finalize, probe_cleanup and acquire_inner. Lawbook L1, L5, L8. The target keeps useful factorization and moves cross-factor authority into Owner.step.

## Choose the smallest model that can fail

*11  /  ABSTRACTION AND COUNTEREXAMPLES*

Abstraction is useful only if it preserves the ability to express the failures that matter.

A model that represents launch as one indivisible successful transition cannot express the crash between a committed seal and a missing acquisition receipt. A model that treats a delivery as one boolean cannot express a prepared response that was never submitted. A model that represents a namespace by its reservation count cannot express discharge of the wrong identity. These are examples of abstractions that erase the very bug the proof is meant to exclude.

### Deep dive: sound over-approximation

For safety, a model can deliberately allow more environment behaviors than the implementation, provided every concrete behavior maps to an allowed abstract one. A proof over that over-approximation then covers all concrete behaviors satisfying the mapping. But widening the environment indiscriminately can make a true property unprovable; weakening the model to omit an adverse order can create false assurance. Choose the abstraction relative to the property being proved [3, 7].

| Keep in the model | Abstract away, unless needed by a property |
| --- | --- |
| Exact identities, generations, epochs, operation commitments | Binary layout, cryptographic implementation, allocator details |
| Seal, permit entry, acquisition and unknown outcomes | Database page format, OS-specific handle representation |
| Accepted/written counts, delivered frontier, ACK, gaps | Actual byte arrays when proving quota only; retain ghost bytes for fidelity |
| Absolute deadlines, enabled actions and outstanding effect identity | Clock implementation and scheduler internals; state their contracts |

A useful counterexample is a sequence of legal abstract transitions reaching a forbidden state. Shrinking it makes the invariant or missing premise easier to understand. If a counterexample is impossible under the real adapter contract, add that justified contract explicitly rather than manually filtering the trace. If it is possible, repair the design. Include positive witness traces so that “no duplicate launch” cannot pass merely because launch was accidentally disabled.

Anchors: native/independent/src/startup/tests.rs acquisition evidence and attachment tests; native/independent/src/bootstrap/tests.rs contention and interrupted turnover; native/tests/retention.rs flat-byte oracle. Lawbook L2, L4, L7–L8.

## Use invariants before sophisticated mathematics

*12  /  THE SHAPE OF A PROOF*

The highest-return proof is usually not a grand theorem. It is a short invariant that makes an illegal transition impossible.

Start with L2. Let a proof-only variable count entries into the launch boundary for one exact session. Initially it is zero. Only one constructor of the transition relation can increase it: consume the valid single-use launch permit. That constructor also irreversibly records consumption. Every other constructor leaves the count unchanged. By induction over trace length, it never exceeds one. The real challenge is establishing that the actual driver and storage transitions refine those constructors.

### A proof by induction, in words

| Obligation | Question to ask the code |
| --- | --- |
| Base case | Does every legal initialization establish zero launches, valid bounds and no stale authority? |
| Inductive hypothesis | Assume every invariant holds before this event. |
| Step case | For each event constructor, show the next state preserves the invariants and emitted effects obey their contracts. |
| Composition | Can an external driver action violate a premise or bypass a constructor? Prove its relation or qualify it separately. |

Lean [8] is appropriate for inductive datatypes, propositions, exhaustive case analysis and proofs by induction. Encode the reachable relation independently of the invariant; never define “reachable” to mean “the invariant already holds.” A theorem over a hand-written model is useful even before code verification, provided its claims are scoped to that model. Reject vacuous theorems by checking that realistic successful and failing traces are representable.

### What not to formalize first

Avoid complete OS semantics, the entire network stack, all database pages, or a theorem per helper function. First prove authority, one-shot launch, observation soundness, immutable final result, interval accounting and debt conservation. Add modular lemmas only when needed. A tiny executable model checker or TLA+ [7] can explore adverse interleavings before investing in general proofs; bounded model checking does not replace induction over arbitrary traces.

Lawbook proof handoff; native/core/src/owner.rs existing generated-order tests; native/tests/retention.rs oracle. Owicki and Gries [2] and Lean [8] provide foundations; Abadi/Lamport [3] explain the refinement step.

## A verified model is not a verified kernel

*13  /  ASSURANCE AND ENGINEERING*

Verification is a chain of justified relationships, and the chain is only as strong as its least-supported seam.

```text
               +------------------------------------+
               | Lean model: invariant preservation |
            +--+------------------------------------+--+
            | Cross-language traces: normalized facts  |
         +--+------------------------------------------+--+
         | Adapter conformance: effect ID, delivery, commit |
      +--+------------------------------------------------+--+
      | Platform qualification: OS custody, privacy, crashes |
      +-----------------------------------------------------+
```

*Figure 7. Assurance stack. Proofs, cross-language conformance, driver contracts and real platform evidence establish different claims.*

The trusted computing base comprises the definitions and assumptions on which a theorem relies. For an end-to-end Sub claim, that includes the modeled semantics, the proof kernel, the correspondence between model and implementation, the effect drivers, authentication, storage and the relevant OS primitives. A proof of the core removes doubt about policy logic within its premises; it does not remove the need to qualify pidfd identity, Windows Job behavior, file privacy or crash durability.

### A disciplined integration workflow

**1. Review the abstract contract.** Approve the lawbook, explicit assumptions, scope and exact linearization boundaries. **2. Simplify the code.** Consolidate owner policy, type effects and completions, and delete storage-format machinery. **3. Prove the model.** Use inductive invariants and compositional lemmas. **4. Check conformance.** Run shared normalized traces through Rust and Elixir with adversarial schedules. **5. Qualify the environment.** Test native custody, committed/ambiguous storage outcomes, actual ACLs, saturation and abrupt failure cuts.

Use property-based tests to generate and shrink counterexamples, with explicit reference oracles where useful. Differential tests must not assume that two matching implementations are correct; both can share the same mistake. Keep independently specified laws as the arbiter. Delete tests about obsolete storage files and generic response-pair machinery, but preserve tests witnessing semantics the replacement still promises.

Anchors: native/core/src/lib.rs; apps/sub/test/core/purity_test.exs; native/tests/contracts/frames.json; native/tests/custody/{linux,windows}.rs; native/independent/src/bootstrap/tests.rs; integration/combined/test_fixtures/mutation_recovery.exs. Current tests were inspected, not newly executed.

## The transferable framework

*14  /  SYNTHESIS*

A reviewer can use the same five questions on any fault-tolerant effectful system.

| Question | Sub-specific answer |
| --- | --- |
| What is the authority? | Native guardian for workload facts; catalog for durable admission; local ledger/client for BEAM obligations and caller state. |
| What is the state? | Explicit semantic state plus separately owned concrete resources. Observations are not copies of all authority. |
| What is the effect? | Typed, bounded authorization with matched completion; irreversible effects have single-use permits. |
| What is the evidence? | Exact identity, authenticated receipt, commit outcome, OS observation, contiguous delivery and ACK, or explicit uncertainty. |
| What survives failure? | Only what its failure domain and evidence justify: committed intent/debt, live native owner state, or exact VM-lifetime obligations. |

### The conceptual payoff

Sub sits at the intersection of programming-language semantics and systems design. Functional purity yields a deterministic transition interpreter. Automata make concurrency and environment inputs explicit. Refinement connects abstract laws to concrete traces. Epistemic reasoning explains uncertain outcomes. Crash consistency gives durable logical facts without claiming physical atomicity. Resource conservation turns admission into an invariant. Temporal logic separates safety from conditional progress.

These concepts converge on one architectural choice: make it difficult to create authoritative facts without the evidence that entitles the system to them. Sub should retain the conservative semantics it already embodies, but require fewer cross-component conventions to maintain them. A complete native transition authority is valuable only if it reduces duplicated policy and produces clearer, smaller review and proof obligations.

> Do not prove the implementation’s incidental complexity. First remove it. Then prove the few laws that explain why the remaining system is correct.

The companion lawbook is the normative handoff for later formalization. This monograph is explanatory; the final post-redesign implementation, adapter contracts and theorem statements require human approval and qualification.

## Primary literature and source map

*REFERENCES  /  READING PATH*

The references below are foundational works, not a claim that any of them has verified Sub.

**[1] Lynch, N. A.; Tuttle, M. R. (1989). An introduction to input/output automata. CWI Quarterly 2(3), 219–246.** [Source](https://ir.cwi.nl/pub/18164). Read for composition, trace semantics and input/output actions.

**[2] Owicki, S.; Gries, D. (1976). Verifying properties of parallel programs: an axiomatic approach. Communications of the ACM 19(5), 279–285.** [Source](https://doi.org/10.1145/360051.360224). Read for auxiliary variables and non-interference in concurrent reasoning.

**[3] Abadi, M.; Lamport, L. (1991). The existence of refinement mappings. Theoretical Computer Science 82(2), 253–284.** [Source](https://doi.org/10.1016/0304-3975(91)90224-P). Read for relations between levels of specification.

**[4] Birrell, A. D.; Nelson, B. J. (1984). Implementing remote procedure calls. ACM TOCS 2(1), 39–59.** [Source](https://www.microsoft.com/en-us/research/publication/implementing-remote-procedure-calls/). Read for binding, remote calls, and failures at the request boundary.

**[5] Herlihy, M.; Wing, J. M. (1990). Linearizability: a correctness condition for concurrent objects. ACM TOPLAS 12(3), 463–492.** [Source](https://doi.org/10.1145/78969.78972). Read for operation-level atomicity and sequential specifications.

**[6] Alpern, B.; Schneider, F. B. (1985). Defining liveness. Information Processing Letters 21(4), 181–185.** [Source](https://doi.org/10.1016/0020-0190(85)90056-0). Read for the safety/liveness distinction.

**[7] Lamport, L. (2002). Specifying Systems: The TLA+ Language and Tools for Hardware and Software Engineers. Addison-Wesley.** [Source](https://lamport.azurewebsites.net/tla/book.html). Read chapters 1–7 for specifications, 8 for fairness, 10 for composition.

**[8] Avigad, J. et al. Theorem Proving in Lean 4. Chapters 7–8.** [Source](https://lean-lang.org/theorem_proving_in_lean4/Inductive-Types/). Read for inductive definitions and machine-checked proofs.

**[9] Saltzer, J. H.; Reed, D. P.; Clark, D. D. (1984). End-to-end arguments in system design. ACM TOCS 2(4), 277–288.** [Source](https://doi.org/10.1145/357401.357402). Read for the limits of lower-layer evidence.

**[10] Halpern, J. Y.; Moses, Y. (1990). Knowledge and common knowledge in a distributed environment. JACM 37(3), 549–587.** [Source](https://doi.org/10.1145/79147.79161). Read for possible-history reasoning about knowledge.

**[11] Jones, C. B. (1983). Tentative steps toward a development method for interfering programs. ACM TOPLAS 5(4), 596–619.** [Source](https://doi.org/10.1145/69575.69577). Read for compositional rely/guarantee reasoning.

### Repository navigation

Start with docs/foundation.md and docs/maintenance.md. Then read native/core/src/{owner,lifecycle,input,retention}.rs and native/independent/src/admission.rs alongside native/platform/src/workload.rs and core/sub_core/lib/sub_core/{exchange,observation,delivery}.ex and apps/sub/lib/sub/core/admission.ex. Finish with their tests and native custody fixtures. These anchors identify the current product separation; proposed research changes are not implied implementation commitments.
