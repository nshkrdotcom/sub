> This research proposal explores how to reason about an effect when its reply is lost.
> For the implemented contracts, see [the architecture guide](../foundation.md). Formal verification remains future work.


# Sub: a calculus of effectful authority

### Trace refinement, epistemic safety, crash consistency, and resource conservation in a dual-language process-custody system

**Technical study — December 2026**
**Status:** proposed architecture; analytical derivations and proof designs, not machine-checked results.

> A process supervisor is not primarily a machine for starting programs. It is a machine for distributing permission to change the physical world, recording evidence of those changes, and managing the obligations that survive incomplete knowledge.

## Abstract

Sub is a useful instance of a general problem in systems computer science: how can a deterministic functional decision procedure control a nondeterministic, partially observable, failure-prone environment without allowing the implementation of an effect to silently become a source of policy? Sub's two cores make the problem unusually clear. Rust owns native process custody; Elixir owns caller coordination and knowledge acquired through authenticated observation. Their consistency is not equality of states, but preservation of a shared observational semantics under composition, interruption, message delay and replacement of a controller.

We develop a mathematical account of the intended post-redesign architecture using labelled transition systems, a typed algebra of effects, affine authorization, epistemic indistinguishability, forward simulation, operation-level linearizability, crash cuts, and vector-valued resource invariants. The treatment identifies the small set of properties from which many local rules follow, including why a lost START reply cannot authorize a second launch, why an expired attachment cannot authorize new work but an earlier accepted effect may still settle, and why finality and resource reclamation must be distinct. Conditional progress is separated from safety. The objective is a compact, auditable semantics that supports mechanization without turning the production system into a proof framework.

**Reading convention.** Every section introduces the operational question before the mathematics. Equations use LaTeX delimiters; diagrams are self-contained Mermaid or ASCII. The companion [Core Laws](Sub_Core_Laws.md) defines L1–L9 and assumptions A1–A7; [Authority, Evidence and Effects](Sub_Authority_Evidence_and_Effects.md) introduces the concepts more gently; [Verification strategy](Sub_Verification_and_Testing.md) turns the theory into an engineering program. This study elaborates those laws, not an independent competing specification.

**Source and scope.** Uploaded `sub(20261221-011028).zip`, working tree at base commit `72b0744d21cc94948644c1f50033c9f2b535dcb0`. Current source paths and symbols are evidence of existing design; names such as `Owner.step`, `Catalog.commit`, and `EffectId` below describe target seams, not an assertion that they exist today. Storage engine selection is open. No source changes, proof execution, or platform qualification were performed. The threat model is Sub's trusted local principal; no hostile same-principal sandboxing, durable byte spool, dead-guardian resurrection, reboot recovery, or containment beyond the actual OS scope is implied.

---

## 1. The object of study: not a process, but a protocol with an environment

An ordinary program is often described as a function from inputs to outputs. A guardian is instead an ongoing conversation with the operating system and a controller. OS exit can happen without a request. A request can time out even when the native effect has occurred. A client can disappear while an Independent workload is still running. A persistent seal can survive a guardian that no longer exists. The meaning of any one message is inseparable from its history.

Let an exact workload identity be $i=(n,s,k)$: namespace, session, incarnation. Bind admitted intent to its immutable anchor $a$, which includes the relevant operation and specification commitment. Let $g$ denote a namespace generation, $e$ an attachment epoch, $c$ a local connection generation, $r$ a request correlation identity, and $p$ an effect permit identity. These are different domains, even if all happen to have integer or byte-string representations. Never infer equality of authority from equality of a diagnostic PID.

| Entity | Semantic responsibility | Does not establish |
|---|---|---|
| Rust owner | Accepted intent, lifecycle decisions, native evidence, stream rights | What a disconnected caller has learned |
| Elixir client | Admission of local calls, their deadlines, correlation and justified observations | Native custody by local inference |
| Native catalog | Persistent identity, admission charges, generation fence, committed phases | Physical process creation or scope emptiness |
| VM-lifetime ledger | Exact local obligations and evidence of discharge | Native cleanup from BEAM process death |
| Effect drivers | Actual process handles, pipe operations, storage transactions, transport submission | Independent authority to invent lifecycle transitions |
| Kernel/environment | External events and facts, subject to qualified adapter contracts | Application consumption of written bytes |

```mermaid
flowchart LR
  U[Caller] --> C[Elixir client reducer]
  C -->|authenticated commands| O[Rust owner reducer]
  O -->|receipts and snapshots| C
  C --> L[VM obligation ledger]
  L -->|observed discharge| C
  O -->|authorized commit| D[Native catalog]
  D -->|commit observation| O
  O -->|authorized effects| K[Kernel and I/O adapters]
  K -->|typed facts| O
  X[External environment] --> K
```

The two execution profiles are different compositions of the same owner semantics. Direct adds the original VM as a lifetime dependency and keeps admission local to that VM. Independent adds persistent native admission and an authenticated replaceable attachment. This is not replication: there is one authority over the workload, not two parties attempting to converge on a jointly written process state.

**Repository anchor.** `native/core/src/{owner,lifecycle,input,retention}.rs`, `native/independent/src/admission.rs`, `native/guardian/src/workload.rs`, `core/sub_core/lib/sub_core/exchange.ex`, `docs/foundation.md`, `docs/maintenance.md`. The current owner policy is already pure in important respects; the proposal moves the composition of its decisions into one transition authority.

## 2. From functions to labelled transition systems

### 2.1 Determinism is a local property, not a global promise

For the target pure Rust core write

$$
\delta_O : O\times E_O\times T \longrightarrow O\times A^*.
$$

Given the same owner state $O$, typed input event $E_O$, and explicit time sample $T$, the transition returns the same next state and finite ordered list of effect authorizations $A^*$. The Elixir side similarly has

$$
\delta_C : C\times E_C\times F \longrightarrow C\times A_C^*,
$$

where $F$ includes clock samples and externally provided identities such as operation and monitor references. Neither reducer must ask a clock, make an OS call, draw randomness or deliver a message as part of deciding. A Rust implementation may mutate an exclusively borrowed state and still implement a pure *semantic* function; referential transparency is a property of its externally modeled behavior, not a requirement for allocating a fresh copy on every step.

Given a trace of inputs $x_1,\ldots,x_m$, define the fold recursively:

$$
(O_j,A_j)=\delta_O(O_{j-1},x_j,t_j),\qquad
\mathrm{run}(O_0,x_{1:m})=(O_m,A_1\cdots A_m).
$$

The fold is deterministic. The arrival order of the inputs, their contents and whether any effect completes are not. The actual system is a **relation** over global states:

$$
S \xrightarrow{\alpha} S',\quad
S=O\times C_1\times\cdots\times C_m\times D\times L\times Q\times W.
$$

Here $D$ is the catalog, $L$ the local ledger, $Q$ the pending transport/driver work, and $W$ the physical world. Clients may be created and retired, so the finite tuple of clients is better understood as a bounded map. Actions $\alpha$ include commands, transport delivery, deadline, transaction commit, OS observation and crash. Some change only one component, some synchronize multiple components. A driver completes one action; the reducer later consumes its observed result. Do not collapse those steps.

This is the style of I/O automata [1], useful because composition makes input actions explicit and separates observable behavior from internal steps. In a fully input-enabled automaton a malformed or stale input still has a defined transition: refuse, quarantine or stutter, rather than declaring inconvenient inputs impossible. The admissible *environment* may be restricted by documented contracts (for example, the OS is not adversarially fabricating a root-exit observation); the protocol cannot assume every inbound byte is already valid.

### 2.2 Safety via inductive invariants

For a predicate $I(S)$:

```math
\begin{aligned}
&\forall S\in Init.\ I(S),\\
&\forall S,S',\alpha.\ I(S)\land S\xrightarrow{\alpha}S' \Rightarrow I(S').
\end{aligned}
```

Then $I$ holds for every state reachable by a finite trace. Proof: induction on trace length. The hard part is discovering an invariant strong enough to be preserved by *every* action, not the induction itself.

For example, `launch_entries <= 1` is a desired theorem. It may not be inductive by itself: an arbitrary state with one past entry and an apparently valid new launch permit satisfies the count, yet allows a second entry. Strengthen it to describe the relationship between entry history, phase and permit possession. That strengthened statement rules out the spurious starting state and makes the proof routine.

A trace-level property can often become a state invariant using *ghost state*: a mathematical counter or history that records prior actions but is absent from production memory. Auxiliary variables used in this way must not constrain the real system to convenient executions [2, 3]. An infinite proof history does not imply an infinite runtime log.

**Current seam.** `SubCore.Exchange.step/3` already reduces inputs and pumps pending effects. The native `OwnerPolicy` and independent core modules contain rules, but `native/guardian/src/workload.rs::Workload`, `next`, `apply_next`, and `dispatch` currently compose them with shell state. The goal is to make the semantic transition system complete, not to prove a small helper while omitting the effects it authorizes.

## 3. Effects as an algebra of authorized requests

### 3.1 A functional core is an interpreter, not a bag of callbacks

One mathematical description of an effectful program is a term constructed from pure values and operations. An illustrative grammar is

$$
P ::= \mathrm{return}(v) \mid \mathrm{perform}(op, k),
$$

where $op$ names an external operation and $k$ is a continuation that consumes its result. This is closely related to free monads, algebraic effects and interaction trees [4]. It lets us reason about an effect symbolically without executing it. In Sub, the continuation need not be a closure or an actual free-monad implementation: a typed pending-state variant plus the next `step` serves as an explicit, inspectable continuation. That representation is often cheaper and easier to audit in both Rust and Elixir.

Example target signature:

```rust
// Schematic target vocabulary; not current repository types.
enum Effect {
    CommitSeal { permit: PermitId, anchor: Anchor },
    AcquireRoot { permit: PermitId, intent: AdmittedIntent },
    SignalScope { permit: PermitId, strength: Control },
    SubmitDelivery { permit: PermitId, ticket: DeliveryTicket },
    CommitSettlement { permit: PermitId, witness: SettlementEvidence },
}
// Typed completions carry exact identity and effect-specific observations.
```

An effect declaration must tell the driver what it is allowed to do, not ask it to decide what seems appropriate. For a signal, the owner chooses semantic control strength; the adapter chooses the safe platform invocation. A driver is allowed to make mechanical decisions (how to poll, how to preserve a handle, whether the call actually entered) but not to upgrade those to semantic facts outside the reducer.

### 3.2 Affine permissions and the single-use rule (L1)

Treat authorization as an affine resource: it can be used at most once, or explicitly discarded. It need not be used exactly once. This corresponds to the difference between affine and linear use. It is a more accurate vocabulary than “exactly once effect execution.”

Let $Auth_h$ be the set of permits emitted along trace prefix $h$ and $Used_h$ the set of single-use permits already entered. Let $kind(p)$, $owner(p)$ and $args(p)$ be immutable bindings. For every physical entry action $Enter(p,x)$:

$$
p\in Auth_h\setminus Used_h \land x=args(p) \land validAtEntry(p,h).
$$

Then $Used_{h+1}=Used_h\cup\lbrace p\rbrace$. A `Complete(p,o)` action is accepted by the reducer only when $p$ identifies a still-relevant authorization and $o$ lies in its typed outcome relation. Completion may be duplicate, stale, genuine late, or ambiguous; the state machine must distinguish the cases. If a capability is issued for a read-only observation or idempotent reconciliation, its retry semantics belong to that operation, not to a generic retry policy.

Important: `validAtEntry` is effect-specific. For a queued but unaccepted client command, current epoch matters. For an already accepted native operation that survives detachment, its permit binds the native session and operation, not the continued existence of the caller. Revocation may withdraw permits that have not entered where the contract allows it; it cannot undo physical entry.

```text
            semantic boundary                    physical boundary
  step ──► authorized(p) ──► queued(p) ──► enter(p) ──► complete(p, fact)
           │                                  │                │
           └─ withdraw if still unentered     └─ no undo       └─ step
               and policy allows it              by timeout
```

The proof-level resource need not be exposed as an elaborate runtime trait. Rust's move semantics can assist with local permit ownership, but a process crash or serialized ID crosses the scope of the Rust type system. One still needs the trace invariant and durable authority where necessary. Iris-style resource algebras and separation logic [5] offer formal tools for exclusive ownership; for this system a small set of ghost permits suffices for the first proof. Avoid adopting a separation-logic framework just to reason about ordinary pure maps.

**Design corollary.** A permit identity must be allocated at the decision boundary, or injected as a unique fact and recorded there. No driver may synthesize a fresh permit on retry. On the completion path a correlation check is required before policy mutation, not after it.

**Existing anchor.** `Workload::register`, `acquire_with`, `acquire_inner`, `finalize` in `native/guardian/src/workload.rs`; `OwnerPolicy::enter_launch`, `complete_launch` and `freeze` in `native/core/src/owner.rs`. The important acquisition regression in `native/independent/src/startup/tests.rs` is `acquisition_evidence_failure_after_acquisition_settles_real_root`.

## 4. Acquisition: at-most-once entry, not exactly-once execution

START is the canonical irreversible operation. Separate admission of a logical intent, durable authorization (Independent), physical entry, observed custody and the reply. The question is not whether the request arrives once but whether a second physical launch becomes possible for the same exact identity.

### 4.1 A small invariant with a large consequence (L2)

Let $N_i(h)$ count entry into the native OS launch boundary for identity $i$. Let $U_i$ be the unique unconsumed launch right, if issued. Define $sealed_i$ as the logical one-time seal (confirmed committed seal in Independent). A useful strengthening is

$$
N_i\in\lbrace 0,1\rbrace,\qquad U_i\in\lbrace 0,1\rbrace,\qquad N_i+U_i\le1,
$$

and

$$
U_i=1\Rightarrow sealed_i\land exactIntent_i\land \neg retired_i.
$$

One more phase invariant is needed: the identity's launch right may be minted only once and never re-created from a retired, entered, unresolved or already sealed-and-spent history. Otherwise $N+U\le1$ would not tell us that a withdrawn permit cannot be minted again in violation of the intended one-time admission protocol. A ghost `issuedEver(i)` or an irreversible lifecycle discriminator can encode this. The proof must span process replacement and recovery, not just one `OwnerPolicy` object's lifetime.

Entry consumes $U_i$ and increments $N_i$ in the abstract transition; the concrete driver must implement this with a single-use entry boundary. It does not mean the reducer knows the entry occurred at the exact time of the syscall. A durable seal is deliberately sufficient to preserve debt through a crash, not proof of actual entry. A dead owner cannot use the seal as a restart token.

| Action | $N_i$ | $U_i$ | Explanation |
|---|---:|---:|---|
| Reserve/prepare | 0 | 0 | Capacity held, no launch right yet |
| Confirm seal and grant | 0 | 1 | Exact admitted intent only |
| Enter | 1 | 0 | One physical launch attempt |
| Receive success / negative / uncertain outcome | unchanged | 0 | Report evidence, not a new permission |
| Takeover, timeout or reply loss | unchanged | unchanged | No minting |
| Recovery with unresolved seal | unknown to observer | no new right | Retain debt; do not replay START |

Thus every allowed trace satisfies $N_i\le1$. The statement does **not** say a process was created, ran a user instruction, accepted input, or cleaned up. Different physical executions may all project to the same legal logical state.

### 4.2 Crash consistency and the atomicity gap

For an Independent reservation a durable transition precedes acquisition. Use $Seal(i)$ for a logical transaction and $Enter(i)$ for the physical boundary. The safety property is an ordering constraint:

$$
Enter(i) \Rightarrow \exists j \lt k: trace[j]=CommittedSeal(i),\ trace[k]=Enter(i).
$$

It is not a claim that `CommitSeal; AcquireRoot` is one atomic transaction. No SQLite/redb transaction can include native process creation as a rollbackable database write.

```mermaid
sequenceDiagram
    participant O as Owner reducer
    participant D as Catalog driver
    participant K as Kernel
    O->>D: Seal exact admitted anchor
    D->>D: Commit transaction
    D-->>O: Confirmed commit observation
    Note over O,K: Crash here: seal committed. Recovery cannot authorize another START.
    O->>K: Single-use acquire permit
    Note over O,K: Crash here: effect may have entered. Debt survives.
    K-->>O: Exact custody observation or classified failure
    Note over O: Report only evidence. Do not infer from absence of reply.
```

Consider three crash cuts:

1. **Before seal commit:** if the transaction definitively did not commit and the OS boundary never became enabled, negative evidence may be possible under the reservation protocol's exclusion rules.
2. **After commit, before confirmed acquisition:** the durable state conservatively records authorization, but cannot say whether an external effect occurred. Even a vacant owner lifetime lock is not evidence of no execution.
3. **After root acquisition, before registration or reply:** the driver must preserve exact custody before fallible registration. The absence of a successful reply cannot erase custody.

Recovery is a relation $Recover(d,w)$ returning allowed logical states from persistent state $d$ and available evidence $w$. The requirement is that every allowed recovery preserves the safety invariants. It may be deliberately less informative than pre-crash state. For an ambiguous commit, neither treating the seal as confirmed to launch nor treating it as absent to release is safe until reconciliation.

Crash Hoare logic [6] is an instructive conceptual framework: a specification has both a normal postcondition and a crash postcondition, together with a recovery procedure. For Sub, the crash postcondition must explicitly retain debt where physical acquisition cannot be excluded. This is why a transactional catalog is useful but not sufficient.

**Code anchors.** `native/independent/src/admission.rs::Phase`, `native/independent/src/bootstrap.rs::Reservation::seal`, `Workload::acquire_inner`; `native/independent/src/bootstrap/tests.rs`, `native/independent/src/startup/tests.rs`, Independent recovery conformance. A catalog redesign can delete inventory-publication machinery while preserving this law verbatim.

## 5. Epistemic semantics: what does the Elixir side actually know?

### 5.1 Indistinguishability is the right formal tool (L4)

The client sees a sequence of local events and messages, not the entire global state. Let $obs_C(h)$ be its observation of a possible legal history $h$. Define

$$
h\sim_C h'\quad\iff\quad obs_C(h)=obs_C(h').
$$

The client's possible-world set is $K_C(h)=\lbrace h'\mid h'\sim_C h\land h'\text{ legal}\rbrace$. It *knows* a proposition $P$ precisely when

$$
\mathcal{K}_C P(h)\quad\iff\quad\forall h'\in K_C(h).\ P(h').
$$

This standard interpreted-systems idea [7] is useful even if we never implement an epistemic model checker. It formalizes the intuition that a timeout after possible submission has no right to establish an authoritative effect outcome.

```text
History A: submit START -> owner accepts -> enters -> reply lost -> timeout
History B: submit START -> no native admission                 -> timeout
Client:    same local timeout / missing receipt in both histories
```

Let $P$ mean "the launch boundary was entered." It is true in A, false in B, so neither $\mathcal{K}_C P$ nor $\mathcal{K}_C\neg P$ follows. A third value in the result vocabulary is not an implementation inconvenience; it is a logically necessary output. To report a definite refusal, the client must have stronger evidence such as a proven not-submitted boundary or a matched authoritative negative witness.

This is an impossibility argument, not a probabilistic prediction about which history is more likely. No amount of local retry logic distinguishes those histories without new evidence. RPC literature has long separated transport retransmission and operation execution [8]. Sub is implementing the local-process analogue of that problem.

### 5.2 Knowledge of a past fact is different from current truth

Suppose the owner projects `Running` at version $v$, the client accepts that snapshot, and the root exits before the caller asks for status. The client can know that the owner had a valid running observation at $v$. It does not thereby know that the root is currently running.

Define $project(O_v)$ as the canonical snapshot at a particular semantic observation point $v$. The observation-soundness contract is

$$
Return_C(i,\sigma)\Rightarrow\exists v.\ Produced_O(i,v,\sigma)\land Accepted_C(i,v,\sigma).
$$

`Accepted` includes correct authentication, epoch, connection generation, operation correlation where required, and coherent structural validation. It is important to quantify over a **whole** snapshot: independent field-wise maxima can construct a tuple that never existed in the owner. Equal sequence numbers need equality only for fields specified to be versioned by that sequence; live fields with independent observations need an explicit contract. A stale event can release its notification obligation without replacing a newer cached snapshot.

With perfect recall, knowledge of a fixed *historical* proposition can only strengthen as observations exclude possibilities. Knowledge of changing *current* propositions need not be monotone. A production bounded client also forgets history, so it may lose knowledge. Do not falsely assert a globally monotone knowledge lattice for every field. Represent immutable observations, freshness and uncertainty explicitly.

**Proof pattern.** Define a relation $R(C,h)$ stating that each retained owner-derived fact has a valid witness in the history and every pending caller/transport token is coherent. Show that caller events do not invent owner facts, accepted messages supply witnesses, rejected messages supply none, and timeout/disconnect update knowledge without converting possible submission into definite refusal. Derive public-result soundness from $R$.

**Repository anchor.** `core/sub_core/lib/sub_core/{exchange,observation,delivery}.ex`, `SubCore.Exchange.step/3`, `accept_snapshot`, `timeout_result`; `native/guardian/src/workload.rs` snapshot construction; `native/tests/contracts/frames.json`. The test for an older event releasing its window without replacing a newer reply is a concrete witness of the distinction.

## 6. Revocable authority and non-interference

A session names an object. An epoch names a holder of a revocable permission to command that object. A connection token names the transport. A request ID names a request. An effect permit names an already authorized act. Mixing these domains is a major source of confused authority.

For attachment-originated acceptance write

$$
Accept(i,e,m)\Rightarrow Authenticated(i,e,m)\land Current_i=e\land Allowed(m,O_i).
$$

Epoch issuance is strictly increasing without wraparound; if the representation exhausts its range, fail closed. An authenticated takeover changes the current epoch, not the identity or the truth of prior effects. New command acceptance for the retired epoch becomes impossible. Old completions from already accepted effects may remain valid because their permit is a different authority. On the client side, a retired connection cannot complete the new caller's request even if its numeric request counter happens to coincide.

A useful restricted **non-interference** property (not a secrecy claim): for two histories differing only by injection of rejected, stale attachment commands, their owner *authority projection* after each matched legitimate action should be identical, apart from allowed operational effects such as error replies, counters or termination of an invalid attachment. This is stronger than just checking a stale command returns an error. It requires that it not create an input write, change control strength, grant output ACK rights, or authorize a START. State the projection and permitted exceptions before asserting this equivalence.

A genuine old completion is intentionally not in the class of stale commands. Do not discard positive custody evidence simply because the epoch that initiated the accepted action is gone. This distinction is a direct application of non-interference at the authorization boundary rather than at the origin label alone.

**Not a distributed consensus protocol.** Epochs are locally issued by the single owner. Namespace generation is a separate fence for *new admissions*; a live reservation can survive generation turnover. Neither is a ballot for choosing the authoritative guardian among replicas. The model should not need Paxos, CRDT convergence or common knowledge of a replicated state.

**Code anchors.** `native/core/src/owner.rs::{attach,retire}` and the attachment orchestration in `native/guardian/src/workload.rs`; `native/independent/src/local.rs` authentication, `SubCore.Exchange` connection correlation, `native/core/src/retention.rs::retire_attachment`. Inspect exact identity binding, not only the increment operation.

## 7. Refinement: the right meaning of synchronized Rust and Elixir

### 7.1 The commuting square

Let $A$ be an abstract semantic transition system: admitted intent, evidence, resource debt, accepted input intervals, output rights, public observations. Let $P$ be a concrete implementation state including queues, packet fragments, cached observations, OS handles, database rows and timers. Define a relation $R(P,A)$; where a total mapping exists, use $\pi:P\to A$. We want

$$
R(p,a)\land p\xrightarrow{x}p'\Rightarrow\exists a'.\ a\overset{\mathrm{vis}(x)}{\Rightarrow} a'\land R(p',a').
$$

Here $\Rightarrow$ permits zero or more abstract internal steps plus the corresponding visible action where one exists. If `vis(x)` is silent, the abstract state may stutter. Concrete initialization must relate to abstract initialization, and visible events must be preserved in order. Under these obligations, finite concrete traces are contained in the abstract traces. Infinite-trace/liveness refinement needs more than finite safety simulation: prevent divergence or establish fairness correspondence [3, 9].

```mermaid
flowchart TD
  P[Concrete before] -->|queue, parse, driver, reducer| P2[Concrete after]
  P -->|relation R| A[Abstract before]
  P2 -->|relation R| A2[Abstract after]
  A -->|matching semantic action or stutter| A2
```

Some mappings need history variables to remember a past linearization point or prophecy variables to account for an already determined but not-yet-revealed abstract choice [3]. Use such variables only if required; explicit effect phases often remove the need for clever auxiliary state. A relation is preferable to forcing a mapping when more than one abstract state legitimately corresponds to incomplete concrete evidence.

### 7.2 Two different projections, not a code port

For the owner, prove transition refinement from the native implementation to owner semantics. For the client, prove observation and coordination refinement from its state into a contract involving authorized historical owner facts. The relation is not $C=O$; it is roughly

$$
R_{CO}(C,O,h) = validClientTokens(C)\land justifiedFacts(C,h)\land consistentIdentity(C,h)\land I_O(O).
$$

The relation can hold while the owner's live state changes. A client may contain a subset of older owner information, local requests not yet submitted, and expired caller obligations. None of these should exist in the native state merely to make fields equal.

The wire contract is an intermediate semantics $M$. Define native encoder and Elixir decoder obligations (and reverse direction for commands) over well-formed values:

$$
dec_C(enc_O(m)) = norm(m),\quad m\in WellFormed_M.
$$

The corresponding language-specific encoders need not generate identical JSON object ordering except for byte-level commitments specified by the protocol. Malformed input is a separate totality obligation: reject without authority-changing effects, maintain bounds, and never let an invalid correlated response advance an unrelated request. Exact raw START commitment is different from normalized semantic equality; prove and test both.

### 7.3 Why refinement is worth the effort

Refinement allows a catalog migration, buffer implementation change, new driver scheduling arrangement or direct-correlated read response to change concrete mechanics while preserving the semantic contract. It makes architectural deletion safe: tests of discarded implementation details need not survive if the replacement independently establishes the abstract property. It also makes change expensive in the right place: a public semantic change must explicitly update the law rather than accidentally leak out of a shell convention.

**Code anchors.** `native/wire/src/protocol.rs`, `native/wire/src/spec.rs`, `native/interaction/src/lib.rs::credit`, `apps/sub_ind/lib/sub_ind/runtime/connection.ex::reply`, `SubCore.Delivery.parse`, shared `native/tests/contracts/frames.json`. These are current native frame seams; the proposed typed transaction model changes concrete messages, not the semantic observations the laws require.

## 8. Linearizability and the limits of a transaction

A concurrent object is linearizable when its operation history can be extended by permitted responses to pending invocations and reduced to a legal sequential history that preserves real-time precedence of nonoverlapping completed operations [10]. The word "extended" matters: a missing response is not necessarily an aborted operation.

Sub has plausible local linearization points. Reservation admission linearizes at a catalog transaction (or an exact local ledger transition). Accepting START or WRITE linearizes at the authoritative semantic acceptance step. A successful cancellation request records the monotone control request at its acceptance point, not at process termination. A confirmed input-written count is an observation of effect progress, not admission. An ACK linearizes at the authorized acknowledgement step, not at the caller's receipt of a reply.

| Abstract operation | Candidate point | Not implied |
|---|---|---|
| Reserve identity | Committed admission transaction | Process exists |
| Seal | Confirmed logical commit | Launch entered |
| Accept write | Atomic append of accepted interval | Bytes physically written |
| Accept kill | Owner control escalation | Scope empty |
| Freeze final | First legal freeze transition | Durable settlement succeeded |
| Settle reservation | Commit with matching discharge evidence | All historical observations become current |

Do not demand that every public method be linearizable against a fictional instantaneous OS process object. `run` spans multiple effects; `await` observes asynchronous finality; status may be an explicit historical snapshot; a timeout may have an uncertain outcome. The proper sequential specification includes these outcomes and the intermediate events. In a history checker, an uncertain return is not treated as evidence of an absent mutation. The test oracle must allow the corresponding hidden operation to have happened if legal.

Durable linearizability is a stronger property about the survival of linearized operations through a specified crash model [11]. Apply such reasoning to committed catalog transactions within the qualified storage fault model, not to the whole process-plus-database system. Sub excludes reboot resurrection and does not persist stream bytes. The fundamental safety obligation is that a recovered metadata state never authorizes duplicate acquisition or premature discharge; it need not reconstruct all pre-crash volatile facts.

## 9. Lifecycle as monotone evidence and immutable decisions (L5)

A single enum named `Status` is tempting and often insufficient. Native authority carries several partially independent dimensions:

$$
O_i = A_i\times C_i\times X_i\times S_i\times F_i\times D_i\times\cdots
$$

$A$ = acquisition evidence, $C$ = control, $X$ = observed root exit, $S$ = stream terminality, $F$ = frozen final, $D$ = durable settlement. These are related by invariants, not synonyms. For example, `final != None` can coexist with unresolved durable settlement.

For control use the chain $None \lt Cancel \lt Kill$ with $c'=\max(c,requested)$ whenever a new control request is accepted. The first termination reason is selected by the policy, accounting for exact exit observation, and is not arbitrarily overwritten by stronger control. Absolute deadlines for an episode are fixed; unrelated observations or repeated close/kill do not restart grace.

For finality, a single-assignment cell has the order $\bot\preceq Final(f)$; different finals are incomparable. For the normal acquired workload path:

$$
Freeze(f)\Rightarrow RootExitObserved\land AllCapturedStreamsTerminal\land Cleanup\ne Pending.
$$

That permits a final explicitly marked cleanup-unconfirmed if the cleanup policy has exhausted its budget. A negative acquisition result follows its own path; it does not fabricate an exit observation. After freeze, $F'=F$ under ACK, attach, status, later positive cleanup, and settlement. The live cleanup observation may improve from unconfirmed to confirmed, while the frozen result remains an accurate record of the terminal decision at its original time.

```text
                 root exit observed
                          |
    stream EOF / terminal + cleanup decision (confirmed OR unconfirmed)
                          |
                     freeze Final --------> immutable public result
                          |
             later positive cleanup witness
                          |
                 durable settlement ------> may discharge debt
```

This resembles a product of information orders, but not every field is monotone in one global lattice. A live attachment becomes retired, a retention window moves, and current knowledge can weaken. Prove monotonicity only for explicitly ordered projections: accepted offset, written prefix, control strength, epoch issuance, frozen final, and relevant persistent phase transitions. Sub is not a join-semilattice replicated datastore.

**Code anchors.** `native/core/src/owner.rs::freeze`, `stop`, `observe_exit`; `native/core/src/lifecycle.rs::Grace`, `Cleanup`; `native/guardian/src/workload.rs::finalize`, cleanup probes. `independent_final_retained_while_settlement_pending` exercises the key separation.

## 10. Resource algebra: debt, escrow and bounded physical storage (L8)

The important accounting unit is the obligation, not a process currently visible in a process list. Let $J_d$ be the set of outstanding obligations in domain $d$. Each has a nonnegative weight vector $w(j)$ containing slots, retained byte allowance, and any other explicitly limited resource. Let $B_d$ be its budget. The invariant is componentwise:

$$
Q_d=\sum_{j\in J_d}w(j) \le B_d.
$$

Equivalently, for free capacity $F_d=B_d-Q_d$, $F_d+Q_d=B_d$. Reserve transfers weight from free capacity into an exact identified obligation. Authorized shrink/release transfers it back. Replacing an observer, losing a record in volatile memory, or observing a vacant lock is not a transfer. A poisoned ledger means the implementation cannot prove the exact obligation set; it cannot initialize $Q_d=0$ from that ignorance.

This is closely related to escrow and separation algebras: resource pieces have owners, and valid composition respects a global capacity. No need to implement an accounting monoid library. The important move is to require explicit identity and discharge evidence on every decrement.

Three domains must not be merged:

- **Independent native custody debt.** Persistent Reserved and Sealed obligations remain charged when custody is unresolved. A genuinely vacant Prepared reservation may have a justified negative transition under exclusion and protocol rules; a terminal settled record still requires authorized physical reclamation before the applicable resources can be released.
- **Direct native custody debt.** VM-local reservation is charged before exposure; actor/port loss does not prove native cleanup. Exact negative or positive terminal witness can discharge according to the contract.
- **Independent local client resources.** Local actor and transport worker have BEAM-observable lifetimes. Their exact exits can discharge local credit while the native Independent obligation persists. These are different ledgers, not contradictory accounting.

### 10.1 Induction and concurrent admission

A reserve step checks $Q+w\le B$ and atomically records the obligation; a discharge checks identity and authorized evidence and subtracts its weight exactly once. A generation turnover either retains or marks for authorized reclamation existing obligations. All other steps preserve the sum. This is a short inductive proof at the abstract transaction boundary.

If two concrete processes both read $Q$ and independently decide that $Q+w\le B$ without atomic exclusion, the proof does not apply. The catalog transaction must serialize the read-check-insert operation, not just atomically write each row. This is a refinement obligation of the storage adapter. A transactional library buys a mature mechanism; it does not choose the correct transaction scope.

### 10.2 Logical vs physical bounds

A proof of $retainedBytes\le B$ is not a proof of memory use $\le B$. Physical use includes retained pages, allocator slack, prepared delivery copies, queues, stack/heap overhead, database cache and journal/metadata. A useful separate bound has the form

$$
M_{accounted}\le B_{retained}+B_{prepared}+B_{queues}+B_{metadata}+\epsilon_{alloc}.
$$

Each term needs a declared bound and measurement or proof at the appropriate layer. Total process RSS is not exactly the sum of logical payload sizes. Checked arithmetic and fixed-width conversions belong here: use natural numbers in the abstract proof, then show each representable runtime update respects machine-width bounds. Elixir's arbitrary precision integers must not cause the wire contract to accept values outside native widths.

**Code anchors.** `native/independent/src/admission.rs`, `native/independent/src/bootstrap.rs::reserve_with_byte_limit`, `Reservation::try_transition`; `apps/sub/lib/sub/runtime/ledger.ex`, `Sub.Core.Admission`; `native/core/src/retention.rs::allocation_bound`. The VM-lifetime ledger preserves exact bounded rows across its coordinator restart. Native Direct uncertainty remains charged to the original identity. Destruction of the VM ends that local storage failure domain; it does not create native cleanup proof.

## 11. Stream semantics: abstract logs, interval rights and bounded replay

### 11.1 Input is an ordered append protocol (L6)

Let $a$ be the accepted extent, $w$ the confirmed-written extent. $0\le w\le a$ and both are nondecreasing. New input with expected offset $o$ and length $\ell>0$ is accepted only if $o=a$, input admission is open, the pending write constraint permits it, and arithmetic/size checks pass. Its accepted interval is $[a,a+\ell)$ and $a'=a+\ell$.

For the ghost ordered sequence of accepted intervals $I_1,\ldots,I_m$, prove

$$
I_j=[b_j,b_j+\ell_j),\quad b_1=0,\quad b_{j+1}=b_j+\ell_j,\quad a=\sum_j\ell_j.
$$

A completion with matching pending identity and valid positive count $k$ advances confirmed written progress by $k$, with $k$ no larger than that pending remainder. Replayed retained operation identity (including offset, length and digest) returns its existing receipt without extending $a$. A conflicting replay refuses. If the old receipt is evicted, its old offset still cannot append because it is less than $a$. The bounded history cannot prove global uniqueness of arbitrary operation IDs reused at new offsets; don't specify that stronger contract.

For an uncertain physical write, the confirmed prefix remains a lower bound on known written bytes. A possible unknown suffix is not freely retryable. CLOSE_STDIN is a monotone closure request, not necessarily immediate physical closure; accepted work may drain before closure. The end-to-end argument [12] matters: successful kernel write is not evidence that an application consumed or acted on those bytes.

### 11.2 Output is a partial view of a logical append-only log (L7)

For a channel let $P$ be a ghost byte string of produced output and $n=|P|$. Store only the bounded retained view. Let $a$ be ACK, $f_e$ the contiguous submitted delivery frontier for the current attachment $e$, and $R\subseteq[0,n)$ the retained positions. The core law is

$$
0\le a\le f_e\le n.
$$

Every `Data(i,j,b)` must have $b=P[i:j]$ (exact bytes); every typed `Gap(i,j)` reports known unavailability of that interval rather than fabricating bytes. At the contract's defined observation/preparation point a gap must be justified by retention semantics; later eviction of prepared data does not change that immutable response. An `End` observation requires terminality and a valid terminal cursor. No new retained bytes are implied by a gap.

Preparation reserves a ticket and an immutable data/gap/end response; it does not advance $f_e$. On the exact successful submission boundary, if the delivery covers the next contiguous interval (or overlaps in the contract's allowed way), advance the frontier to reflect that coverage. ACK may then advance within $[a,f_e]$. On retirement, reset $f_{e'}=a$ and invalidate the former epoch's outstanding ticket rights. The old ACK stays monotone; the epoch-scoped frontier need not be globally monotone across epochs.

```text
n: produced extent   a: acknowledged   f: submitted frontier in this epoch

0              a                  f                           n
|-- discharged --|-- eligible ACK --|-- not yet ACK eligible --|

Retention can overlap these regions or have gaps; it is not the frontier.
After takeover: same a and n, new f := a, old pending ticket invalidated.
```

A prepared frame may be canceled, may survive eviction due to its own copy, or may complete while attachment changes. The effect completion and epoch binding must make those outcomes explicit. Submission to the designated transport boundary is not proof that an application received every byte; a gap can be acknowledged as an observed loss interval. In the target typed correlated response protocol, framing and receipt details may change, but the semantic delivery boundary and rights must remain.

For two channels $R_o,R_e$ under the shared quota $B$, $|R_o|+|R_e|\le B$. `block`, `drop-oldest` and `terminate` differ in how they manage progress and loss; all must satisfy fidelity and accounting. An abstract flat-byte oracle can store the entire small test trace; production retains only bounded windows. A simulation relation between the logical log and page-backed retention is an appropriate proof/test target.

**Code anchors.** `native/core/src/input.rs::{admit,advance,stop,close}`, `HISTORY`; `native/core/src/retention.rs::{prepare,settle,acknowledge,retire_attachment,append}`, `native/tests/retention.rs::deterministic_drop_and_ack_sequences_match_flat_byte_oracle`. These are excellent model-based verification targets because their logical semantics can be expressed independently of page layout.

## 12. Time, fairness and the difference between safety and progress (L9)

Safety excludes bad finite prefixes. Liveness requires that something good eventually happens [13]. In linear temporal logic, $\Box P$ means always, $\Diamond P$ eventually, and $P\leadsto Q$ abbreviates $\Box(P\Rightarrow\Diamond Q)$. Let `AcceptedStop` and `StopDisposition` denote a valid stop and a defined terminal response/disposition. A candidate conditional progress statement is

$$
(A_{live}\land Fair\land RespondingEffects)\Rightarrow (AcceptedStop\leadsto StopDisposition).
$$

For the client, the analogous law is that every admitted live local request eventually receives one terminal disposition (result, refusal, abandonment or explicit uncertainty), under the relevant scheduling, deadline and delivery premises. The safety half is unconditional with respect to fairness: terminal caller disposition is single-use, and request expiry cannot extend an owner effect deadline or discharge native debt. Here `StopDisposition` is not synonymous with confirmed cleanup. The owner may report uncertainty after a policy budget expires. Confirmed cleanup has additional environment premises. If the OS never returns from a synchronous acquisition call, no pure reducer can guarantee a subsequent wall-clock cancellation deadline. If a workload is unkillable under the available OS scope, fairness alone does not establish cleanup.

**Weak fairness** says an action continuously enabled from some point must eventually occur; **strong fairness** says an action enabled infinitely often must eventually occur. A scheduler can satisfy weak fairness while starving an action that is repeatedly enabled and disabled. Prefer an architecture where an admitted urgent stop retains an enabled path independent of normal backlog, rather than relying on a broad strong-fairness axiom that the implementation cannot justify. TLA+ gives precise fairness operators [9].

Distinguish time quantities:

- Request deadline governs how long a caller is willing to wait for a reply. Expiry can complete the local caller without settling native effects.
- Effect deadline governs when the owner attempts policy transitions such as grace expiry and force.
- Wall-clock guarantee additionally needs bounds for actual scheduling and each blocking OS/storage/transport operation.

A real bound has a budget decomposition, not just a timer:

$$
\Delta_{response}\le \Delta_{queue}+\Delta_{schedule}+\Delta_{driver}+\Delta_{reply}.
$$

Unless each term is bounded in the qualified environment, the inequality cannot yield a deterministic bound. A measured percentile is performance evidence, not a universal theorem. Use monotonic sampled time in each reducer; across language/process clocks, do not compare absolute values without an explicit clock relation. In the model use logical time advance actions and separate fairness assumptions. Avoid stutter divergence (endless no-op transitions) and time that never advances.

**Current evidence.** `SubCore.Exchange.pump`, `Sub.Runtime.Session` and `SubInd.Runtime.Connection` allow one stop request while an earlier native response remains outstanding, preserving correlation. `transport_test.exs` exercises this. The redesign should retain this property rather than introduce a second general-purpose command lane. Native `native/guardian/src/workload.rs::next`, `native/interaction/src/lib.rs::Outbox`, and lifecycle grace logic are the other side of the progress obligation.

## 13. Composition without a monstrous global reducer

"Complete transition authority" does not mean one enormous function with a case for every possible product-state combination. Let owner state factor as $O=I\times R\times A\times L\times E$ (input, retention, attachment, lifecycle, effect book). A handler for an input fact updates a subset of components. The contract of a component can be expressed as a local pre/postcondition plus frame conditions for unchanged components.

For an action $\alpha$ of component $j$ require

$$
I_j(s_j)\land Global(s)\land Pre_\alpha(s)\Rightarrow I_j(s'_j)\land Global(s'),
$$

and for all $k$ outside its declared write set $s'_k=s_k$. Cross-component actions are explicit composite transitions; e.g. takeover changes attachment authority and retires delivery rights in the same semantic step. Stop can change lifecycle and input-drain policy. Committing a seal changes authorization availability. Those cross-invariants are what the top-level owner should own.

Rely/guarantee reasoning [14] formalizes how components can be proved against interference: component $j$ guarantees a relation $G_j$ for its steps while relying on $R_j$ for environment steps, and compatibility requires $G_k\subseteq R_j$ for interacting $k$. This makes the proof boundary precise. For pure subcomponents called in one sequential owner step, ordinary frame lemmas may be enough; reserve explicit rely/guarantee reasoning for catalog contention, transport, and adapter actions.

Likewise, two actions can commute if their read/write sets and observable outputs do not interfere. If $\delta_b(\delta_a(s))=\delta_a(\delta_b(s))$ up to allowed observational equivalence, the two orderings need not both be explored in a model checker. This is the intuition behind partial-order reduction. **Do not** declare actions independent merely because they are in different modules: ACK and eviction, takeover and delivery settlement, and admission and retirement share authority or accounting. Prove the independence condition or let a mature checker explore both orders.

**Design payoff.** Keep small policy modules where their invariants are independent. Delete duplicated booleans and shell-derived semantic decisions where possible. Centralize composition and effect authorization, not every data structure or platform adapter. This is a concrete code reduction objective, not a call for a large generalized effects framework.

## 14. A joint worked trace: the ambiguity that drives the design

Consider an Independent owner in a prepared reservation. The numbers are illustrative: epoch 7 and 8, input offsets in bytes. The abstract states are not claims about the exact current SP1 wire format.

| Step | Global action | Owner truth | Client knowledge / lawful output |
|---|---|---|---|
| 0 | Reserve and prepare exact anchor | Charge held; no launch | Prepared observation, if delivered |
| 1 | Attach epoch 7; accept START | Seal authorized | START pending |
| 2 | Confirm committed seal | Single acquisition permit available | No new truth until receipt |
| 3 | Enter launch; acquire root | Exact custody, launch count 1 | May still only know prepared |
| 4 | Lose START reply; caller times out | Root exists; no second launch right | Uncertain, not never-started |
| 5 | Authenticate takeover epoch 8 | Epoch 7 retired | Old transport cannot authorize or satisfy new calls |
| 6 | Reconcile status through epoch 8 | Root observed | Current-epoch historical evidence, no START replay |
| 7 | Accept WRITE `[0,4)` | Accepted 4; confirmed written 0 | Receipt if observed |
| 8 | Disconnect; effect completes 2 bytes | Accepted 4; written 2 | Disconnected client must not infer full write |
| 9 | Authenticated reattach; observe receipt | Same admitted interval | Exact progress, not a fresh append |
| 10 | Accept KILL; observe root exit and stream terminality | Control monotone; cleanup unconfirmed | Freeze final with explicit uncertainty if eligible |
| 11 | Later observe actual scope empty; commit settlement | Live evidence improves; debt may discharge | Frozen result unchanged |

This trace combines L1 (permit), L2 (no second launch), L3 (epoch), L4 (uncertainty), L5 (immutable result), L6 (ordered input), and L8 (charge). Add an output delivery prepared under epoch 7 but settled after takeover to exercise L7: the bytes may have been produced, but the old delivery ticket cannot grant epoch 8 ACK rights. Add a blocked sink and a queued stop to test L9. These are examples of interacting laws, not nine unrelated requirements.

The most powerful test is to break one semantic edge at a time and see which theorem or witness fails: reissue a launch permit after timeout; accept a stale completion as a new command; release a reservation on lock vacancy; advance ACK on preparation rather than submission. If the same proof/test suite accepts those mutations, it is not testing the intended contract.

## 15. A compact proof architecture and its limits

Write the global safety theorem in the form

$$
Init\land \Box Next\land A_1\land\cdots\land A_6\Rightarrow\Box I,
$$

where $I$ is a strengthened conjunction implying L1–L8. Do not assume L1–L8 themselves in `Next` or the environment. Construct `Next` from the actual intended rules and independently establish adapter assumptions. More precisely, `Init` holds at the initial state, `Next` constrains successive states (possibly stutters), and $A_i$ constrain environment actions/traces. The theorem is conditional on those assumptions. L9 is a separate liveness theorem under A7 and exact response/fairness hypotheses.

A Lean proof scaffold should use a finite-trace reachability relation and typed data, with the abstract semantics as an executable function where practical:

```lean
-- Illustrative theorem shape, not a compiled proof or current API.
-- Define State, Input, step, initial, Inv and environmental premises first.
-- theorem init_inv : Inv initial := ...
-- theorem step_inv (s : State) (i : Input)
--     (hs : Inv s) (he : AllowedEnvironmentInput s i) :
--     Inv (step s i).state := ...
-- theorem reachable_inv (h : Reachable s) : Inv s := ...
```

The first proof slice should concern the launch permit and debt. It is small enough for a reviewer to follow, severe enough to justify the proof cost, and crosses the most important boundary. Next prove epoch/observation soundness, immutable finality, and input/output conservation. Prove bounded arithmetic and concrete refinement separately rather than encoding every low-level detail in the first abstract specification. Then verify selected Rust functions against the abstract transition semantics, replay canonical traces through both production cores, and qualify the environment.

```mermaid
flowchart TB
  S[Reviewed semantic laws L1-L9] --> M[Abstract executable transition system]
  M --> T[Inductive invariants and refinement theorems]
  M --> R[Finite model exploration and trace vectors]
  T --> I[Implementation refinement: selected Rust core]
  R --> B[Both real cores: trace conformance]
  B --> A[Effect adapter conformance]
  A --> P[Real Linux and Windows crash/custody qualification]
  I --> P
```

A proof of the abstract model establishes a mathematical implication, not that the running binary implements it. A proof of translated Rust code additionally trusts the extraction/modeling chain unless separately verified. The Elixir side needs its own implementation relation or clearly labelled finite executable conformance; symmetry of languages is not a precondition for asymmetric assurance. The kernel, compiler, runtime, database, crypto and physical adapter contracts remain the trusted computing base to the extent not independently verified.

One can go much further using a fully verified compiler/runtime or mechanized concurrent separation logic; that is not presently the best return for this scope. The **research opportunity** is a small compositional semantics of effect authorization and observation that survives language and storage changes, not a claim to have verified every native system call.

## 16. Conclusion: theory as a method of deleting machinery

The strongest mathematical abstraction here is surprisingly prosaic: a deterministic reducer, a finite set of typed actions, a few monotone projections, a ledger of exact obligations, and a relation between observations and real historical facts. Its power lies in choosing the right units of proof.

- Permission is affine, not synonymous with successful execution.
- Evidence is typed and historical, not inferred from absence.
- Client coordination refines authority; it does not replicate it.
- Durable logical decisions precede non-transactional physical effects.
- Resource debt is conserved until an explicit discharge rule applies.
- Safety and progress are different theorems.

These are not demands for a bigger system. They are grounds for a smaller one. If two records encode one fact, use a transaction. If a callback decides semantic policy, move the decision to the reducer. If two wire messages exist only to assemble a single read transaction, reconsider the message boundary. If a test only validates discarded inventory-file layout, remove it. If an invariant has one canonical definition, stop reconstructing it independently across the codebase.

The aim is not maximal formalism. It is maximal explanatory and assurance value per piece of machinery that Sub must own.

---

## References and further reading

The cited works are theoretical foundations and analogous verified-system research, not proof of Sub. Links are provided for further study.

1. Lynch, N. A., & Tuttle, M. R. (1989). *An introduction to input/output automata*. CWI Quarterly, 2(3), 219–246. [Paper record](https://ir.cwi.nl/pub/18164). Composition and trace semantics.
2. Owicki, S., & Gries, D. (1976). *Verifying properties of parallel programs: an axiomatic approach*. Communications of the ACM, 19(5), 279–285. [DOI](https://doi.org/10.1145/360051.360224). Auxiliary variables and non-interference.
3. Abadi, M., & Lamport, L. (1991). *The existence of refinement mappings*. Theoretical Computer Science, 82(2), 253–284. [DOI](https://doi.org/10.1016/0304-3975(91)90224-P). Refinement, auxiliary state and abstraction.
4. Xia, L.-Y., et al. (2020). *Interaction trees: representing recursive and impure programs in Coq*. Proceedings of the ACM on Programming Languages, 4(POPL). [Project and paper](https://github.com/DeepSpec/InteractionTrees). Effectful computations as inspectable mathematical objects.
5. Jung, R., et al. (2018). *Iris from the ground up: a modular foundation for higher-order concurrent separation logic*. Journal of Functional Programming, 28. [Project](https://iris-project.org/). Resource algebras and ownership as proof tools.
6. Chen, H., Ziegler, D., Chajed, T., Chlipala, A., Kaashoek, M. F., & Zeldovich, N. (2015). *Using crash Hoare logic for certifying the FSCQ file system*. SOSP. [FSCQ](https://adam.chlipala.net/papers/FscqSOSP15/). Normal and crash specifications.
7. Halpern, J. Y., & Moses, Y. (1990). *Knowledge and common knowledge in a distributed environment*. JACM, 37(3), 549–587. [DOI](https://doi.org/10.1145/79147.79161). Possible histories and justified knowledge.
8. Birrell, A. D., & Nelson, B. J. (1984). *Implementing remote procedure calls*. ACM TOCS, 2(1), 39–59. [Paper](https://www.microsoft.com/en-us/research/publication/implementing-remote-procedure-calls/). Request binding and failure semantics.
9. Lamport, L. (2002). *Specifying systems*. Addison-Wesley. [Book](https://lamport.azurewebsites.net/tla/book.html). State specifications, stuttering, fairness and refinement.
10. Herlihy, M. P., & Wing, J. M. (1990). *Linearizability: a correctness condition for concurrent objects*. ACM TOPLAS, 12(3), 463–492. [DOI](https://doi.org/10.1145/78969.78972). Concurrent histories and sequential specifications.
11. Izraelevitz, J., Mendes, H., & Scott, M. L. (2016). *Linearizability of persistent memory objects under a full-system-crash failure model*. DISC. [DOI](https://doi.org/10.1007/978-3-662-53426-7_23). Persistence-aware concurrency semantics; the fault model must match the claim.
12. Saltzer, J. H., Reed, D. P., & Clark, D. D. (1984). *End-to-end arguments in system design*. ACM TOCS, 2(4), 277–288. [DOI](https://doi.org/10.1145/357401.357402). Limits of lower-layer evidence.
13. Alpern, B., & Schneider, F. B. (1985). *Defining liveness*. Information Processing Letters, 21(4), 181–185. [DOI](https://doi.org/10.1016/0020-0190(85)90056-0). The safety/liveness decomposition.
14. Jones, C. B. (1983). *Tentative steps toward a development method for interfering programs*. ACM TOPLAS, 5(4), 596–619. [DOI](https://doi.org/10.1145/69575.69577). Rely/guarantee reasoning.
15. Avigad, J., et al. *Theorem Proving in Lean 4*. [Inductive types](https://lean-lang.org/theorem_proving_in_lean4/Inductive-Types/). Practical mechanization of the inductive arguments.
