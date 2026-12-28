> This research proposal explores the invariants a guardian and its controller should preserve.
> For the implemented contracts, see [the architecture guide](../foundation.md). Formal verification remains future work.


# The laws of Sub

*DESIGN REVIEW  /  VOLUME 01*

> Markdown edition of the companion PDF (December 2026). Original text, laws, references and section order preserved; diagrams redrawn inline. PDF page references in this edition identify pages in the original PDF.

A small, reviewable specification for the proposed Rust owner core and Elixir client core.

This document specifies the intended post-redesign architecture, not a claim that the uploaded implementation already satisfies every statement. It is a bridge between human design review, executable tests and later formalization in Lean 4 or another proof assistant.

> Central thesis: only authoritative evidence may create authoritative state, and every irreversible effect must have a unique, explicit authorization before it occurs.

### Read this before approving the laws

Sub is a local process-custody system with replaceable clients, not a replicated process database. The native guardian owns one workload. Direct is tied to the original VM; Independent can outlive it. Neither profile promises recovery of a dead guardian, host-reboot survival, durable output, universal containment, or proof that a workload consumed bytes.

| Review sequence | What to decide |
| --- | --- |
| Model and assumptions (pp. 2–3) | Approve the vocabulary and the environment contracts. |
| L1–L8 (pp. 4–11) | Approve safety laws and their witnesses. |
| L9 (p. 12) | Approve conditional progress and deadline semantics. |
| Proof handoff (pp. 13–14) | Approve model boundaries, evidence and deletion criteria. |

### Source and status

Basis: uploaded sub(20261221-011028).zip, working tree at base commit 72b0744d21cc94948644c1f50033c9f2b535dcb0. Code references use repository-relative paths and existing symbols; proposed names are design vocabulary, not claims that files or APIs already exist. Static review only; no code edits, formal proof execution or new platform qualification. The catalog engine has not been selected.

## One contract, two authorities

*MODEL  /  01*

Synchronization means semantic agreement, not identical Rust and Elixir state.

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

*Figure 1. Target authority boundary. All arrows represent typed exchanges; effect completion returns as input, never as an independent policy mutation.*

| Target seam (proposed) | Meaning and ownership |
| --- | --- |
| Owner.step(O, e, t) | Rust reducer: lifecycle, custody evidence, accepted mutations, stream rights, effect authorization. |
| Client.step(C, e, f) | Elixir reducer: call admission, deadlines, correlation, attachment knowledge, caller replies. |
| Catalog.commit / Ledger.step | Durable Independent reservation transactions; VM-lifetime exact local obligations, respectively. Neither substitutes for OS evidence. |
| project(O), observe(C, m) | Canonical owner facts; validated, identity-bound historical observation accepted by the client. |
| Effect driver / environment | Owns live handles, I/O, clock samples, transaction execution, and reports completions. |

### Mathematical shorthand used throughout

**Step** is a transition from a state and typed input to a state and a finite list of effect intents. **Trace** is a finite or infinite sequence of such transitions and external events. **Reachable** means obtained from an allowed initial state via legal transitions. **Invariant** means true at every reachable state. Ghost history is proof-only bookkeeping, never a requirement to persist an unbounded production log.

Existing anchors: native/core/src/{owner,lifecycle,input,retention}.rs and native/independent/src/admission.rs; native/platform/src/workload.rs Workload, next, dispatch; core/sub_core/lib/sub_core/exchange.ex step/3; docs/foundation.md. The target composes those policies behind one native transition boundary.

## What the proof must trust

*ASSUMPTIONS  /  02*

Do not encode the desired system behavior as an assumption. These contracts concern the environment and must have separate evidence.

| ID | Assumption / adapter obligation |
| --- | --- |
| A1  Identity and isolation | Trusted local principal; authentication binds the admitted anchor and current epoch. OS handles / lifetime locks refer to the exact object. The environment excludes adversarial same-principal tampering. |
| A2  Effect delivery | Only the driver executes authorized effects, at most once per single-use permit (or by specified idempotent retry). Completions identify effect, session and incarnation. Unknown is distinct from definite refusal. |
| A3  Storage | Catalog transactions serialize competing admissions and expose a crash-consistent committed state or explicit uncertainty/failure. An ambiguous commit cannot authorize acquisition or release debt until reconciled. Private files and logical/physical limits are qualified separately. |
| A4  OS evidence | Definite no-execution is returned only before execution can occur; acquisition retains the exact native custody object before fallible post-create work. Root exit and scope-empty observations are sound for the named scope; no claim about escaped descendants. |
| A5  Transport | Messages may be delayed, lost, duplicated, or stale across attachments; valid authenticated messages preserve identity, bytes and semantic type. Decode/validate malformed messages before any authority-changing effect. |
| A6  Time and limits | Monotonic time samples for deadlines; fixed-width counters use checked arithmetic. Allocation, queues and outstanding effects have explicit bounds. No promise of an OS call returning by a deadline without an additional environment bound. |
| A7  Progress | For conditional liveness only: owner remains alive, enabled internal work is fairly scheduled, required OS observations and catalog operations eventually respond, and transport is available for delivery claims. |

**Review discipline.** A1–A6 support safety; A7 is never needed to prove that forbidden effects do not occur. A2–A6 are concrete implementation obligations, not axioms to silently trust in production. Test them with actual platform, driver and crash-cut witnesses. A3 does not imply atomicity between a transaction and kernel process creation.

Reference: docs/foundation.md, “Protocol and evidence”, “Effects and cancellation”; docs/maintenance.md, “Custody and failure boundaries”; native/platform/src/{linux,windows}.rs and native/independent/src/{local,bootstrap}.rs. See Volume 02 for the trusted computing base and crash-refinement argument.

## Only the reducer authorizes effects

*L1  /  SAFETY  •  AUTHORITY*

The core must contain the whole semantic decision, even when an operation needs several OS and storage steps.

> For every Sub-initiated irreversible effect execution in a reachable trace, there exists one prior matching authorization emitted by Owner.step, or the responsible catalog/client reducer. Each single-use permit is consumed at most once. A completion can advance semantic state only if it matches the outstanding effect and its allowed outcome.

### Why this law matters

A pure helper is not necessarily a complete policy core. If the shell decides whether a seal was sufficient, whether an exit is final, or whether a failed write may be retried, correctness depends on undocumented ordering outside the model. Make that ordering visible as a state transition: authorize, enter, observe, reconcile. The effect driver owns handles and executes the instructions; it cannot promote a fact merely because a callback returned.

### Review the transition, not just the API

Trace every launch, signal, state-changing commit, write poll and delivery settlement to its authorized intent. Distinguish single-use effects from explicitly retryable observation/commit effects. Duplicate or wrong completions are rejected or are semantic stutters; a late genuine completion of an already accepted effect may still refine custody even after the client has disappeared. Preserve the actual custody handle before any fallible registration.

### Counterexample to exclude

The shell sees a successful create followed by failed runtime registration and reports “never started.” A proof about a pure launch helper would pass, yet the root exists. The reducer must receive an acquired-with-custody fact and separately record registration failure; cleanup, not a negative start witness, follows.

### Formalization and evidence

Prove a step-local authorization invariant plus a trace-level uniqueness theorem using ghost permit history. Prove driver conformance separately under A1–A4. An implementation may combine several pure steps as long as it refines this trace and cannot skip an authorization.

Current anchors: native/platform/src/workload.rs Workload::register, acquire_with, acquire_inner, finalize, dispatch; native/core/src/owner.rs OwnerPolicy::{enter_launch,complete_launch,freeze}; core/sub_core/lib/sub_core/exchange.ex step/3. Witness: native/independent/src/startup/tests.rs acquisition_evidence_failure_after_acquisition_settles_real_root. Target: Owner.step and typed Effect / Completion.

## One admitted intent, at most one launch

*L2  /  SAFETY  •  ACQUISITION*

The most important non-repeatable event is the attempt to acquire a new root, not the delivery of a START reply.

> For a fixed exact session identity, across all attempted intents, the count of entries into the OS launch boundary is at most one. Entry requires a matching, unconsumed admission authorization; Independent additionally requires a confirmed committed seal. Reconnect, retry, expiration and takeover cannot create a second authorization.

### Why it is not “exactly once”

An accepted START can fail before launch, launch and lose its response, or leave uncertainty. The count may be zero or one. No reply is not evidence that the count is zero. Direct uses its VM-local admission and one-time logical seal; Independent must persist its seal before crossing the boundary. A new workload requires a new legally admitted identity, not an old anchor replay.

### The ordering a reviewer should inspect

```text
reserve / engage -> validate exact intent -> seal
confirmed seal -> authorize launch -> enter once
then: definite no execution | acquired | uncertain
```

Independent generation turnover fences new admissions only. It does not revoke the original live survivor’s custody or mutate its immutable anchor. A prepared, disconnected owner may expire without launching; an accepted acquisition is not raced against attachment loss. A negative outcome must be exact and positively evidenced, not an interpretation of silence.

### Proof obligation

Use a ghost count of launch entry and an irreversible phase/permit invariant. Show that every step either leaves the count unchanged or consumes the one legal permit, and that recovery cannot regenerate it. Under A3–A4, show that no accepted launch precedes the durable Independent seal. A crash after seal but before observed entry may conservatively strand debt.

Current anchors: native/core/src/owner.rs enter_launch, complete_launch; native/independent/src/admission.rs Phase::permits; native/platform/src/workload.rs register, acquire_inner; native/independent/src/bootstrap.rs Reservation::seal; core/sub_core/lib/sub_core/exchange.ex independent START/reconcile branches. Witnesses: one_launch_and_monotone_control_across_takeovers; native/independent/src/startup/tests.rs acquisition_evidence_seal_and_failed_start_accounting; independent_test.exs “recovery never issues START, including a prepared snapshot”.

## Authority cannot survive its epoch

*L3  /  SAFETY  •  FENCING*

Revocation must remove the power to authorize new work, without undoing work already accepted.

> At any owner step, at most one attachment epoch is current. An attachment-originated mutation is accepted only when its authenticated identity and epoch equal the current attachment. After retirement, that epoch cannot authorize a new mutation, deliver new ACK rights, or alter the replacement client’s observation state.

### Distinguish three identities

Session identity names the workload; the native epoch names a particular authenticated attachment; the BEAM connection generation and correlation token identify a local transport instance and request. These are not interchangeable. A PID is only an observation. A namespace generation fences new reservations, not a substitute for an attachment epoch.

### The apparent exception is not an exception

A WRITE accepted while epoch 7 was current can finish after epoch 8 attaches. Its completion belongs to an already authorized native effect, not to a fresh command from epoch 7. It may update the owner’s input receipt. It must not complete a different caller’s request, reauthorize delivery, or advance the new attachment’s unacknowledged rights. The new client learns the progress by current authenticated observation.

### Review and prove

Epoch issuance strictly increases without wraparound; exhaustion refuses new issuance. Retirement clears epoch-scoped delivery state and retires transport correlation. Only the exact current epoch may retire itself by an attachment-originated event; an authenticated takeover performs the explicit handoff. Match completion identities independently of the originating client lifetime.

The proof uses a monotonically increasing epoch and a predicate Current(id, epoch). Inspect rejected stale events for no mutation effects. For internal effects, use the outstanding-permit rule from L1 instead. This law is a non-interference property for authority, not a claim that stale packets cost zero resources.

Current anchors: native/core/src/owner.rs attach, retire; native/core/src/retention.rs retire_attachment; native/platform/src/workload.rs attach, retire_attachment, check_attachment, check_order; native/independent/src/local.rs authentication; core/sub_core/lib/sub_core/exchange.ex completed/down/event branches. Witnesses: attachment_lookahead_and_owner_epoch_fence; independent_test.exs “stale generation and epoch cannot update the replacement”.

## The client never invents owner facts

*L4  /  SAFETY  •  KNOWLEDGE*

The Elixir core is an epistemic projection: it represents what this client can legitimately report, not the owner’s whole state.

> Every owner-derived authoritative public observation or mutation receipt returned by Client.step has a matching authenticated owner observation in the trace, with the exact session, incarnation, connection/epoch and operation correlation required by its type. Cached facts are as-of observations; disconnection cannot turn them into current authority. Missing evidence never becomes a definite outcome.

### Why “same state” is the wrong synchronization goal

The native owner can make progress between messages. The client may still have a valid earlier observation. Require trace soundness: every accepted fact corresponds to a real owner projection at a point in the permitted history. Do not demand simultaneous equality with current owner state. Validate coherence of the snapshot as a whole, not independently maximize every field.

### Observation ordering and uncertainty

A lower-sequence event may retire its notification window without replacing a newer snapshot. Equal-sequence observations must not contradict the fields for which that sequence is a version; specify which fields are versioned if live fields can vary. Stale or malformed messages cannot produce a successful authoritative result. On timeout after possible submission, classify as uncertain/reconcile unless there is exact refusal evidence. A caller reply is single-terminal; the native operation may still finish.

### Proof obligation

Define project(O), normalized wire observations and a relation R(C, history). Show initial soundness, preservation by client events and owner-to-client messages, and a sound public-result projection. Treat malformed or missing messages as explicit input cases, not impossible cases. Correlation and snapshot validation are necessary premises, not shortcuts to currentness.

Current anchors: core/sub_core/lib/sub_core/{exchange,observation,delivery}.ex, accept_snapshot, timeout_result, stale, Observation.decode; native/platform/src/workload.rs snapshot; native/tests/contracts/frames.json. Witnesses: client_test.exs “an older event releases its window without replacing a newer reply”, “only an exact negative START witness returns engaged credit”, and “only a current coherent terminal observation can retire a session”.

## Termination is monotone; final is immutable

*L5  /  SAFETY  •  TERMINATION*

Separate observed root exit, stream drain, live cleanup evidence, frozen result and durable settlement.

> Control strength never decreases (none < cancel < kill). A normal acquired-workload final result is created only after exact root exit, terminal observations of every captured stream, and a non-pending cleanup outcome; once created it never changes. Later positive cleanup may improve live evidence and permit settlement, but cannot rewrite the frozen result.

### Why the distinctions matter

A root may exit while descendants hold output handles. A kill signal may be sent without proving cleanup. A cleanup timeout may justify a final result explicitly marked unconfirmed, yet not justify reclaiming custody. A negative START outcome is a separate pre-execution/acquisition result, not a fabricated root exit.

### Control and clocks

The first accepted termination reason is not overwritten merely because a stronger control arrives; exact root-exit sampling determines whether stop preceded natural exit. Close and kill do not restart grace. Grace and force have one absolute schedule for an episode; late observations may improve knowledge without retroactively changing the outcome recorded at freeze.

### Proof obligation

Prove that control is inflationary, freeze is single-assignment, and the guard implies all three independent witnesses. Cleanup confirmation requires A4’s root and actual-scope-empty evidence. Model the live cleanup state separately from the frozen result. The enum should not treat “TimedOut” as equivalent to “Confirmed.” Prove the frame property: ACK, takeover, late cleanup and settlement cannot alter the frozen result.

Current anchors: native/core/src/owner.rs stop, request, freeze; native/core/src/lifecycle.rs Grace, Cleanup::observe; native/platform/src/workload.rs request_stop, probe_cleanup, finalize; core/sub_core/lib/sub_core/observation.ex. Witnesses: cleanup_budget_does_not_release_custody_or_reset_on_observation; independent_final_retained_while_settlement_pending; direct_test.exs “root exit while descendants own inherited output”.

## Accepted bytes are not written bytes

*L6  /  SAFETY  •  INPUT*

Input is a bounded, ordered append protocol with evidence-bearing receipts, not an exactly-once delivery service.

> Within one session, 0 ≤ confirmed-written ≤ accepted, and both counters are nondecreasing. Every new accepted write extends the accepted offset by its validated positive length exactly once. A matching retained operation receipt is replayed without another append; conflict, expired offset, closed input and stale completion cannot create bytes or reopen input.

### The exact replay contract

A write identifies operation ID, expected offset, length and content digest. Retained history distinguishes identical replay from conflict; after eviction, an old offset remains inadmissible. Do not claim global lifetime uniqueness of arbitrary operation IDs at new offsets with bounded history. At most one write is pending. Validate addition and payload bounds before accepting it.

### Completion and closure

A positive OS write observation advances only the exact pending write by a valid count. A forced pending overlapped write can have an unknown suffix: preserve the confirmed prefix and classify the rest as uncertain. CLOSE_STDIN is a monotone request, distinct from physical closure; already accepted input may drain before closure. No success receipt proves application consumption.

### Proof obligation

Use a ghost list of accepted intervals and confirmed prefixes. Show disjoint contiguous accepted intervals, range-preserving progress, replay idempotence for retained identity, and stale-offset refusal after history expiry. The concrete implementation retains only the bounded history and payload needed by the contract. Do not extend scope to durable or globally exactly-once input.

Current anchors: native/core/src/input.rs Input::{admit,advance,stop,close}, HISTORY = 4096; native/platform/src/streaming.rs; core/sub_core/lib/sub_core/exchange.ex write_request and write-result/status continuations. Witnesses: stale_completion_and_close_never_reopen_input; native/independent/src/startup/tests.rs attachment_unattached_write_lifecycle_and_replay and state_request_close_lost_reply_preserves_pending_write; client_test.exs “unrelated or inconsistent write progress fences the sender and preserves identity”.

## Delivery rights are earned, not assumed

*L7  /  SAFETY  •  OUTPUT*

Output represents a bounded retained view of an append-only logical stream; gaps are first-class observations.

> For each captured stream, ACK never decreases and never exceeds the contiguous submitted delivery frontier for the current attachment; that frontier never exceeds the produced extent. A data response contains exactly the bytes of its named interval. Unavailable bytes are reported as typed gaps, never invented; an end response requires a terminal stream observation.

```text
Logical stream positions (illustrative, not to scale)
0             ack             earliest               retained end    next
|-- ACKed -----|--- evicted -----|--- retained bytes -----|-- lost tail --|

Delivery rights are per attachment; ACK persists across takeover.
A gap describes unavailable positions, not reconstructed bytes.
```

*Figure 2. Logical stream positions. Evicted and quota-discarded intervals are explicit gaps; actual retained intervals may be empty.*

A prepared response is not yet submitted. Only the exact prepared delivery ticket, settled by the driver at the defined submission boundary, can advance the contiguous frontier. Retirement resets the frontier to the confirmed ACK and invalidates pending rights without changing the stream’s produced extent or retained bytes. A gap can be acknowledged when delivered contiguously; ACK does not imply the client received every byte.

### Proof obligation

Track ghost produced bytes, a retained interval, submitted coverage, and a terminal marker. Prove data fidelity, contiguous frontier updates, ticket uniqueness and the frame property under retirement. Prove shared stdout/stderr retained bytes ≤ admitted limit, with a separate physical allocation bound. Model block, drop-oldest and terminate policies; each makes a different loss/progress tradeoff, not a different truth contract.

Current anchors: native/core/src/retention.rs prepare, settle, acknowledge, retire_attachment, append, allocation_bound; native/platform/src/streaming.rs; core/sub_core/lib/sub_core/delivery.ex. Witnesses: native/tests/retention.rs delivery_is_contiguous_and_settled_exactly_once; prepared_bytes_survive_eviction_and_cancelled_frame_does_not_ack; deterministic_drop_and_ack_sequences_match_flat_byte_oracle.

## Debt is conserved until discharged

*L8  /  SAFETY  •  ACCOUNTING*

A reservation is an obligation, not merely a live PID or a row that happens to exist.

> For every admission domain, the sum of outstanding charged obligations stays within its configured slot and byte limits. Charges are established before exposure/acquisition and released only through the matching, authorized discharge rule. Loss of actor, transport, lock or ledger visibility alone is not discharge evidence.

### Three distinct kinds of resource

**Independent native:** an unresolved Reserved or Sealed identity stays charged even with a vacant lifetime lock. Reclaim requires committed terminal evidence and the required lifetime exclusion; a vacant Prepared record can be settled never-started only under the protocol’s exclusion and proof of non-entry. Catalog record capacity is separate from resident and byte limits. Turnover may reclaim terminal records but cannot erase debt or mutate survivor identities.

**Direct native:** local custody charges are returned only for exact pre-engagement refusal, exact negative acquisition evidence, or positively confirmed cleanup as allowed by the retention contract. Any shrink must preserve bytes still retained. **Independent local:** local actor and transport worker obligations are released after both exact exit observations; native debt is unaffected. The proposed VM-lifetime ledger must retain exact obligations across coordinator restart; if truly lost, fence admission.

### Proof obligation

Use a resource ledger as a finite map keyed by exact identities, with each charge nonnegative. Admission is a checked atomic add; discharge is a matching evidence-backed subtract at most once. Prove limits and no-forgiveness by induction across crashes and generation changes. Require a refinement of durable transactions under A3 and exclude unbounded physical artifacts via separate adapter accounting. A proof over a count alone cannot recover which obligation was discharged.

Current anchors: native/independent/src/admission.rs Phase::charge, permits, successor; native/independent/src/bootstrap.rs reserve_with_byte_limit, settlement; apps/sub/lib/sub/core/admission.ex; apps/sub/lib/sub/runtime/ledger.ex; docs/maintenance.md “Record turnover and retirement”. Witnesses: bootstrap_contested_byte_budget, bootstrap_capacity_census_preserves_debt, foundation_turnover_two_rotations_with_live_reservation; apps/sub/test/conformance/ledger_restart_test.exs and apps/sub_ind/test/conformance/ledger_restart_test.exs actor/owner cuts.

## Progress is not a promise of omnipotence

*L9  /  CONDITIONAL LIVENESS*

Separate what must eventually happen from what must never happen, and name the conditions for each.

> Under A7 and the relevant profile’s deadline/transport assumptions, an admitted live request eventually receives one terminal local disposition (result, refusal, abandonment or explicit uncertainty); enabled stop and observation work cannot be starved solely by ordinary request saturation or blocked output delivery. No request expiration may extend the owner’s absolute effect schedule or authorize debt release.

### The exact scope of the promise

A local request timer may settle a caller while native work remains outstanding. The owner’s acquisition, grace, force, idle and retention deadlines are distinct clocks with distinct meanings. A blocked OS call, unavailable catalog or dead owner can invalidate a progress premise. The system must remain safe in those cases. Do not prove unconditional eventual cleanup or wall-clock bounds from an abstract fairness axiom.

### Review the current cancellation direction

The uploaded working tree permits one stop request to pass an outstanding exchange while preserving response order. The older documentation describes waiting behind it. The target law is semantic: stop admission has dedicated capacity and cannot depend on a prior ordinary reply, but acceptance still requires current authority. A stalled sink must not suspend independent native deadline observation when the reactor can run.

### Proof obligation

First prove safety with arbitrary event ordering. Then prove bounded local queue disposition using a finite ranking measure and explicitly scheduled deadline events. Prove conditional native progress with fairness for relevant enabled actions and assumptions on effect completion. Test saturation, stalled sinks, delayed catalog completion and caller abandonment. If a synchronous effect can indefinitely block the reactor, no unconditional cancellation bound is justified.

Current anchors: docs/foundation.md “Effects and cancellation”; core/sub_core/lib/sub_core/exchange.ex pump, expire; apps/sub_ind/lib/sub_ind/runtime/connection.ex; native/platform/src/workload.rs next and step; native/direct/src/startup.rs serve; native/core/src/lifecycle.rs Grace. Witnesses: transport_test.exs “a stop reaches a blocked peer before the first reply, then receipts arrive in order”; direct_test.exs “full ordinary admission cannot starve cancellation and dead parked callers release”.

## From reviewed laws to Lean

*HANDOFF  /  01*

A small formal artifact should be more valuable than a large parallel implementation.

### Suggested specification shape (illustrative, not compiled Lean)

```text
inductive Event  -- commands, facts, deadlines, completions
structure Transition where
  state : State
  effects : List Effect

step : State -> Event -> Transition
Inv : State -> Prop
init_ok : Inv initial
step_ok : Inv s -> Inv (step s e).state
-- Lift step_ok by induction over reachable traces.
```

Model a closed abstract composition of owner, client, ledger and catalog plus nondeterministic environment transitions. Keep executable policy deterministic given supplied facts. Model typed adverse inputs explicitly. Use ghost counters, accepted intervals and history only where needed to express trace properties. Represent actual finite-width limits or prove the checked conversion from mathematical naturals.

| Proof unit | First theorem(s) |
| --- | --- |
| Owner + effect protocol | L1 authorization and L2 one launch; L3 fencing; L5 freeze. |
| Input + retention | L6 receipt conservation; L7 fidelity and ACK safety. |
| Catalog + ledger | L8 conservation; L2 seal order across commits. |
| Client + transport | L4 observational soundness; L3 stale correlation. |
| Composed system | Refinement / trace inclusion; conditional L9 progress after safety. |

A Lean proof of this model is not automatically a proof of Rust or Elixir. Either verify a precise implementation relation or maintain executable cross-language trace conformance plus human-reviewed seams and platform tests. State which assurance level has actually been achieved.

Lean 4: Theorem Proving in Lean 4, chapters 7–8 (inductive types, induction and recursion), [lean-lang.org/theorem_proving_in_lean4/Inductive-Types/](https://lean-lang.org/theorem_proving_in_lean4/Inductive-Types/). Refinement and temporal references are listed in Volume 02.

## Approval and deletion gates

*HANDOFF  /  02*

Make the normative laws the source of truth; delete machinery that exists solely to verify the discarded design.

| Gate | Human reviewer decision |
| --- | --- |
| R1  Model | Are owner truth and client knowledge distinct? Are identity, epoch, effect ID and operation ID explicit and non-interchangeable? |
| R2  Effects | Can each irreversible shell action be traced to exactly one current authorization? Is failure classified with correct evidence? |
| R3  Crash cuts | Inspect before/after seal, entry, acquisition, receipt, settlement and physical reclamation. Does every cut preserve debt and exact identity? |
| R4  Observations | Can a stale or malformed message produce success, fresh status, ACK rights, or release? Can a legitimate late effect completion still reconcile? |
| R5  Bounds | Are all resource ceilings and arithmetic explicit? Is local ledger survival separated from native custody? |
| R6  Progress | Are deadlines and fairness assumptions explicit? Are stop capacity and independent owner progress demonstrated under saturation? |
| R7  Reduction | Are retired storage formats, dual implementations, obsolete tests/docs and redundant state fields removed? Are surviving semantic and OS-witness tests retained? |

### What to retain as verification evidence

One normative law definition per invariant, focused reducer tests and generated adversarial traces, a shared normalized wire corpus, crash-cut and real OS qualification. Remove tests that inspect old generation/survivor file layouts once a transactional catalog replaces them. Keep semantic tests for reservation exclusion, debt, exact anchor recovery and platform custody. A theorem replaces no OS adapter witness unless that adapter is itself verified.

### Review disposition

For each law record **accepted / revise / rejected**, any changed scope or assumptions, the final code seam, the theorem name and the test witness. Approve the laws before freezing the replacement implementation. A failing proof is a prompt to inspect the model or the design, not permission to assume the conclusion.

The companion analysis, Sub: Authority, Evidence and Effects, develops the concepts and the compositional reasoning behind these obligations. No formal proof, model check, implementation change or OS qualification is asserted in this lawbook.
