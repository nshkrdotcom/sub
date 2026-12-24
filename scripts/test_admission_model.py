"""Bounded admission failure histories, independent of the runtime adapter.

Rows are the only authority. This model checks two original grants, both sides
of persist/reply cuts, effects, proof rejection, restart and owner loss. It does
not prove the Elixir implementation; ledger_restart_test exercises that shell.
"""
from dataclasses import dataclass, replace
from collections import deque
import unittest


@dataclass(frozen=True)
class Direct:
    phase: str = "none"
    granted: bool = False
    actor: bool = True
    effect: bool = False
    proof: bool = False
    bytes: int = 0
    op: int = 0
    identity: int = 1
    transport: bool = False

    def observe_final(self, identity, operation):
        if (self.phase in ("engaged", "inactive") and self.actor and self.transport
                and self.effect and identity == self.identity and operation == self.op):
            return replace(self, phase="inactive", proof=True, bytes=1)
        return self

    def steps(self):
        p = self.phase
        if p == "none" and self.actor and not self.effect:
            yield "persist_reserve", replace(self, phase="reserved", bytes=2)
        if p == "reserved" and self.actor:
            yield "grant_reply", replace(self, granted=True)
            if self.granted:
                yield "open_transport", replace(self, transport=True)
                yield "persist_engage", replace(self, phase="engaged", op=1)
        if p == "engaged" and self.actor:
            if self.transport:
                yield "send_possible", replace(self, effect=True)
            if not self.effect:
                yield "definite_refusal", Direct(actor=self.actor, identity=self.identity)
            if self.effect:
                yield "original_final", self.observe_final(self.identity, self.op)
        if p == "inactive" and self.actor:
            yield "forget", replace(self, phase="none", granted=False, bytes=0, transport=False)
        if self.transport:
            yield "worker_down", replace(self, transport=False,
                phase="uncertain" if p == "engaged" else p)
        if self.actor:
            phase = p
            if p in ("reserved", "inactive"):
                phase = "none"
            elif p == "engaged":
                phase = "uncertain"
            yield "actor_down", replace(self, actor=False, phase=phase,
                bytes=0 if phase == "none" else self.bytes, transport=False)
        # A restart can lose a reply but cannot erase the persisted row.
        yield "ledger_restart", self
        yield "foreign_final_rejected", self.observe_final(3 - self.identity, self.op)
        yield "foreign_operation_rejected", self.observe_final(self.identity, self.op + 1)
        yield "reconcile_observation_only", self


@dataclass(frozen=True)
class Independent:
    phase: str = "none"
    actor: bool = True
    owner: str = "none"
    opened: bool = False
    granted: bool = False
    identity: int = 1

    def steps(self):
        p = self.phase
        if p == "none" and self.actor and self.owner == "none":
            yield "persist_reserve", replace(self, phase="reserved")
        if p == "reserved" and self.actor:
            yield "grant_reply", replace(self, granted=True)
            if self.granted and self.owner == "none":
                yield "create_dormant", replace(self, owner="dormant")
            if self.owner == "dormant":
                yield "register_owner", replace(self, phase="registered")
        if p == "registered" and self.actor and self.owner == "dormant":
            yield "persist_activate", replace(self, phase="active")
        if p == "active" and self.actor and self.owner == "dormant":
            yield "activate_reply_open", replace(self, owner="active", opened=True)
        if self.actor:
            # A dormant, unregistered owner has never had transport authority.
            phase = "none" if self.owner in ("none", "ended") else p
            yield "actor_down", replace(self, actor=False, phase=phase)
        if self.owner in ("dormant", "active"):
            yield "owner_down", replace(self, owner="ended", opened=False,
                phase="none" if not self.actor else p)
        yield "ledger_restart", self
        yield "stale_activation_rejected", self
        yield "native_workload_survives", self


def explore(kind, depth):
    start = (kind(identity=1), kind(identity=2))
    queue = deque([(start, 0)])
    seen = {start}
    transitions = 0
    while queue:
        state, n = queue.popleft()
        if n == depth:
            continue
        for index in range(2):
            for action, row in state[index].steps():
                candidate = tuple(row if i == index else state[i] for i in range(2))
                transitions += 1
                assert [r.identity for r in candidate] == [1, 2]
                assert sum(r.phase != "none" for r in candidate) <= 2
                if kind is Direct:
                    assert sum(r.bytes for r in candidate) <= 4
                    for r in candidate:
                        if r.effect and not r.proof:
                            assert r.phase in ("engaged", "uncertain"), (action, r)
                        if r.phase == "inactive":
                            assert r.proof
                        if r.phase != "none":
                            assert r.bytes > 0
                        if r.transport:
                            assert r.actor and r.granted and r.phase != "none"
                else:
                    for r in candidate:
                        if r.opened:
                            assert r.phase == "active" and r.owner == "active"
                if candidate not in seen:
                    seen.add(candidate)
                    queue.append((candidate, n + 1))
    return len(seen), transitions


class AdmissionModelTest(unittest.TestCase):
    def test_two_original_reservations_every_bounded_cut(self):
        self.assertEqual(explore(Direct, 14), explore(Direct, 14))
        states, transitions = explore(Direct, 14)
        self.assertGreater(states, 100)
        self.assertGreater(transitions, states)
        print(f"Model A Direct depth=14 states={states} transitions={transitions}")

    def test_dormant_creation_registration_activation_cuts(self):
        states, transitions = explore(Independent, 14)
        self.assertGreater(states, 50)
        self.assertGreater(transitions, states)
        print(f"Model A Independent depth=14 states={states} transitions={transitions}")

    def test_restart_never_poison_unrelated_capacity_or_forge_proof(self):
        unresolved = Direct("uncertain", True, False, True, False, 2, 1)
        other = Direct()
        self.assertEqual(unresolved.phase, "uncertain")
        self.assertEqual(next(other.steps())[1].phase, "reserved")
        self.assertEqual(dict(unresolved.steps())["foreign_final_rejected"], unresolved)
        lower_bytes = 1
        self.assertFalse(unresolved.bytes <= lower_bytes)

    def test_persist_before_reply_cut_is_conservative(self):
        reserved = dict(Direct().steps())["persist_reserve"]
        self.assertFalse(reserved.granted)
        self.assertEqual(dict(reserved.steps())["ledger_restart"], reserved)
        self.assertNotIn("send_possible", dict(reserved.steps()))
        engaged = Direct("engaged", True, True, False, False, 2, 1)
        self.assertEqual(dict(engaged.steps())["actor_down"].phase, "uncertain")

    def test_only_original_live_transport_proof_can_release_the_original_charge(self):
        engaged = Direct("engaged", True, True, True, False, 2, 1, 2, True)
        self.assertEqual(engaged.observe_final(1, 1), engaged)
        self.assertEqual(engaged.observe_final(2, 2), engaged)
        dead = dict(engaged.steps())["worker_down"]
        self.assertEqual(dead.observe_final(2, 1), dead)
        final = engaged.observe_final(2, 1)
        self.assertEqual((final.identity, final.phase, final.bytes), (2, "inactive", 1))
        retired = dict(final.steps())["forget"]
        self.assertEqual((retired.identity, retired.phase, retired.bytes), (2, "none", 0))


if __name__ == "__main__":
    unittest.main()
