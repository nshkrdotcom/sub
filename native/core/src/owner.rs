#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Acquisition {
    #[default]
    Refused,
    Uncertain,
    NoExecution,
    Acquired,
}

impl Acquisition {
    pub fn negative(self) -> bool {
        matches!(self, Self::Refused | Self::NoExecution)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Control {
    #[default]
    None,
    Cancel,
    Kill,
}

#[derive(Clone, Copy, Default)]
struct Epoch(u64);
#[derive(Clone, Copy, Default)]
struct Sequence(u64);

use crate::lifecycle::CleanupState;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Termination {
    Cancelled,
    OwnerDown,
    VmDown,
    Deadline,
    SpawnError,
    OutputQuota,
    SpoolFailure,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    Ignore,
    StartGrace,
    Force,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Prepared,
    Starting,
    Running,
    Finalizing,
    Finalized,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Final {
    pub sequence: u64,
    pub reason: Option<Termination>,
    pub cleanup: CleanupState,
}

#[derive(Default)]
pub struct OwnerPolicy {
    epoch: Epoch,
    attached: bool,
    sealed: bool,
    sequence: Sequence,
    control: Control,
    acquisition: Acquisition,
    reason: Option<Termination>,
    exited: bool,
    frozen: Option<Final>,
}

impl OwnerPolicy {
    pub fn reason(&self) -> Option<Termination> {
        self.reason
    }
    pub fn phase(&self, failed: bool) -> Phase {
        if self.frozen.is_some() {
            Phase::Finalized
        } else if self.exited || self.reason.is_some() || failed {
            Phase::Finalizing
        } else if self.acquisition == Acquisition::Acquired {
            Phase::Running
        } else if self.sealed {
            Phase::Starting
        } else {
            Phase::Prepared
        }
    }
    pub fn observe_exit(&mut self) -> bool {
        if self.exited || self.acquisition != Acquisition::Acquired {
            return false;
        }
        self.exited = true;
        self.changed();
        true
    }
    // The adapter samples root exit immediately before requesting a stop.
    pub fn stop(&mut self, reason: Termination, grace: bool) -> Stop {
        if self.acquisition != Acquisition::Acquired || self.frozen.is_some() {
            return Stop::Ignore;
        }
        if self.exited {
            return Stop::Force;
        }
        if self.reason.is_some() {
            return if grace { Stop::Ignore } else { Stop::Force };
        }
        self.reason = Some(reason);
        if grace { Stop::StartGrace } else { Stop::Force }
    }
    pub fn freeze(&mut self, drained: bool, cleanup: CleanupState) -> Option<Final> {
        if self.frozen.is_some() || !self.exited || !drained || cleanup == CleanupState::Pending {
            return None;
        }
        self.changed();
        self.frozen = Some(Final {
            sequence: self.sequence(),
            reason: self.reason,
            cleanup,
        });
        self.frozen
    }
    pub fn epoch(&self) -> u64 {
        self.epoch.0
    }
    pub fn attached(&self) -> bool {
        self.attached
    }
    pub fn sealed(&self) -> bool {
        self.sealed
    }
    pub fn sequence(&self) -> u64 {
        self.sequence.0
    }
    pub fn control(&self) -> Control {
        self.control
    }
    pub fn acquisition(&self) -> Acquisition {
        self.acquisition
    }
    pub fn attach(&mut self) -> Option<u64> {
        if self.attached {
            return None;
        }
        self.epoch.0 = self.epoch.0.checked_add(1)?;
        self.attached = true;
        Some(self.epoch.0)
    }
    pub fn retire(&mut self, epoch: u64) -> bool {
        if self.attached && self.epoch.0 == epoch {
            self.attached = false;
            true
        } else {
            false
        }
    }
    pub fn seal(&mut self) {
        self.sealed = true;
    }
    pub fn changed(&mut self) {
        self.sequence.0 = self
            .sequence
            .0
            .checked_add(1)
            .expect("event sequence exhausted");
    }
    pub fn request(&mut self, request: Control) -> bool {
        if request <= self.control {
            return false;
        }
        self.control = request;
        self.changed();
        true
    }
    pub fn enter_launch(&mut self) -> bool {
        if !self.sealed || self.acquisition != Acquisition::Refused {
            return false;
        }
        self.acquisition = Acquisition::Uncertain;
        true
    }
    pub fn complete_launch(&mut self, acquired: bool) -> bool {
        if self.acquisition != Acquisition::Uncertain {
            return false;
        }
        self.acquisition = if acquired {
            Acquisition::Acquired
        } else {
            Acquisition::NoExecution
        };
        true
    }
}

#[test]
fn one_launch_and_monotone_control_across_takeovers() {
    let mut p = OwnerPolicy::default();
    assert!(!p.enter_launch());
    p.seal();
    assert!(p.enter_launch());
    assert!(!p.enter_launch());
    assert!(p.complete_launch(true));
    assert!(!p.complete_launch(false));
    assert!(p.request(Control::Kill));
    assert!(!p.request(Control::Cancel));
    assert_eq!(p.sequence(), 1);
    assert_eq!(p.attach(), Some(1));
    assert!(p.retire(1));
    assert_eq!(p.attach(), Some(2));
    assert!(!p.retire(1));
    assert!(!p.enter_launch());
    assert!(p.retire(2));
    p.epoch = Epoch(u64::MAX);
    assert_eq!(p.attach(), None);
    assert!(!p.attached());
}

#[test]
fn generated_orders_never_repeat_launch_or_revive_stale_attachment() {
    for seed in 1..=128_u64 {
        let mut random = seed;
        let mut owner = OwnerPolicy::default();
        let mut launches = 0;
        let mut trace = Vec::new();
        for _ in 0..64 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            let event = random >> 61;
            trace.push(event);
            let before = (owner.control(), owner.sequence(), owner.epoch());
            match event {
                0 => owner.seal(),
                1 => launches += u32::from(owner.enter_launch()),
                2 => {
                    owner.complete_launch(random & 1 == 0);
                }
                3 => {
                    owner.attach();
                }
                4 => {
                    owner.retire(owner.epoch());
                }
                5 => {
                    assert!(
                        !owner.retire(owner.epoch().wrapping_sub(1)),
                        "{seed} {trace:?}"
                    );
                }
                6 => {
                    owner.request(Control::Cancel);
                }
                _ => {
                    owner.request(Control::Kill);
                }
            }
            assert!(
                launches <= 1
                    && owner.control() >= before.0
                    && owner.sequence() >= before.1
                    && owner.epoch() >= before.2,
                "{seed} {trace:?}"
            );
        }
    }
}

#[test]
fn exit_order_and_late_confirmation_do_not_rewrite_a_frozen_result() {
    for exited_first in [true, false] {
        let mut p = OwnerPolicy::default();
        p.seal();
        assert!(p.enter_launch() && p.complete_launch(true));
        assert_eq!(p.phase(false), Phase::Running);
        if exited_first {
            assert!(p.observe_exit());
            assert_eq!(p.stop(Termination::Cancelled, true), Stop::Force);
        } else {
            assert_eq!(p.stop(Termination::Cancelled, true), Stop::StartGrace);
            assert_eq!(p.stop(Termination::Deadline, true), Stop::Ignore);
            assert_eq!(p.stop(Termination::OwnerDown, false), Stop::Force);
            assert_eq!(p.freeze(true, CleanupState::TimedOut), None);
            assert!(p.observe_exit());
        }
        assert!(!p.observe_exit());
        assert_eq!(p.phase(false), Phase::Finalizing);
        assert_eq!(p.freeze(true, CleanupState::Pending), None);
        assert_eq!(p.freeze(false, CleanupState::Confirmed), None);
        let frozen = p.freeze(true, CleanupState::TimedOut).unwrap();
        assert_eq!(
            frozen.reason,
            (!exited_first).then_some(Termination::Cancelled)
        );
        assert_eq!(p.phase(false), Phase::Finalized);
        assert_eq!(p.freeze(true, CleanupState::Confirmed), None);
        assert_eq!(p.frozen, Some(frozen));
    }
}
