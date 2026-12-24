#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Acquisition {
    #[default]
    Open,
    Admitted,
    Preparing,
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
        } else if self.sealed() {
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
    pub fn sealed(&self) -> bool {
        self.acquisition != Acquisition::Open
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
    pub fn admit(&mut self) -> bool {
        if self.sealed() {
            return false;
        }
        self.acquisition = Acquisition::Admitted;
        true
    }
    pub fn begin_acquisition(&mut self) -> bool {
        if self.acquisition != Acquisition::Admitted || self.control != Control::None {
            return false;
        }
        self.acquisition = Acquisition::Preparing;
        true
    }
    // Only a returned preparation failure proves non-entry. A lost
    // acquisition future leaves the reservation charged.
    pub fn abandon(&mut self) {
        self.acquisition = match self.acquisition {
            Acquisition::Open | Acquisition::Admitted => Acquisition::Refused,
            Acquisition::Preparing => Acquisition::Uncertain,
            other => other,
        };
    }
    pub fn preparation_failed(&mut self) {
        if self.acquisition == Acquisition::Preparing {
            self.acquisition = Acquisition::Refused;
        }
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
    pub fn enter_launch(&mut self) -> Option<Launch<'_>> {
        if self.acquisition != Acquisition::Preparing || self.control != Control::None {
            return None;
        }
        self.acquisition = Acquisition::Uncertain;
        Some(Launch(self))
    }
}

/// The borrow binds completion to exactly this owner. Abandoning an
/// entered launch conservatively leaves its acquisition uncertain.
pub struct Launch<'a>(&'a mut OwnerPolicy);

impl Launch<'_> {
    pub fn acquired(self) {
        self.0.acquisition = Acquisition::Acquired;
    }
    pub fn no_execution(self) {
        self.0.acquisition = Acquisition::NoExecution;
    }
}

#[test]
fn one_launch_and_monotone_control() {
    let mut p = OwnerPolicy::default();
    assert!(p.enter_launch().is_none());
    assert!(p.admit() && p.begin_acquisition());
    p.enter_launch().unwrap().acquired();
    assert!(p.enter_launch().is_none());
    assert!(p.request(Control::Kill));
    assert!(!p.request(Control::Cancel));
    assert_eq!(p.sequence(), 1);
    assert!(p.enter_launch().is_none());
}

#[test]
fn generated_orders_never_repeat_launch() {
    for seed in 1..=128_u64 {
        let mut random = seed;
        let mut owner = OwnerPolicy::default();
        let mut launches = 0;
        let mut trace = alloc::vec::Vec::new();
        for _ in 0..64 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            let event = random >> 61;
            trace.push(event);
            let before = (owner.control(), owner.sequence());
            match event {
                0 => {
                    owner.admit();
                }
                1..=3 => {
                    if let Some(permit) = owner.enter_launch() {
                        launches += 1;
                        if event == 1 {
                            permit.acquired()
                        } else if event == 2 {
                            permit.no_execution()
                        }
                    }
                }
                4 => {
                    owner.begin_acquisition();
                }
                5 => owner.abandon(),
                6 => {
                    owner.request(Control::Cancel);
                }
                _ => {
                    owner.request(Control::Kill);
                }
            }
            assert!(
                launches <= 1 && owner.control() >= before.0 && owner.sequence() >= before.1,
                "{seed} {trace:?}"
            );
        }
    }
}

#[test]
fn exit_order_and_late_confirmation_do_not_rewrite_a_frozen_result() {
    for exited_first in [true, false] {
        let mut p = OwnerPolicy::default();
        assert!(p.admit() && p.begin_acquisition());
        p.enter_launch().unwrap().acquired();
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
