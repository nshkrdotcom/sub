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

#[derive(Default)]
pub struct OwnerPolicy {
    epoch: Epoch,
    attached: bool,
    sealed: bool,
    sequence: Sequence,
    control: Control,
    acquisition: Acquisition,
}

impl OwnerPolicy {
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
