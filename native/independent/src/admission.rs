//! A vacant lifetime lock alone never establishes settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Charge {
    Locked,
    Debt,
    Prepared,
    Reclaim,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Reserved,
    Prepared,
    Sealed,
    NeverStarted,
    Settled,
}

impl Phase {
    pub fn permits(self, next: Self) -> bool {
        use Phase::*;
        matches!(
            (self, next),
            (Reserved, Prepared | NeverStarted)
                | (Prepared, Sealed | NeverStarted)
                | (Sealed, NeverStarted | Settled)
        )
    }
    pub fn charge(self, vacant: bool) -> Charge {
        if !vacant {
            return Charge::Locked;
        }
        match self {
            Self::NeverStarted | Self::Settled => Charge::Reclaim,
            Self::Prepared => Charge::Prepared,
            Self::Sealed | Self::Reserved => Charge::Debt,
        }
    }
}

pub fn permits(resident: usize, limit: usize, bytes: u64, request: u64, budget: u64) -> bool {
    resident < limit
        && bytes
            .checked_add(request)
            .is_some_and(|total| total <= budget)
}

pub fn successor(current: u128) -> Option<u128> {
    current.checked_add(1)
}

#[test]
fn no_forgiveness_or_wraparound() {
    assert_eq!(Phase::Settled.charge(false), Charge::Locked);
    for phase in [Phase::Settled, Phase::NeverStarted] {
        assert_eq!(phase.charge(true), Charge::Reclaim);
        assert!(!phase.permits(Phase::Prepared));
        assert!(!phase.permits(Phase::Sealed));
    }
    assert!(!Phase::Prepared.permits(Phase::Settled));
    assert!(!Phase::Sealed.permits(Phase::Prepared));
    assert_eq!(Phase::Sealed.charge(true), Charge::Debt);
    assert!(!permits(0, 32, u64::MAX, 1, u64::MAX));
    assert_eq!(successor(u128::MAX), None);
}
