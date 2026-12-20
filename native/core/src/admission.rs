//! A vacant lifetime lock alone never establishes settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Charge {
    Locked,
    Debt,
    Prepared,
    Reclaim,
}

pub fn charge(vacant: bool, terminal: bool, prepared: bool) -> Charge {
    if !vacant {
        Charge::Locked
    } else if terminal {
        Charge::Reclaim
    } else if prepared {
        Charge::Prepared
    } else {
        Charge::Debt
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
    assert_eq!(charge(false, true, false), Charge::Locked);
    assert_eq!(charge(true, false, false), Charge::Debt);
    assert!(!permits(0, 32, u64::MAX, 1, u64::MAX));
    assert_eq!(successor(u128::MAX), None);
}
