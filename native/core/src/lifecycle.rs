//! Absolute grace and cleanup decisions shared by direct and independent owners.
use alloc::{string::String, vec::Vec};
use core::time::Duration;

/// Native observation of the exact owned root, process group or Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Population {
    Empty,
    Populated,
}

// Grace and force share one absolute upper bound. A skipped/failed stage
// consumes no grace; an explicit kill never restarts the schedule.
pub struct Grace {
    stages: alloc::vec::IntoIter<(String, u64)>,
    at: Duration,
    end: Duration,
    force_budget: Duration,
}

impl Grace {
    pub fn new(plan: Vec<(String, u64)>, now: Duration, force_budget: Duration) -> Self {
        // START validation bounds the number and duration of stages.
        let grace = Duration::from_millis(
            plan.iter()
                .filter(|(stage, _)| stage != "kill")
                .map(|(_, ms)| ms)
                .sum(),
        );
        Self {
            stages: plan.into_iter(),
            at: now,
            end: now.saturating_add(grace).saturating_add(force_budget),
            force_budget,
        }
    }
    pub fn at(&self) -> Duration {
        self.at
    }
    pub fn next_stage(&mut self, now: Duration) -> Option<(String, u64)> {
        if now >= self.end - self.force_budget {
            return None;
        }
        self.stages.next()
    }
    pub fn defer(&mut self, now: Duration, ms: u64) {
        self.at = (now.saturating_add(Duration::from_millis(ms))).min(self.end - self.force_budget);
    }
    pub fn remaining_force(&self, now: Duration) -> Duration {
        self.end.saturating_sub(now).min(self.force_budget)
    }
}

// Cleanup is independent of the execution decision and drain. Only native
// evidence can confirm it. A budget expiry publishes uncertainty, not a new
// force attempt or permission to release the original custody object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CleanupState {
    Pending,
    ObservationFailed,
    TimedOut,
    Confirmed,
}

pub struct Cleanup {
    deadline: Duration,
    next: Option<Duration>,
    state: CleanupState,
    poll_population: bool,
    force_failed: bool,
}

impl Cleanup {
    pub fn new(now: Duration, budget: Duration, poll_population: bool) -> Self {
        Self {
            deadline: now.saturating_add(budget),
            next: Some(now),
            state: CleanupState::Pending,
            poll_population,
            force_failed: false,
        }
    }
    pub fn force_failed(&mut self) {
        self.force_failed = true;
    }
    pub fn state(&self) -> CleanupState {
        self.state
    }
    pub fn next_probe(&self) -> Option<Duration> {
        self.next
    }
    pub fn observe(
        &mut self,
        now: Duration,
        root_observed: bool,
        population: Option<Population>,
        root_failed: bool,
    ) {
        if self.next.is_none() {
            return;
        }
        self.state = match population {
            Some(Population::Empty) if root_observed => CleanupState::Confirmed,
            _ if self.state != CleanupState::Pending => self.state,
            None => CleanupState::ObservationFailed,
            _ if root_failed || self.force_failed => CleanupState::ObservationFailed,
            _ if now >= self.deadline => CleanupState::TimedOut,
            _ => CleanupState::Pending,
        };
        self.next = match self.state {
            CleanupState::Confirmed => None,
            CleanupState::Pending if self.poll_population || root_observed => {
                Some((now.saturating_add(Duration::from_millis(25))).min(self.deadline))
            }
            CleanupState::Pending => Some(self.deadline),
            _ => Some(now.saturating_add(Duration::from_secs(1))),
        };
    }
}

#[cfg(test)]
mod cleanup_tests {
    use super::*;
    use alloc::vec;

    #[test]
    fn grace_does_not_extend_force_budget() {
        let t = Duration::ZERO;
        let force = Duration::from_secs(5);
        let mut g = Grace::new(
            vec![
                ("interrupt".into(), 100),
                ("terminate".into(), 200),
                ("kill".into(), 0),
            ],
            t,
            force,
        );
        assert_eq!(g.at(), t);
        assert_eq!(g.next_stage(t).unwrap().0, "interrupt");
        // First signal failed; no wait. Second signal received late.
        assert_eq!(g.next_stage(t).unwrap().0, "terminate");
        g.defer(t + Duration::from_millis(250), 200);
        assert_eq!(g.at(), t + Duration::from_millis(300));
        assert!(g.next_stage(g.at()).is_none());
        assert_eq!(
            g.remaining_force(t + Duration::from_secs(1)),
            Duration::from_millis(4300)
        );
        assert_eq!(g.remaining_force(t), force);
        assert_eq!(
            g.remaining_force(t + Duration::from_secs(6)),
            Duration::ZERO
        );
    }

    #[test]
    fn cleanup_budget_does_not_release_custody_or_reset_on_observation() {
        let t = Duration::ZERO;
        let end = t + Duration::from_millis(50);
        let mut c = Cleanup::new(t, Duration::from_millis(50), false);
        c.observe(t, false, Some(Population::Empty), false);
        assert_eq!(c.state(), CleanupState::Pending);
        c.observe(
            end - Duration::from_millis(1),
            true,
            Some(Population::Populated),
            false,
        );
        assert_eq!(c.next_probe(), Some(end));
        c.observe(end, true, Some(Population::Populated), false);
        assert_eq!(c.state(), CleanupState::TimedOut);
        assert_eq!(c.next_probe(), Some(end + Duration::from_secs(1)));
        c.observe(end + Duration::from_secs(1), true, None, false);
        assert_eq!(c.state(), CleanupState::TimedOut);
        c.observe(
            end + Duration::from_secs(2),
            true,
            Some(Population::Empty),
            false,
        );
        assert_eq!(c.state(), CleanupState::Confirmed);
        assert_eq!(c.next_probe(), None);
        c.observe(
            end + Duration::from_secs(3),
            true,
            Some(Population::Populated),
            false,
        );
        assert_eq!(c.state(), CleanupState::Confirmed);
    }

    #[test]
    fn force_failure_and_missing_root_are_not_confirmation() {
        let t = Duration::ZERO;
        let mut c = Cleanup::new(t, Duration::from_secs(5), false);
        c.force_failed();
        c.observe(t, false, Some(Population::Empty), false);
        assert_eq!(c.state(), CleanupState::ObservationFailed);
        assert!(c.next_probe().is_some());
        c.observe(
            t + Duration::from_secs(1),
            true,
            Some(Population::Empty),
            false,
        );
        assert_eq!(c.state(), CleanupState::Confirmed);
    }
}
