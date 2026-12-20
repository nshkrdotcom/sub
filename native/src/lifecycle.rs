//! Absolute grace and cleanup decisions shared by direct and independent owners.
use std::{io, time::Duration};

/// Native observation of the exact owned root, process group or Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Population {
    Empty,
    Populated,
}

// Grace and force share one absolute upper bound. A skipped/failed stage
// consumes no grace; an explicit kill never restarts the schedule.
pub(crate) struct Grace {
    stages: std::vec::IntoIter<(String, u64)>,
    at: tokio::time::Instant,
    end: tokio::time::Instant,
    force_budget: Duration,
}

impl Grace {
    pub(crate) fn new(
        plan: Vec<(String, u64)>,
        now: tokio::time::Instant,
        force_budget: Duration,
    ) -> Self {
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
            end: now + grace + force_budget,
            force_budget,
        }
    }
    pub(crate) fn at(&self) -> tokio::time::Instant {
        self.at
    }
    pub(crate) fn next_stage(&mut self, now: tokio::time::Instant) -> Option<(String, u64)> {
        if now >= self.end - self.force_budget {
            return None;
        }
        self.stages.next()
    }
    pub(crate) fn defer(&mut self, now: tokio::time::Instant, ms: u64) {
        self.at = (now + Duration::from_millis(ms)).min(self.end - self.force_budget);
    }
    pub(crate) fn remaining_force(&self, now: tokio::time::Instant) -> Duration {
        self.end
            .saturating_duration_since(now)
            .min(self.force_budget)
    }
}

// Cleanup is independent of the execution decision and drain. Only native
// evidence can confirm it. A budget expiry publishes uncertainty, not a new
// force attempt or permission to release the original custody object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CleanupState {
    Pending,
    ObservationFailed,
    TimedOut,
    Confirmed,
}

pub(crate) struct Cleanup {
    deadline: tokio::time::Instant,
    next: Option<tokio::time::Instant>,
    state: CleanupState,
    force_failed: bool,
}

impl Cleanup {
    pub(crate) fn new(now: tokio::time::Instant, budget: Duration) -> Self {
        Self {
            deadline: now + budget,
            next: Some(now),
            state: CleanupState::Pending,
            force_failed: false,
        }
    }
    pub(crate) fn force_failed(&mut self) {
        self.force_failed = true;
    }
    pub(crate) fn state(&self) -> CleanupState {
        self.state
    }
    pub(crate) fn next_probe(&self) -> Option<tokio::time::Instant> {
        self.next
    }
    pub(crate) fn observe(
        &mut self,
        now: tokio::time::Instant,
        root_observed: bool,
        population: io::Result<Population>,
        root_failed: bool,
    ) {
        if self.next.is_none() {
            return;
        }
        self.state = match population {
            Ok(Population::Empty) if root_observed => CleanupState::Confirmed,
            _ if self.state != CleanupState::Pending => self.state,
            Err(_) => CleanupState::ObservationFailed,
            _ if root_failed || self.force_failed => CleanupState::ObservationFailed,
            _ if now >= self.deadline => CleanupState::TimedOut,
            _ => CleanupState::Pending,
        };
        self.next = match self.state {
            CleanupState::Confirmed => None,
            CleanupState::Pending if cfg!(windows) || root_observed => {
                Some((now + Duration::from_millis(25)).min(self.deadline))
            }
            CleanupState::Pending => Some(self.deadline),
            _ => Some(now + Duration::from_secs(1)),
        };
    }
}

#[cfg(test)]
mod cleanup_tests {
    use super::*;
    use tokio::time::Instant;

    #[test]
    fn grace_does_not_extend_force_budget() {
        let t = Instant::now();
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
        let t = Instant::now();
        let end = t + Duration::from_millis(50);
        let mut c = Cleanup::new(t, Duration::from_millis(50));
        c.observe(t, false, Ok(Population::Empty), false);
        assert_eq!(c.state(), CleanupState::Pending);
        c.observe(
            end - Duration::from_millis(1),
            true,
            Ok(Population::Populated),
            false,
        );
        assert_eq!(c.next_probe(), Some(end));
        c.observe(end, true, Ok(Population::Populated), false);
        assert_eq!(c.state(), CleanupState::TimedOut);
        assert_eq!(c.next_probe(), Some(end + Duration::from_secs(1)));
        c.observe(
            end + Duration::from_secs(1),
            true,
            Err(io::Error::other("injected")),
            false,
        );
        assert_eq!(c.state(), CleanupState::TimedOut);
        c.observe(
            end + Duration::from_secs(2),
            true,
            Ok(Population::Empty),
            false,
        );
        assert_eq!(c.state(), CleanupState::Confirmed);
        assert_eq!(c.next_probe(), None);
        c.observe(
            end + Duration::from_secs(3),
            true,
            Ok(Population::Populated),
            false,
        );
        assert_eq!(c.state(), CleanupState::Confirmed);
    }

    #[test]
    fn force_failure_and_missing_root_are_not_confirmation() {
        let t = Instant::now();
        let mut c = Cleanup::new(t, Duration::from_secs(5));
        c.force_failed();
        c.observe(t, false, Ok(Population::Empty), false);
        assert_eq!(c.state(), CleanupState::ObservationFailed);
        assert!(c.next_probe().is_some());
        c.observe(
            t + Duration::from_secs(1),
            true,
            Ok(Population::Empty),
            false,
        );
        assert_eq!(c.state(), CleanupState::Confirmed);
    }
}
