//! Execution decisions end at observed root exit. Drain and cleanup may outlive them.
#[cfg(target_os = "linux")]
use crate::linux::Root;
#[cfg(windows)]
use crate::windows::Root;
use futures_util::future::{Either, select};
use std::{
    io,
    pin::pin,
    process::ExitStatus,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Cancel,
    TotalDeadline,
    IdleDeadline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Stopping(Stop),
    Exited {
        status: ExitStatus,
        stop: Option<Stop>,
        elapsed: Duration,
    },
}

/// A snapshot of the owned Job or delegated subtree, independent of root and EOF.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Population {
    Empty,
    Populated,
    Unverified,
}

pub struct Execution {
    root: Root,
    started: Instant,
    event: Option<Event>,
}

impl Execution {
    pub fn new(root: Root, started: Instant) -> Self {
        Self {
            root,
            started,
            event: None,
        }
    }

    pub fn current(&self) -> Option<Event> {
        self.event
    }

    /// Report a stop once, then wait only for native exit. The caller owns
    /// the stop source and any grace deadline. Dropping this wait keeps custody.
    pub async fn next(&mut self, stop: impl Future<Output = Stop>) -> io::Result<Event> {
        let (status, stop) = match self.event {
            Some(exit @ Event::Exited { .. }) => return Ok(exit),
            Some(Event::Stopping(reason)) => (self.root.wait().await?, Some(reason)),
            None => {
                let first = {
                    match select(pin!(self.root.wait()), pin!(stop)).await {
                        Either::Left((status, _)) => Either::Left(status?),
                        Either::Right((reason, _)) => Either::Right(reason),
                    }
                };
                match first {
                    Either::Left(status) => (status, None),
                    Either::Right(reason) => {
                        // A stop may coincide with exit before the wait callback runs.
                        let Some(status) = self.root.try_wait()? else {
                            let event = Event::Stopping(reason);
                            self.event = Some(event);
                            return Ok(event);
                        };
                        (status, None)
                    }
                }
            }
        };
        let exit = Event::Exited {
            status,
            stop,
            elapsed: self.started.elapsed(),
        };
        self.event = Some(exit);
        Ok(exit)
    }

    /// Query again after force. An observation error leaves custody unchanged.
    pub fn population(&self) -> io::Result<Population> {
        self.root.population()
    }

    /// Failure to force the workload leaves the stop decision and custody intact.
    pub fn terminate(&self) -> io::Result<()> {
        if self.event.is_none() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.root.terminate()
    }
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
    UnverifiedGroup,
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
            Ok(Population::Unverified) if root_observed => CleanupState::UnverifiedGroup,
            _ if self.state != CleanupState::Pending => self.state,
            Err(_) => CleanupState::ObservationFailed,
            _ if root_failed || self.force_failed => CleanupState::ObservationFailed,
            _ if now >= self.deadline => CleanupState::TimedOut,
            _ => CleanupState::Pending,
        };
        self.next = match self.state {
            CleanupState::Confirmed | CleanupState::UnverifiedGroup => None,
            CleanupState::Pending => Some((now + Duration::from_millis(10)).min(self.deadline)),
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

    #[test]
    fn group_without_proof_never_confirms() {
        let t = Instant::now();
        let mut c = Cleanup::new(t, Duration::from_secs(5));
        c.observe(t, true, Ok(Population::Unverified), false);
        assert_eq!(c.state(), CleanupState::UnverifiedGroup);
        assert_eq!(c.next_probe(), None);
    }
}
