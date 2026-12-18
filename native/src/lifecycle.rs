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
