//! Remote Direct proof and bounded lease policy. Time and fresh nonce bytes
//! are observations supplied by the product; this module performs no I/O.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Challenge {
    pub sequence: u64,
    pub nonce: [u8; 32],
    pub response_end: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub sequence: u64,
    pub remaining_ms: u64,
    pub extended: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Early,
    Expired,
    Stale,
    Exhausted,
}
#[derive(Debug)]
pub struct Lease {
    lease_ms: u64,
    startup_end: u64,
    pending: Option<Challenge>,
    accepted: Option<(Challenge, u64)>,
    next_at: Option<u64>,
    stopped: bool,
}
impl Lease {
    pub fn new(lease_ms: u64, startup_end: u64) -> Result<Self, Error> {
        if !(1000..=60_000).contains(&lease_ms) || startup_end == 0 {
            return Err(Error::Invalid);
        }
        Ok(Self {
            lease_ms,
            startup_end,
            pending: None,
            accepted: None,
            next_at: None,
            stopped: false,
        })
    }
    pub fn cadence(&self) -> u64 {
        1000.min(self.lease_ms / 3)
    }
    pub fn pending(&self) -> Option<Challenge> {
        self.pending
    }
    pub fn next_at(&self) -> Option<u64> {
        self.next_at
    }
    pub fn end(&self) -> Option<u64> {
        self.accepted.map(|(_, end)| end)
    }
    pub fn live(&self, now: u64) -> bool {
        !self.stopped && self.end().is_some_and(|end| now < end)
    }
    pub fn stop(&mut self) {
        self.stopped = true;
        self.pending = None;
        self.next_at = None;
    }
    pub fn issue(&mut self, now: u64, nonce: [u8; 32]) -> Result<Challenge, Error> {
        if self.stopped {
            return Err(Error::Expired);
        }
        if let Some(pending) = self.pending {
            if now >= pending.response_end {
                self.stop();
                return Err(Error::Expired);
            }
            return Ok(pending);
        }
        if nonce == [0; 32] {
            return Err(Error::Invalid);
        }
        let (sequence, response_end) = match self.accepted {
            None => (
                1,
                self.startup_end
                    .min(now.checked_add(self.lease_ms).ok_or(Error::Exhausted)?),
            ),
            Some((last, end)) => {
                if now >= end {
                    self.stop();
                    return Err(Error::Expired);
                }
                if self.next_at.is_some_and(|at| now < at) {
                    return Err(Error::Early);
                }
                let sequence = last.sequence.checked_add(1).ok_or_else(|| {
                    self.stop();
                    Error::Exhausted
                })?;
                (sequence, end)
            }
        };
        if now >= response_end {
            self.stop();
            return Err(Error::Expired);
        }
        let challenge = Challenge {
            sequence,
            nonce,
            response_end,
        };
        self.pending = Some(challenge);
        Ok(challenge)
    }
    pub fn echo(&mut self, sequence: u64, nonce: [u8; 32], now: u64) -> Result<Receipt, Error> {
        if self.stopped {
            return Err(Error::Expired);
        }
        if let Some((accepted, end)) = self.accepted {
            if accepted.sequence == sequence && accepted.nonce == nonce {
                if now >= end {
                    self.stop();
                    return Err(Error::Expired);
                }
                return Ok(Receipt {
                    sequence,
                    remaining_ms: end - now,
                    extended: false,
                });
            }
        }
        let pending = self.pending.ok_or(Error::Stale)?;
        if pending.sequence != sequence || pending.nonce != nonce {
            return Err(Error::Stale);
        }
        if now >= pending.response_end {
            self.stop();
            return Err(Error::Expired);
        }
        let end = now.checked_add(self.lease_ms).ok_or(Error::Exhausted)?;
        let next = now.checked_add(self.cadence()).ok_or(Error::Exhausted)?;
        self.pending = None;
        self.accepted = Some((pending, end));
        self.next_at = Some(next);
        Ok(Receipt {
            sequence,
            remaining_ms: self.lease_ms,
            extended: true,
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_first_proof_and_duplicate_echo_do_not_extend_each_other() {
        for ttl in [1000, 5000, 60_000] {
            let mut lease = Lease::new(ttl, 100_000).unwrap();
            assert!(!lease.live(0));
            let first = lease.issue(0, [1; 32]).unwrap();
            assert_eq!(lease.issue(1, [9; 32]).unwrap(), first);
            assert_eq!(lease.echo(1, [1; 32], 2).unwrap().remaining_ms, ttl);
            let end = lease.end().unwrap();
            assert!(lease.next_at().unwrap() < end);
            let duplicate = lease.echo(1, [1; 32], 3).unwrap();
            assert!(!duplicate.extended);
            assert_eq!(lease.end(), Some(end));
            let next = lease.issue(lease.next_at().unwrap(), [2; 32]).unwrap();
            assert_eq!(next.response_end, end);
            assert_eq!(lease.echo(2, [2; 32], end), Err(Error::Expired));
            assert!(!lease.live(end));
            assert_eq!(lease.echo(1, [1; 32], end), Err(Error::Expired));
        }
    }
    #[test]
    fn first_proof_cannot_cross_startup_end_or_revive_after_stop() {
        let mut lease = Lease::new(5000, 7).unwrap();
        assert_eq!(lease.issue(1, [1; 32]).unwrap().response_end, 7);
        assert_eq!(lease.echo(1, [1; 32], 7), Err(Error::Expired));
        assert_eq!(lease.issue(8, [2; 32]), Err(Error::Expired));
        let mut lease = Lease::new(1000, 50).unwrap();
        lease.issue(0, [1; 32]).unwrap();
        lease.stop();
        assert_eq!(lease.echo(1, [1; 32], 1), Err(Error::Expired));
    }
}
