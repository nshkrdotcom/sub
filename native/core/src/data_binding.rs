//! Pure association authority. Physical endpoint retirement is a separate
//! observation and never follows merely from a timeout or UNBIND receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Token {
    pub epoch: u64,
    pub generation: u64,
    pub id: [u8; 32],
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Offer {
    pub token: Token,
    pub end: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Exhausted,
    Expired,
    Stale,
    Retiring,
}
#[derive(Default, Debug)]
pub struct Binding {
    generation: u64,
    pending: Option<Offer>,
    current: Option<Token>,
    ready: bool,
    retiring: Option<Token>,
}
impl Binding {
    pub fn pending(&self) -> Option<Offer> {
        self.pending
    }
    pub fn current(&self) -> Option<Token> {
        self.current
    }
    pub fn retiring(&self) -> Option<Token> {
        self.retiring
    }
    pub fn ready(&self) -> bool {
        self.current.is_some() && self.ready
    }
    pub fn offer(&mut self, epoch: u64, id: [u8; 32], now: u64, end: u64) -> Result<Offer, Error> {
        if epoch == 0 || id == [0; 32] {
            return Err(Error::Invalid);
        }
        if now >= end {
            return Err(Error::Expired);
        }
        let generation = self.generation.checked_add(1).ok_or(Error::Exhausted)?;
        if let Some(current) = self.current {
            if self.retiring.is_some() {
                return Err(Error::Retiring);
            }
            self.retiring = Some(current);
            self.current = None;
        }
        self.ready = false;
        let offer = Offer {
            token: Token {
                epoch,
                generation,
                id,
            },
            end,
        };
        self.generation = generation;
        self.pending = Some(offer);
        Ok(offer)
    }
    pub fn consume(&mut self, expected: Token, now: u64) -> Result<(), Error> {
        let offer = self.pending.ok_or(Error::Stale)?;
        if offer.token != expected {
            return Err(Error::Stale);
        }
        if now >= offer.end {
            self.pending = None;
            return Err(Error::Expired);
        }
        if self.retiring.is_some() {
            return Err(Error::Retiring);
        }
        self.pending = None;
        self.current = Some(expected);
        self.ready = false;
        Ok(())
    }
    pub fn flushed_ready(&mut self, expected: Token) -> Result<(), Error> {
        if self.current != Some(expected) {
            return Err(Error::Stale);
        }
        self.ready = true;
        Ok(())
    }
    /// Compare-and-retire revokes authority immediately. Its `true` receipt
    /// does not release the retained physical resource charge.
    pub fn retire(&mut self, expected: Token) -> bool {
        if self.current == Some(expected) {
            if self.retiring.is_some() {
                return false;
            }
            self.current = None;
            self.ready = false;
            self.retiring = Some(expected);
            true
        } else if self.pending.is_some_and(|offer| offer.token == expected) {
            self.pending = None;
            true
        } else {
            false
        }
    }
    pub fn disposed(&mut self, expected: Token) -> bool {
        if self.retiring == Some(expected) {
            self.retiring = None;
            true
        } else {
            false
        }
    }
    pub fn retire_epoch(&mut self, epoch: u64) -> bool {
        let token = self
            .current
            .filter(|token| token.epoch == epoch)
            .or_else(|| {
                self.pending
                    .filter(|offer| offer.token.epoch == epoch)
                    .map(|offer| offer.token)
            });
        token.is_some_and(|token| self.retire(token))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stale_unbind_and_delayed_disposal_cannot_retire_a_successor() {
        let mut state = Binding::default();
        let old = state.offer(1, [1; 32], 0, 10).unwrap().token;
        state.consume(old, 1).unwrap();
        state.flushed_ready(old).unwrap();
        assert!(state.retire(old));
        assert!(!state.ready());
        let new = state.offer(2, [2; 32], 2, 9).unwrap().token;
        assert_eq!(state.consume(new, 3), Err(Error::Retiring));
        assert!(!state.retire(old));
        assert!(state.disposed(old));
        state.consume(new, 4).unwrap();
        state.flushed_ready(new).unwrap();
        assert!(!state.retire(old));
        assert!(!state.disposed(old));
        assert_eq!(state.current(), Some(new));
        assert!(state.ready());
    }
    #[test]
    fn ticket_is_one_use_and_original_expiry_never_moves() {
        let mut state = Binding::default();
        let token = state.offer(1, [1; 32], 5, 8).unwrap().token;
        assert_eq!(
            state.consume(
                Token {
                    id: [2; 32],
                    ..token
                },
                7
            ),
            Err(Error::Stale)
        );
        assert_eq!(state.pending().unwrap().end, 8);
        state.consume(token, 7).unwrap();
        assert_eq!(state.consume(token, 7), Err(Error::Stale));
        assert!(!state.ready());
        assert!(state.retire(token));
        assert!(state.disposed(token));
        let next = state.offer(1, [3; 32], 8, 9).unwrap().token;
        assert_eq!(state.consume(next, 9), Err(Error::Expired));
        assert!(state.current().is_none());
        state.generation = u64::MAX;
        assert_eq!(state.offer(1, [4; 32], 9, 10), Err(Error::Exhausted));
    }
}
