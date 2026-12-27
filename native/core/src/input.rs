//! Single pending write. Payload storage and OS polling stay in the adapter.
use alloc::collections::VecDeque;

pub const HISTORY: usize = 4096;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Operation(pub [u8; 16]);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cursor(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completion {
    Pending,
    Written,
    Partial,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub op: Operation,
    pub offset: Cursor,
    pub len: usize,
    pub written: usize,
    pub state: Completion,
}
struct Record {
    receipt: Receipt,
    digest: [u8; 32],
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    Conflict,
    Expired,
    Offset,
    Closed,
    Busy,
}

#[derive(Default)]
pub struct Input {
    history: VecDeque<Record>,
    closing: bool,
    accepted: u64,
    written: u64,
}
impl Input {
    pub fn status(&self, op: Operation) -> Option<Receipt> {
        self.history
            .iter()
            .find(|r| r.receipt.op == op)
            .map(|r| r.receipt)
    }
    pub fn offsets(&self) -> (u64, u64) {
        (self.accepted, self.written)
    }
    pub fn close(&mut self) {
        self.closing = true;
    }
    pub fn closing(&self) -> bool {
        self.closing
    }
    pub fn pending(&self) -> Option<Receipt> {
        self.history
            .back()
            .map(|r| r.receipt)
            .filter(|r| r.state == Completion::Pending)
    }
    pub fn admit(
        &mut self,
        op: Operation,
        offset: Cursor,
        len: usize,
        digest: [u8; 32],
        open: bool,
    ) -> Result<(Receipt, bool), Refusal> {
        if let Some(r) = self.history.iter().find(|r| r.receipt.op == op) {
            return if r.receipt.offset == offset && r.receipt.len == len && r.digest == digest {
                Ok((r.receipt, false))
            } else {
                Err(Refusal::Conflict)
            };
        }
        if offset.0 < self.accepted {
            return Err(Refusal::Expired);
        }
        if offset.0 != self.accepted || !(1..=crate::CHUNK).contains(&len) {
            return Err(Refusal::Offset);
        }
        if !open || self.closing {
            return Err(Refusal::Closed);
        }
        if self.pending().is_some() {
            return Err(Refusal::Busy);
        }
        self.accepted = self
            .accepted
            .checked_add(len as u64)
            .ok_or(Refusal::Offset)?;
        if self.history.len() == HISTORY {
            self.history.pop_front();
        }
        let receipt = Receipt {
            op,
            offset,
            len,
            written: 0,
            state: Completion::Pending,
        };
        self.history.push_back(Record { receipt, digest });
        Ok((receipt, true))
    }
    pub fn advance(&mut self, op: Operation, n: usize) -> Option<Completion> {
        let r = &mut self.history.back_mut()?.receipt;
        if r.op != op || r.state != Completion::Pending || n == 0 || n > r.len - r.written {
            return None;
        }
        r.written += n;
        self.written += n as u64;
        if r.written == r.len {
            r.state = Completion::Written;
        }
        Some(r.state)
    }
    pub fn stop(&mut self, uncertain: bool) {
        if let Some(r) = self.history.back_mut()
            && r.receipt.state == Completion::Pending
        {
            r.receipt.state = if uncertain {
                Completion::Unknown
            } else {
                Completion::Partial
            };
        }
    }
}
#[test]
fn stale_completion_and_close_never_reopen_input() {
    let mut input = Input::default();
    let op = Operation([1; 16]);
    let other = Operation([2; 16]);
    input.admit(op, Cursor(0), 3, [0; 32], true).unwrap();
    assert_eq!(input.advance(other, 2), None);
    assert_eq!(input.advance(op, 1), Some(Completion::Pending));
    input.close();
    input.stop(true);
    assert_eq!(input.advance(op, 2), None);
    assert_eq!(input.offsets(), (3, 1));
    assert_eq!(
        input
            .admit(op, Cursor(0), 3, [0; 32], false)
            .unwrap()
            .0
            .state,
        Completion::Unknown
    );
    assert_eq!(
        input.admit(other, Cursor(3), 1, [0; 32], true),
        Err(Refusal::Closed)
    );
}
