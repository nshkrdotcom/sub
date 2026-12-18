//! Native lifecycle, input admission, and retention decisions. No OS resources.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};

const INPUT_BYTES: usize = 1024 * 1024;
const PENDING: usize = 64;
pub const HISTORY: usize = 4096;
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Prepared,
    Starting,
    Running,
    Finalizing,
    Finalized,
}
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Transition {
    StartAuthorized,
    AbortPrepared,
    LaunchObserved,
    BeginFinal,
    FinalPublished,
}
#[derive(Debug, Clone)]
pub struct Lifecycle {
    pub phase: Phase,
    pub sequence: u64,
    pub root: Option<Value>,
    pub result: Option<Value>,
}
impl Default for Lifecycle {
    fn default() -> Self {
        Self {
            phase: Phase::Prepared,
            sequence: 0,
            root: None,
            result: None,
        }
    }
}
impl Lifecycle {
    pub fn step(&mut self, event: Transition) -> Result<(), &'static str> {
        self.phase = match (self.phase, event) {
            (Phase::Prepared, Transition::StartAuthorized) => Phase::Starting,
            (Phase::Prepared, Transition::AbortPrepared) => Phase::Finalizing,
            (Phase::Starting, Transition::LaunchObserved) => Phase::Running,
            (Phase::Starting | Phase::Running, Transition::BeginFinal) => Phase::Finalizing,
            (Phase::Finalizing, Transition::FinalPublished) => Phase::Finalized,
            _ => return Err("invalid_transition"),
        };
        self.sequence += 1;
        Ok(())
    }
    pub fn observe_exit(&mut self, v: Value) {
        if self.root.is_none() {
            self.root = Some(v);
            self.sequence += 1;
        }
    }
}
/// Attachment-local control delivery. One in-flight notification plus a
/// coalesced latest transition is sufficient to recover authoritative state;
/// neither an idle nor a slow controller can accumulate a native event queue.
#[derive(Default)]
pub struct EventWindow {
    pending: Option<(&'static str, Value)>,
    outstanding: Option<u64>,
    acknowledged: Option<u64>,
}
impl EventWindow {
    pub fn offer(&mut self, tag: &'static str, detail: Value) {
        if tag == "finalized" || self.pending.is_none() {
            self.pending = Some((tag, detail));
        } else if self
            .pending
            .as_ref()
            .is_some_and(|(tag, _)| *tag != "finalized")
        {
            self.pending = Some(("monitor_overrun", json!({"latest_tag":tag})));
        }
    }
    pub fn next(&self) -> Option<(&'static str, &Value)> {
        if self.outstanding.is_some() {
            None
        } else {
            self.pending.as_ref().map(|(tag, value)| (*tag, value))
        }
    }
    pub fn sent(&mut self, seq: u64) {
        self.pending = None;
        self.outstanding = Some(seq);
    }
    pub fn acknowledge(&mut self, seq: u64) -> bool {
        if self.outstanding == Some(seq) {
            self.outstanding = None;
            self.acknowledged = Some(seq);
            true
        } else {
            self.acknowledged == Some(seq)
        }
    }
}
struct Receipt {
    digest: [u8; 32],
    offset: u64,
    accepted: usize,
    written: usize,
    state: &'static str,
}
impl Receipt {
    fn value(&self, id: &str) -> Value {
        json!({"op_id":id,"input_offset":self.offset.to_string(),"accepted_bytes":self.accepted,"written_bytes":self.written,"state":self.state})
    }
}
#[derive(Default)]
pub struct Input {
    pub accepted: u64,
    pub written: u64,
    pub closing: bool,
    pub closed: bool,
    pub busy_count: u64,
    records: HashMap<String, Receipt>,
    order: VecDeque<String>,
    pending: usize,
}
impl Input {
    pub fn admit(
        &mut self,
        id: String,
        offset: u64,
        data: &[u8],
    ) -> Result<(Value, bool), &'static str> {
        let digest: [u8; 32] = Sha256::digest(data).into();
        if let Some(r) = self.records.get(&id) {
            return if r.digest == digest && r.offset == offset {
                Ok((r.value(&id), false))
            } else {
                Err("invalid_spec")
            };
        }
        if offset < self.accepted {
            return Err("operation_expired");
        }
        if offset != self.accepted || data.is_empty() || data.len() > 65_536 {
            return Err("invalid_spec");
        }
        if self.closing || self.closed {
            return Err("stdin_closed");
        }
        if self.pending >= PENDING
            || self.accepted - self.written + data.len() as u64 > INPUT_BYTES as u64
        {
            self.busy_count = self.busy_count.saturating_add(1);
            return Err("busy");
        }
        let r = Receipt {
            digest,
            offset,
            accepted: data.len(),
            written: 0,
            state: "accepted",
        };
        self.accepted = self
            .accepted
            .checked_add(data.len() as u64)
            .ok_or("quota_exceeded")?;
        self.pending += 1;
        let receipt = r.value(&id);
        self.records.insert(id.clone(), r);
        self.order.push_back(id);
        self.evict();
        Ok((receipt, true))
    }
    fn evict(&mut self) {
        while self.order.len() > HISTORY + PENDING {
            let Some(id) = self.order.front() else { break };
            if self.records.get(id).is_some_and(|r| r.state != "accepted") {
                self.records.remove(id);
                self.order.pop_front();
            } else {
                break;
            }
        }
    }
    pub fn complete(&mut self, id: &str, written: usize, ok: bool) {
        if let Some(r) = self.records.get_mut(id) {
            if r.state != "accepted" {
                return;
            }
            r.written = written.min(r.accepted);
            r.state = if ok && r.written == r.accepted {
                "written"
            } else {
                "partial"
            };
            self.written += r.written as u64;
            self.pending = self.pending.saturating_sub(1);
            if !ok {
                self.closing = true;
                self.closed = true;
            }
        }
        self.evict();
    }
    /// The writer has exited after reporting every prefix it actually wrote.
    /// Operations admitted during the failure/close race were never attempted.
    pub fn writer_closed(&mut self) {
        for receipt in self.records.values_mut() {
            if receipt.state == "accepted" {
                receipt.state = "partial";
            }
        }
        self.pending = 0;
        self.closing = true;
        self.closed = true;
        self.evict();
    }
    /// Only accepted operations still awaiting a writer completion are queued.
    /// An incomplete terminal write is not outstanding queue occupancy.
    pub fn queued_bytes(&self) -> u64 {
        self.records
            .values()
            .filter(|r| r.state == "accepted")
            .map(|r| r.accepted as u64)
            .sum()
    }
    pub fn query(&self, id: &str) -> Option<Value> {
        self.records.get(id).map(|r| r.value(id))
    }
    pub fn close(&mut self) -> bool {
        if self.closing || self.closed {
            false
        } else {
            self.closing = true;
            true
        }
    }
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, Default)]
pub struct StreamState {
    pub earliest: u64,
    pub next: u64,
    pub ack: u64,
    pub delivered: u64,
    pub eof: bool,
    pub truncated: bool,
    pub reason: Option<String>,
}
impl StreamState {
    pub fn reset_attachment(&mut self) {
        self.delivered = self.ack;
    }
    pub fn deliver(&mut self, from: u64, to: u64) -> Result<(), &'static str> {
        if from > to || to > self.next {
            return Err("invalid_spec");
        }
        if from <= self.delivered {
            self.delivered = self.delivered.max(to);
        }
        Ok(())
    }
    pub fn acknowledge(&mut self, cursor: u64) -> Result<(), &'static str> {
        if cursor < self.ack || cursor > self.delivered || cursor > self.next {
            return Err("invalid_spec");
        }
        self.ack = cursor;
        Ok(())
    }
    pub fn value(&self) -> Value {
        json!({"earliest":self.earliest.to_string(),"next":self.next.to_string(),"ack":self.ack.to_string(),"eof":self.eof,"truncated":self.truncated,"reason":self.reason})
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn start_and_final_once() {
        let mut l = Lifecycle::default();
        assert!(l.step(Transition::LaunchObserved).is_err());
        l.step(Transition::StartAuthorized).unwrap();
        assert!(l.step(Transition::StartAuthorized).is_err());
        l.step(Transition::LaunchObserved).unwrap();
        l.step(Transition::BeginFinal).unwrap();
        l.step(Transition::FinalPublished).unwrap();
        assert!(l.step(Transition::BeginFinal).is_err());
    }
    #[test]
    fn input_retries_and_close() {
        let mut i = Input::default();
        let (receipt, new) = i.admit("x".into(), 0, b"abc").unwrap();
        assert!(new);
        assert_eq!(receipt["op_id"], "x");
        assert_eq!(i.query("x").unwrap(), receipt);
        assert_eq!(i.admit("x".into(), 0, b"abc").unwrap(), (receipt, false));
        assert!(i.admit("x".into(), 0, b"def").is_err());
        assert!(i.close());
        assert_eq!(i.admit("y".into(), 3, b"x").unwrap_err(), "stdin_closed");
        i.complete("x", 2, false);
        assert_eq!(i.written, 2);
    }
    #[test]
    fn writer_closure_resolves_every_accepted_operation_without_inventing_progress() {
        let mut input = Input::default();
        for i in 0..PENDING {
            assert!(
                input
                    .admit(i.to_string(), (i * 3) as u64, b"abc")
                    .unwrap()
                    .1
            );
        }
        assert_eq!(
            input
                .admit("extra".into(), (PENDING * 3) as u64, b"x")
                .unwrap_err(),
            "busy"
        );
        input.complete("0", 3, true);
        input.complete("1", 2, false);
        input.writer_closed();
        assert_eq!(input.written, 5);
        assert_eq!(input.pending, 0);
        assert!(input.closed);
        assert_eq!(input.query("0").unwrap()["state"], "written");
        assert_eq!(input.query("1").unwrap()["written_bytes"], 2);
        for i in 2..PENDING {
            let receipt = input.query(&i.to_string()).unwrap();
            assert_eq!(receipt["state"], "partial");
            assert_eq!(receipt["written_bytes"], 0);
        }
        assert_eq!(
            input
                .admit("new".into(), (PENDING * 3) as u64, b"x")
                .unwrap_err(),
            "stdin_closed"
        );
    }
    #[test]
    fn cursor_never_acknowledges_undelivered_bytes() {
        for n in 0..512 {
            let mut s = StreamState {
                next: n,
                ..Default::default()
            };
            assert!(s.acknowledge(n + 1).is_err());
            s.deliver(0, n).unwrap();
            s.acknowledge(n).unwrap();
            s.reset_attachment();
            assert_eq!(s.delivered, n);
        }
    }
}

#[cfg(test)]
mod event_window_tests {
    use super::*;

    #[test]
    fn control_window_requires_exact_ack_and_coalesces_without_losing_final() {
        let mut window = EventWindow::default();
        window.offer("started", json!({}));
        assert_eq!(window.next().unwrap().0, "started");
        window.sent(3);
        for _ in 0..1000 {
            window.offer("stream_closed", json!({}));
        }
        assert!(window.next().is_none());
        assert!(!window.acknowledge(4));
        assert!(window.acknowledge(3));
        assert_eq!(window.next().unwrap().0, "monitor_overrun");
        window.sent(1003);
        assert!(window.acknowledge(3));
        assert!(window.next().is_none());
        window.offer("root_exited", json!({}));
        window.offer("finalized", json!({}));
        window.offer("stdin_closed", json!({}));
        assert!(window.acknowledge(1003));
        assert_eq!(window.next().unwrap().0, "finalized");
    }
}
