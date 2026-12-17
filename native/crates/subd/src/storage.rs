//! Serialized storage effects. Filesystem stalls do not stop process observation or kill.
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicI32, AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};
use sub_platform::Spec;
use sub_protocol::*;
use sub_spool::{Channel, Retained, Session, StreamPublication};
pub type Reply = SyncSender<Vec<Frame>>;
pub struct Output {
    pub channel: u8,
    pub data: Option<Vec<u8>>,
    pub error: bool,
    pub permit: SyncSender<()>,
}
pub enum Command {
    Prepare {
        op: String,
        digest: String,
        spec: Box<Spec>,
    },
    Running(Value),
    Data(Output),
    Read(Frame, Reply),
    Ack(Frame, Reply),
    Reset,
    Unblock,
    Truncate,
    Final(Value),
    Stop,
}
pub enum Event {
    Prepared(bool),
    Running(bool),
    State {
        streams: Value,
        physical: u64,
        pending: usize,
        durability_pending: bool,
        done: bool,
        completion: Option<(Reply, Vec<Frame>)>,
    },
    Final(bool, Value),
    Overflow(&'static str),
}
#[derive(Default)]
struct BarrierMetrics {
    count: AtomicU64,
    failures: AtomicU64,
    elapsed_ns: AtomicU64,
}
impl BarrierMetrics {
    fn record(&self, started: Instant, ok: bool) {
        self.elapsed_ns.fetch_add(
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        if !ok {
            self.failures.fetch_add(1, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
    }
    fn value(&self) -> Value {
        json!({"count":self.count.load(Ordering::Relaxed),
            "failures":self.failures.load(Ordering::Relaxed),
            "duration_ns":self.elapsed_ns.load(Ordering::Relaxed)})
    }
}
#[derive(Default)]
struct Metrics {
    credit_bytes: AtomicU64,
    delivered_bytes: AtomicU64,
    reported_gap_bytes: AtomicU64,
    acknowledged_bytes: AtomicU64,
    logical_retained_bytes: AtomicU64,
    append_failures: AtomicU64,
    append_failure_os_error: AtomicI32,
    barriers: [BarrierMetrics; 5],
}
const BARRIER_KINDS: [&str; 5] = ["starting", "running", "final", "ack", "overflow"];
impl Metrics {
    fn value(&self) -> Value {
        let barriers: serde_json::Map<String, Value> = BARRIER_KINDS
            .iter()
            .zip(&self.barriers)
            .map(|(kind, metric)| (kind.to_string(), metric.value()))
            .collect();
        let append_error = self.append_failure_os_error.load(Ordering::Relaxed);
        json!({"credit_bytes":self.credit_bytes.load(Ordering::Relaxed),
            "delivered_bytes":self.delivered_bytes.load(Ordering::Relaxed),
            "reported_gap_bytes":self.reported_gap_bytes.load(Ordering::Relaxed),
            "acknowledged_bytes":self.acknowledged_bytes.load(Ordering::Relaxed),
            "logical_retained_bytes":self.logical_retained_bytes.load(Ordering::Relaxed),
            "append_failures":self.append_failures.load(Ordering::Relaxed),
            "append_failure_os_error":(append_error != 0).then_some(append_error),
            "manifest":barriers})
    }
}
pub struct Worker {
    tx: SyncSender<Command>,
    pub events: Receiver<Event>,
    metrics: Arc<Metrics>,
}
impl Worker {
    pub fn new(session: Option<Session>, retained: bool) -> Self {
        let (tx, rx) = mpsc::sync_channel(16);
        let (et, events) = mpsc::sync_channel(16);
        let metrics = Arc::new(Metrics::default());
        let worker_metrics = Arc::clone(&metrics);
        thread::spawn(move || {
            let mut s = Store::new(session, retained, et, worker_metrics);
            s.update_metrics();
            loop {
                let next = if let Some(pending) = &s.pending_trim {
                    rx.recv_timeout(pending.retry_at.saturating_duration_since(Instant::now()))
                } else {
                    rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
                };
                match next {
                    Ok(Command::Stop) | Err(RecvTimeoutError::Disconnected) => break,
                    Ok(c) => s.handle(c),
                    Err(RecvTimeoutError::Timeout) => {}
                }
                s.retry_trim();
            }
        });
        Self {
            tx,
            events,
            metrics,
        }
    }
    pub fn metrics(&self) -> Value {
        self.metrics.value()
    }
    pub fn send(&self, c: Command) -> Result<(), Command> {
        self.tx.try_send(c).map_err(|e| match e {
            TrySendError::Full(c) | TrySendError::Disconnected(c) => c,
        })
    }
}
#[derive(Clone, Copy)]
struct Trim {
    channel: u8,
    through: u64,
    ack: Option<u64>,
    kind: usize,
}
struct PendingTrim {
    intent: Trim,
    retry_at: Instant,
    delay: Duration,
}
struct Store {
    session: Option<Session>,
    channels: BTreeMap<u8, Channel>,
    budget: u64,
    retention_ms: u64,
    overflow: String,
    pending: VecDeque<Output>,
    pending_trim: Option<PendingTrim>,
    final_snapshot: Option<Value>,
    event: SyncSender<Event>,
    discarding: bool,
    cancellation_drain: bool,
    metrics: Arc<Metrics>,
}
fn name(c: u8) -> &'static str {
    match c {
        1 => "stdout",
        2 => "stderr",
        _ => "terminal",
    }
}
impl Store {
    fn new(
        session: Option<Session>,
        retained: bool,
        event: SyncSender<Event>,
        metrics: Arc<Metrics>,
    ) -> Self {
        let mut channels = BTreeMap::new();
        if retained && let Some(s) = &session {
            for (c, r) in &s.manifest.streams {
                let mut r = r.clone();
                r.state.reset_attachment();
                channels.insert(*c, Channel::retained(*c, s.output(), r));
            }
        }
        Self {
            session,
            channels,
            budget: 64 * 1024 * 1024,
            retention_ms: sub_platform::DEFAULT_RETENTION_MS,
            overflow: "terminate".into(),
            pending: VecDeque::new(),
            pending_trim: None,
            final_snapshot: None,
            event,
            discarding: false,
            cancellation_drain: false,
            metrics,
        }
    }
    fn state(&self) -> Value {
        Value::Object(
            self.channels
                .iter()
                .map(|(k, c)| (name(*k).into(), c.index.state.value()))
                .collect(),
        )
    }
    fn physical(&self) -> u64 {
        self.channels.values().map(Channel::physical).sum()
    }
    fn update_metrics(&self) {
        let ack = self
            .channels
            .values()
            .map(|c| c.index.state.ack)
            .fold(0u64, u64::saturating_add);
        let logical = self
            .channels
            .values()
            .map(|c| c.retained_end().saturating_sub(c.index.state.earliest))
            .sum();
        self.metrics
            .acknowledged_bytes
            .store(ack, Ordering::Relaxed);
        self.metrics
            .logical_retained_bytes
            .store(logical, Ordering::Relaxed);
    }
    fn notify(&self, completion: Option<(Reply, Vec<Frame>)>) {
        self.update_metrics();
        let _ = self.event.send(Event::State {
            streams: self.state(),
            physical: self.physical(),
            pending: self.pending.len(),
            durability_pending: self.pending_trim.is_some(),
            done: self.channels.values().all(|c| c.index.state.eof),
            completion,
        });
    }
    fn publish(&mut self, kind: usize) -> bool {
        let started = Instant::now();
        let ok = (self.session.is_none() || self.channels.values().all(|c| c.flush().is_ok()))
            && self.publish_unmeasured();
        if self.session.is_some() {
            self.metrics.barriers[kind].record(started, ok);
        }
        ok
    }
    fn publish_unmeasured(&mut self) -> bool {
        if self.pending_trim.is_some() {
            return false;
        }
        if let Some(s) = &mut self.session {
            s.manifest.streams = self
                .channels
                .iter()
                .map(|(k, c)| (*k, c.index.clone()))
                .collect();
            s.publish().is_ok()
        } else {
            true
        }
    }
    fn prepare(&mut self, op: String, digest: String, spec: Spec) -> bool {
        self.budget = spec.output_bytes;
        self.retention_ms = spec.retention_ms;
        self.overflow = spec.overflow;
        let dir = self.session.as_ref().map(Session::output);
        if spec.terminal.is_some() {
            self.channels.insert(3, Channel::new(3, dir));
        } else {
            if spec.stdout == "capture" {
                self.channels.insert(1, Channel::new(1, dir.clone()));
            }
            if spec.stderr == "capture" {
                self.channels.insert(2, Channel::new(2, dir));
            }
        }
        if let Some(s) = &mut self.session {
            s.manifest.phase = "starting".into();
            s.manifest.start_op = Some(op);
            s.manifest.spec_digest = Some(digest);
            s.manifest.metadata = spec.metadata;
        }
        self.publish(0)
    }
    fn handle(&mut self, c: Command) {
        match c {
            Command::Prepare { op, digest, spec } => {
                #[cfg(test)]
                crate::crash_tests::gate("starting_before", None);
                let ok = self.prepare(op, digest, *spec);
                #[cfg(test)]
                if ok {
                    crate::crash_tests::gate("starting_published", None);
                }
                self.notify(None);
                let _ = self.event.send(Event::Prepared(ok));
            }
            Command::Running(snapshot) => {
                if self.pending_trim.is_some() {
                    let _ = self.event.send(Event::Running(false));
                    return;
                }
                if let Some(s) = &mut self.session {
                    s.manifest.phase = "running".into();
                    s.manifest.snapshot = snapshot;
                }
                let ok = self.publish(1);
                #[cfg(test)]
                if ok {
                    crate::crash_tests::gate("running_published", None);
                }
                let _ = self.event.send(Event::Running(ok));
            }
            Command::Data(d) => {
                self.data(d);
                self.notify(None);
            }
            Command::Read(f, r) => {
                let frames = self.read(&f);
                let credit = u32::from_be_bytes(f.payload[9..13].try_into().unwrap());
                self.metrics
                    .credit_bytes
                    .fetch_add(u64::from(credit), Ordering::Relaxed);
                for frame in &frames {
                    if frame.kind == OUTPUT {
                        self.metrics
                            .delivered_bytes
                            .fetch_add((frame.payload.len() - 9) as u64, Ordering::Relaxed);
                    } else if frame.kind == GAP
                        && let Ok(v) = frame.value()
                    {
                        let from = v["from"].as_str().and_then(|s| s.parse::<u64>().ok());
                        let to = v["to"].as_str().and_then(|s| s.parse::<u64>().ok());
                        if let Some((from, to)) = from.zip(to) {
                            self.metrics
                                .reported_gap_bytes
                                .fetch_add(to.saturating_sub(from), Ordering::Relaxed);
                        }
                    }
                }
                let _ = r.send(frames);
            }
            Command::Ack(f, r) => {
                let frames = self.ack(&f);
                self.notify(Some((r, frames)));
                if !self.pending.is_empty() {
                    self.drain_pending();
                    self.notify(None);
                }
            }
            Command::Reset => {
                for c in self.channels.values_mut() {
                    c.index.state.reset_attachment();
                }
            }
            Command::Unblock => {
                self.cancellation_drain = true;
                self.drain_pending();
                self.notify(None);
            }
            Command::Truncate => {
                self.discarding = true;
                for c in self.channels.values_mut() {
                    if !c.index.state.eof {
                        c.index.state.eof = true;
                        c.index.state.truncated = true;
                        c.index.state.reason = Some("drain_timeout".into());
                    }
                }
                while let Some(o) = self.pending.pop_front() {
                    let _ = o.permit.try_send(());
                }
                self.notify(None);
            }
            Command::Final(mut snapshot) => {
                if self.pending_trim.is_some() {
                    let _ = self.event.send(Event::Final(false, snapshot));
                    return;
                }
                let barrier_started = Instant::now();
                let ok = self.channels.values().all(|c| c.flush().is_ok());
                if let Some(frozen) = &self.final_snapshot {
                    snapshot = frozen.clone();
                } else {
                    snapshot["event_seq"] = snapshot["final"]["final_event_seq"].clone();
                    self.update_metrics();
                    snapshot["final"]["native_stats"]["final_guardian_output"] =
                        self.metrics.value();
                    snapshot["streams"] = self.state();
                    snapshot["final"]["stream_summaries"] = self.state();
                    snapshot["final"]["output_complete"] = json!(
                        self.channels
                            .values()
                            .all(|c| c.index.state.eof && !c.index.state.truncated)
                    );
                    // Even an unconfirmed replacement may be visible to a
                    // later reader. Never change terminal facts on retry.
                    self.final_snapshot = Some(snapshot.clone());
                }
                if let Some(s) = &mut self.session {
                    s.manifest.phase = "finalized".into();
                    s.manifest.snapshot = snapshot.clone();
                    s.manifest.retention_until = snapshot["final"]["finished_at_wall_ms"]
                        .as_u64()
                        .and_then(|finished| finished.checked_add(self.retention_ms));
                }
                let ok = if self.session.is_some() {
                    let ok = ok && self.publish_unmeasured();
                    self.metrics.barriers[2].record(barrier_started, ok);
                    ok
                } else {
                    ok
                };
                #[cfg(test)]
                if ok {
                    crate::crash_tests::gate("final_published", None);
                }
                let _ = self.event.send(Event::Final(ok, snapshot));
            }
            Command::Stop => {}
        }
    }
    fn apply_trim(
        &mut self,
        intent: Trim,
        retry: bool,
        publish: impl FnOnce(&mut Session, BTreeMap<u8, Retained>) -> StreamPublication,
    ) -> StreamPublication {
        let Some(c) = self.channels.get(&intent.channel) else {
            return StreamPublication::Unchanged;
        };
        let mut planned = c.index.clone();
        planned.state.earliest = intent.through;
        if let Some(ack) = intent.ack {
            planned.state.ack = ack;
            // A new attachment may have reset delivery while this already
            // validated ACK was awaiting its native durability barrier.
            planned.state.delivered = planned.state.delivered.max(ack);
        } else if !planned.state.truncated {
            planned.state.truncated = true;
            planned.state.reason = Some("drop_oldest".into());
        }
        while planned
            .segments
            .front()
            .is_some_and(|s| s.start + s.len <= intent.through)
        {
            planned.segments.pop_front();
        }
        if let Some(s) = &mut self.session {
            let mut streams: BTreeMap<_, _> = self
                .channels
                .iter()
                .map(|(k, c)| (*k, c.index.clone()))
                .collect();
            streams.insert(intent.channel, planned.clone());
            let started = Instant::now();
            let outcome = if self.channels.values().all(|c| c.flush().is_ok()) {
                publish(s, streams)
            } else {
                StreamPublication::Unchanged
            };
            self.metrics.barriers[intent.kind]
                .record(started, outcome == StreamPublication::Confirmed);
            if outcome != StreamPublication::Confirmed {
                return if retry {
                    StreamPublication::Pending
                } else {
                    outcome
                };
            }
        }
        let c = self.channels.get_mut(&intent.channel).unwrap();
        // Publication precedes deletion. Failed physical reclamation cannot
        // resurrect a descriptor or release its conservative charge.
        if c.trim(intent.through).is_err() {
            self.discarding = true;
            let _ = self.event.send(Event::Overflow("spool_failure"));
        }
        c.index.state = planned.state;
        StreamPublication::Confirmed
    }
    fn trim(&mut self, intent: Trim) -> bool {
        self.trim_with(intent, Session::publish_streams)
    }
    fn trim_with(
        &mut self,
        intent: Trim,
        publish: impl FnOnce(&mut Session, BTreeMap<u8, Retained>) -> StreamPublication,
    ) -> bool {
        if self.pending_trim.is_some() {
            return false;
        }
        match self.apply_trim(intent, false, publish) {
            StreamPublication::Confirmed => true,
            StreamPublication::Unchanged => false,
            StreamPublication::Pending => {
                let delay = Duration::from_millis(100);
                self.pending_trim = Some(PendingTrim {
                    intent,
                    retry_at: Instant::now() + delay,
                    delay,
                });
                false
            }
        }
    }
    fn retry_trim(&mut self) {
        let Some(mut pending) = self.pending_trim.take() else {
            return;
        };
        if Instant::now() < pending.retry_at {
            self.pending_trim = Some(pending);
            return;
        }
        if self.apply_trim(pending.intent, true, Session::publish_streams)
            == StreamPublication::Confirmed
        {
            self.drain_pending();
            self.notify(None);
        } else {
            pending.delay = (pending.delay * 2).min(Duration::from_secs(5));
            pending.retry_at = Instant::now() + pending.delay;
            self.pending_trim = Some(pending);
        }
    }
    fn make_room(&mut self, n: u64) -> bool {
        while self.physical().saturating_add(n) > self.budget {
            let Some((&ch, c)) = self
                .channels
                .iter()
                .filter(|(_, c)| c.physical() > 0)
                .max_by_key(|(_, c)| c.physical())
            else {
                return false;
            };
            let excess = self.physical() + n - self.budget;
            let through = if let Some(s) = c.index.segments.front() {
                s.start + s.len
            } else {
                c.index.state.earliest + excess.min(c.physical())
            };
            let before = self.physical();
            let intent = Trim {
                channel: ch,
                through,
                ack: None,
                kind: 4,
            };
            if !self.trim(intent) || self.discarding || self.physical() >= before {
                return false;
            }
        }
        true
    }
    fn data(&mut self, o: Output) {
        let ch = o.channel;
        let Some(c) = self.channels.get(&ch) else {
            let _ = o.permit.try_send(());
            return;
        };
        if c.index.state.eof {
            let _ = o.permit.try_send(());
            return;
        }
        if let Some(data) = &o.data {
            let n = data.len() as u64;
            let exceeds = self.physical() + n > self.budget;
            if !self.discarding && exceeds && self.overflow == "block" && !self.cancellation_drain {
                self.pending.push_back(o);
                return;
            }
            let retain = !self.discarding
                && (!exceeds || self.overflow == "drop_oldest" && self.make_room(n));
            let c = self.channels.get_mut(&ch).unwrap();
            if retain {
                let before = c.index.state.next;
                if let Err(error) = c.append(data) {
                    self.metrics
                        .append_failure_os_error
                        .store(error.raw_os_error().unwrap_or(0), Ordering::Relaxed);
                    self.metrics.append_failures.fetch_add(1, Ordering::Relaxed);
                    self.discarding = true;
                    let committed = (c.index.state.next - before) as usize;
                    c.discard(data.len() - committed, "spool_failure");
                    let _ = self.event.send(Event::Overflow("spool_failure"));
                }
            } else {
                let reason = if c.index.state.reason.as_deref() == Some("spool_failure") {
                    "spool_failure"
                } else {
                    "output_quota"
                };
                c.discard(data.len(), reason);
                if !self.discarding {
                    self.discarding = true;
                    // An already accepted cancellation may drain/discard a full
                    // blocking spool without replacing its escalation plan.
                    if !(self.cancellation_drain && self.overflow == "block") {
                        let _ = self.event.send(Event::Overflow("output_quota"));
                    }
                }
            }
        } else {
            let c = self.channels.get_mut(&ch).unwrap();
            c.index.state.eof = true;
            if o.error {
                c.index.state.truncated = true;
                c.index.state.reason = Some("read_failure".into());
            }
        }
        let _ = o.permit.try_send(());
    }
    fn drain_pending(&mut self) {
        let n = self.pending.len();
        for _ in 0..n {
            if let Some(d) = self.pending.pop_front() {
                self.data(d);
            }
        }
    }
    fn read(&mut self, f: &Frame) -> Vec<Frame> {
        if self.pending_trim.is_some() {
            return vec![f.error("persistence_unavailable", "read", "reconcile")];
        }
        let ch = f.payload[0];
        let cursor = u64::from_be_bytes(f.payload[1..9].try_into().unwrap());
        let bytes = u32::from_be_bytes(f.payload[9..13].try_into().unwrap()) as usize;
        if bytes == 0 || bytes > 131_072 {
            return vec![f.error("invalid_spec", "read", "never")];
        }
        let Some(c) = self.channels.get_mut(&ch) else {
            return vec![f.error("unsupported_capability", "read", "never")];
        };
        let s = &c.index.state;
        if cursor > s.next {
            return vec![f.error("invalid_spec", "read", "never")];
        }
        let gap = if cursor < s.earliest {
            Some((
                s.earliest,
                s.reason.clone().unwrap_or("acknowledged".into()),
            ))
        } else if cursor >= c.retained_end() && cursor < s.next {
            Some((s.next, s.reason.clone().unwrap_or("discarded".into())))
        } else {
            None
        };
        if let Some((to, reason)) = gap {
            let _ = c.index.state.deliver(cursor, to);
            return vec![
                Frame::json(
                    GAP,
                    0,
                    f.epoch,
                    json!({"channel":name(ch),"from":cursor.to_string(),"to":to.to_string(),"reason":reason}),
                ),
                f.reply(
                    json!({"cursor":cursor.to_string(),"next_cursor":to.to_string(),"eof":false}),
                ),
            ];
        }
        match c.read(cursor,bytes.min(CHUNK)){Ok(data)if !data.is_empty()=>{let end=cursor+data.len()as u64;let _=c.index.state.deliver(cursor,end);let mut p=vec![ch];p.extend(cursor.to_be_bytes());p.extend(data);vec![Frame{kind:OUTPUT,request:0,epoch:f.epoch,payload:p},f.reply(json!({"cursor":cursor.to_string(),"next_cursor":end.to_string(),"eof":false}))]},Ok(_)if c.index.state.eof=>vec![Frame::json(STREAM_END,0,f.epoch,json!({"channel":name(ch),"next_offset":cursor.to_string(),"status":if c.index.state.truncated{"truncated"}else{"eof"},"reason":c.index.state.reason})),f.reply(json!({"cursor":cursor.to_string(),"next_cursor":cursor.to_string(),"eof":true}))],Ok(_)=>vec![f.error("busy","read","safe")],Err(_)=>vec![f.error("output_gap","read","never")]}
    }
    fn ack_reply(&self, f: &Frame, cursor: u64) -> Vec<Frame> {
        let mut value = json!({"ack":cursor.to_string()});
        // Only a frozen direct result can release the ephemeral live budget
        // using this observation. A pre-final ACK must not advertise a charge
        // that could be invalidated by subsequent output.
        if self.session.is_none() && self.final_snapshot.is_some() {
            value["terminal_retained_bytes"] = json!(self.physical());
        }
        vec![f.reply(value)]
    }
    fn ack(&mut self, f: &Frame) -> Vec<Frame> {
        if self.pending_trim.is_some() {
            return vec![f.error("persistence_unavailable", "ack", "reconcile")];
        }
        let ch = f.payload[0];
        let cursor = u64::from_be_bytes(f.payload[1..9].try_into().unwrap());
        let Some(c) = self.channels.get(&ch) else {
            return vec![f.error("invalid_spec", "ack", "never")];
        };
        let mut state = c.index.state.clone();
        if state.acknowledge(cursor).is_err() {
            return vec![f.error("invalid_spec", "ack", "never")];
        }
        if cursor == c.index.state.ack {
            return self.ack_reply(f, cursor);
        }
        let intent = Trim {
            channel: ch,
            through: cursor.max(state.earliest),
            ack: Some(cursor),
            kind: 3,
        };
        if !self.trim(intent) {
            return vec![f.error("persistence_unavailable", "ack", "reconcile")];
        }
        self.ack_reply(f, cursor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sub_spool::Namespace;

    struct Root(std::path::PathBuf);
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn store() -> (Root, Namespace, Store, Receiver<Event>) {
        let root =
            Root(std::env::temp_dir().join(format!("sub-storage-{}", hex::encode(random::<16>()))));
        let ns = Namespace::open(&root.0).unwrap();
        let id = hex::encode(random::<16>());
        let mut session = ns
            .create(
                &id,
                hex::encode(random::<16>()),
                hex::encode(random::<32>()),
                "private".into(),
                100,
                crate::test_artifact(),
            )
            .unwrap();
        let mut channel = Channel::new(1, Some(session.output()));
        channel.append(b"abcdefgh").unwrap();
        channel.flush().unwrap();
        channel.index.state.deliver(0, 8).unwrap();
        session.manifest.streams.insert(1, channel.index.clone());
        session.publish().unwrap();
        let (tx, rx) = mpsc::sync_channel(16);
        let mut store = Store::new(Some(session), false, tx, Arc::new(Metrics::default()));
        store.channels.insert(1, channel);
        (root, ns, store, rx)
    }

    #[test]
    fn direct_ack_reports_remaining_charge_only_after_finalization() {
        let (tx, rx) = mpsc::sync_channel(16);
        let mut store = Store::new(None, false, tx, Arc::new(Metrics::default()));
        let mut channel = Channel::new(1, None);
        channel.append(b"abcdefgh").unwrap();
        channel.index.state.deliver(0, 8).unwrap();
        store.channels.insert(1, channel);
        let ack = |cursor: u64| {
            let mut payload = vec![1];
            payload.extend(cursor.to_be_bytes());
            Frame {
                kind: ACK,
                request: 1,
                epoch: 1,
                payload,
            }
        };
        let reply = store.ack(&ack(4))[0].value().unwrap();
        assert_eq!(reply["status"], "ok");
        let reply = &reply["result"];
        assert_eq!(reply["ack"], "4");
        assert!(reply.get("terminal_retained_bytes").is_none());
        assert_eq!(store.physical(), 4);

        store.channels.get_mut(&1).unwrap().index.state.eof = true;
        store.handle(Command::Final(json!({
            "phase":"finalized", "final":{"finished_at_wall_ms":10,"final_event_seq":1,"native_stats":{}}
        })));
        assert!(matches!(rx.try_recv().unwrap(), Event::Final(true, _)));
        let reply = store.ack(&ack(4))[0].value().unwrap();
        assert_eq!(reply["status"], "ok");
        assert_eq!(reply["result"]["ack"], "4");
        assert_eq!(reply["result"]["terminal_retained_bytes"], 4);
        let reply = store.ack(&ack(8))[0].value().unwrap();
        assert_eq!(reply["status"], "ok");
        let reply = &reply["result"];
        assert_eq!(reply["ack"], "8");
        assert_eq!(reply["terminal_retained_bytes"], 0);
        assert_eq!(store.physical(), 0);
    }

    #[test]
    fn failed_append_records_sanitized_native_error_and_preserves_prefix() {
        let (root, _ns, mut store, events) = store();
        let segment = store
            .session
            .as_ref()
            .unwrap()
            .output()
            .join("1-00000000000000000000.bin");
        let backup = root.0.join("test-segment-backup");
        std::fs::rename(&segment, &backup).unwrap();
        let (permit, acknowledged) = mpsc::sync_channel(1);
        store.data(Output {
            channel: 1,
            data: Some(b"tail".to_vec()),
            error: false,
            permit,
        });
        assert!(matches!(
            events.try_recv().unwrap(),
            Event::Overflow("spool_failure")
        ));
        acknowledged.try_recv().unwrap();
        let metric = store.metrics.value();
        assert_eq!(metric["append_failures"], 1);
        assert!(metric["append_failure_os_error"].is_number());
        assert_eq!(store.channels[&1].retained_end(), 8);
        assert_eq!(std::fs::read(&backup).unwrap(), b"abcdefgh");
        std::fs::rename(&backup, &segment).unwrap();
    }

    #[test]
    fn visible_unconfirmed_trim_fences_other_publications_and_reconciles_after_reset() {
        let (_root, ns, mut store, events) = store();
        let id = store.session.as_ref().unwrap().manifest.session_id.clone();
        let intent = Trim {
            channel: 1,
            through: 8,
            ack: Some(8),
            kind: 3,
        };
        // Model a failed confirmation after actual atomic publication. The
        // spool crate independently injects failure at that filesystem boundary.
        assert!(!store.trim_with(intent, |session, streams| {
            assert_eq!(
                session.publish_streams(streams),
                StreamPublication::Confirmed
            );
            StreamPublication::Pending
        }));
        assert_eq!(store.channels[&1].index.state.ack, 0);
        assert_eq!(store.channels[&1].physical(), 8);
        assert_eq!(ns.load(&id).unwrap().streams[&1].state.ack, 8);
        assert!(!store.publish_unmeasured());
        store.handle(Command::Running(json!({"phase":"running"})));
        assert!(matches!(events.try_recv().unwrap(), Event::Running(false)));
        store.handle(Command::Final(json!({})));
        assert!(matches!(events.try_recv().unwrap(), Event::Final(false, _)));
        store.handle(Command::Reset);
        assert_eq!(store.channels[&1].index.state.delivered, 0);
        // Output can arrive while the barrier is pending. It must not be lost
        // or trimmed as part of the previous ACK.
        store.channels.get_mut(&1).unwrap().append(b"tail").unwrap();
        store.pending_trim.as_mut().unwrap().retry_at = Instant::now();
        store.retry_trim();
        assert!(store.pending_trim.is_none());
        let index = &store.channels[&1].index;
        assert_eq!(index.state.ack, 8);
        assert_eq!(index.state.delivered, 8);
        assert_eq!(index.state.earliest, 8);
        assert_eq!(store.channels[&1].read(8, 4).unwrap(), b"tail");
        assert_eq!(ns.load(&id).unwrap().streams[&1].state.ack, 8);
        assert!(matches!(
            events.try_recv().unwrap(),
            Event::State {
                durability_pending: false,
                ..
            }
        ));
        assert!(store.publish_unmeasured());
        assert_eq!(ns.load(&id).unwrap().streams[&1].state.ack, 8);
    }

    #[test]
    fn final_result_remains_immutable_across_republication_and_retained_ack() {
        let (root, ns, mut store, events) = store();
        let session = store.session.as_ref().unwrap();
        let id = session.manifest.session_id.clone();
        let inc = session.manifest.incarnation.clone();
        let segment = session.output().join("1-00000000000000000000.bin");
        let backup = root.0.join("test-segment-backup");
        std::fs::rename(&segment, &backup).unwrap();
        store.channels.get_mut(&1).unwrap().index.state.eof = true;
        let initial = json!({"phase":"finalized","final":{"id":id,"incarnation":inc,"root_exit":["code",0],"cleanup":["confirmed","group"],"finished_at_wall_ms":200,"final_event_seq":9,"native_stats":{}}});
        store.handle(Command::Final(initial.clone()));
        let Event::Final(false, first) = events.try_recv().unwrap() else {
            panic!("expected failed final flush")
        };
        std::fs::rename(&backup, &segment).unwrap();
        assert!(store.trim(Trim {
            channel: 1,
            through: 8,
            ack: Some(8),
            kind: 3
        }));
        let mut changed = initial;
        changed["final"]["finished_at_wall_ms"] = json!(500);
        changed["final"]["final_event_seq"] = json!(12);
        store.handle(Command::Final(changed));
        let Event::Final(true, again) = events.try_recv().unwrap() else {
            panic!("final retry")
        };
        assert_eq!(first["final"], again["final"]);
        let manifest = ns.load(&id).unwrap();
        assert_eq!(manifest.snapshot["final"], first["final"]);
        assert_eq!(manifest.streams[&1].state.ack, 8);
        assert_eq!(
            manifest.retention_until,
            Some(200 + sub_platform::DEFAULT_RETENTION_MS)
        );
    }
}
