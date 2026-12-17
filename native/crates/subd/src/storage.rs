//! Serialized storage effects. Filesystem stalls do not stop process observation or kill.
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread,
    time::Instant,
};
use sub_platform::Spec;
use sub_protocol::*;
use sub_spool::{Channel, Session};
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
        json!({"credit_bytes":self.credit_bytes.load(Ordering::Relaxed),
            "delivered_bytes":self.delivered_bytes.load(Ordering::Relaxed),
            "reported_gap_bytes":self.reported_gap_bytes.load(Ordering::Relaxed),
            "acknowledged_bytes":self.acknowledged_bytes.load(Ordering::Relaxed),
            "logical_retained_bytes":self.logical_retained_bytes.load(Ordering::Relaxed),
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
            while let Ok(c) = rx.recv() {
                if matches!(c, Command::Stop) {
                    break;
                }
                s.handle(c);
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
struct Store {
    session: Option<Session>,
    channels: BTreeMap<u8, Channel>,
    budget: u64,
    retention_ms: u64,
    overflow: String,
    pending: VecDeque<Output>,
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
                let ok = self.prepare(op, digest, *spec);
                self.notify(None);
                let _ = self.event.send(Event::Prepared(ok));
            }
            Command::Running(snapshot) => {
                if let Some(s) = &mut self.session {
                    s.manifest.phase = "running".into();
                    s.manifest.snapshot = snapshot;
                }
                let ok = self.publish(1);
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
                snapshot["event_seq"] = snapshot["final"]["final_event_seq"].clone();
                let barrier_started = Instant::now();
                let ok = self.channels.values().all(|c| c.flush().is_ok());
                self.update_metrics();
                snapshot["final"]["native_stats"]["final_guardian_output"] = self.metrics.value();
                snapshot["streams"] = self.state();
                snapshot["final"]["stream_summaries"] = self.state();
                snapshot["final"]["output_complete"] = json!(
                    self.channels
                        .values()
                        .all(|c| c.index.state.eof && !c.index.state.truncated)
                );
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
                let _ = self.event.send(Event::Final(ok, snapshot));
            }
            Command::Stop => {}
        }
    }
    fn trim(&mut self, channel: u8, through: u64, kind: usize) -> bool {
        let Some(c) = self.channels.get_mut(&channel) else {
            return false;
        };
        let old = c.index.clone();
        c.index.state.earliest = through;
        let mut planned = c.index.clone();
        while planned
            .segments
            .front()
            .is_some_and(|s| s.start + s.len <= through)
        {
            planned.segments.pop_front();
        }
        if let Some(s) = &mut self.session {
            s.manifest.streams = self
                .channels
                .iter()
                .map(|(k, c)| (*k, c.index.clone()))
                .collect();
            s.manifest.streams.insert(channel, planned);
            // Every still-referenced segment must reach the storage barrier
            // before a durable ACK or dropped-prefix index is published.
            let started = Instant::now();
            let ok = self.channels.values().all(|c| c.flush().is_ok()) && s.publish().is_ok();
            self.metrics.barriers[kind].record(started, ok);
            if !ok {
                self.channels.get_mut(&channel).unwrap().index = old;
                return false;
            }
        }
        let c = self.channels.get_mut(&channel).unwrap();
        c.index.state.earliest = old.state.earliest;
        // The index has already committed. If physical deletion fails, keep
        // charging the remaining files and stop retention, but never roll back
        // the published ACK or gap. Admission reconstructs this charge on disk.
        if c.trim(through).is_err() {
            c.index.state.earliest = through;
            self.discarding = true;
            let _ = self.event.send(Event::Overflow("spool_failure"));
        }
        true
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
            if let Some(c) = self.channels.get_mut(&ch) {
                c.index.state.truncated = true;
                c.index.state.reason = Some("drop_oldest".into());
            }
            let before = self.physical();
            if !self.trim(ch, through, 4) || self.discarding || self.physical() >= before {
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
                if c.append(data).is_err() {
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
    fn ack(&mut self, f: &Frame) -> Vec<Frame> {
        let ch = f.payload[0];
        let cursor = u64::from_be_bytes(f.payload[1..9].try_into().unwrap());
        let Some(c) = self.channels.get_mut(&ch) else {
            return vec![f.error("invalid_spec", "ack", "never")];
        };
        let old = c.index.state.clone();
        if c.index.state.acknowledge(cursor).is_err() {
            return vec![f.error("invalid_spec", "ack", "never")];
        }
        let through = cursor.max(c.index.state.earliest);
        if !self.trim(ch, through, 3) {
            self.channels.get_mut(&ch).unwrap().index.state = old;
            return vec![f.error("persistence_unavailable", "ack", "reconcile")];
        }
        vec![f.reply(json!({"ack":cursor.to_string()}))]
    }
}
