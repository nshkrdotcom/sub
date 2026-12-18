//! Native executable: direct owner, detached guardian, relay, and administration.
mod connection;
#[cfg(test)]
mod crash_tests;
#[cfg(all(test, any(target_os = "linux", windows)))]
mod s00_tests;
mod storage;
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[cfg(all(test, any(target_os = "linux", windows)))]
use storage::Worker;
use storage::{Output, Reply, Storage};
use sub_guardian_core::{EventWindow, Input, Lifecycle, Phase, Transition};
use sub_platform::{ManagedChild, Spec, VmWatch};
use sub_protocol::*;
use sub_spool::{ArtifactIdentity, Capacity, Manifest, Namespace, Session};

#[derive(Clone)]
struct Identity {
    namespace: String,
    id: String,
    incarnation: String,
    secret: Option<[u8; 32]>,
}
impl Identity {
    fn from_manifest(m: &Manifest) -> io::Result<Self> {
        Ok(Self {
            namespace: m.namespace_id.clone(),
            id: m.session_id.clone(),
            incarnation: m.incarnation.clone(),
            secret: Some(fixed_str::<32>(&m.secret)?),
        })
    }
    fn public(&self) -> Value {
        json!({"namespace_id":self.namespace,"session_id":self.id,"incarnation":self.incarnation})
    }
}
enum Control {
    Attach {
        takeover: bool,
        request: u64,
        reply: Reply,
        active: Arc<AtomicBool>,
        events: SyncSender<Frame>,
    },
    Inspect {
        request: u64,
        reply: Reply,
    },
    Request(Frame, Reply),
    Disconnected(u64),
}
enum InputCommand {
    Bytes(String, Vec<u8>),
    Interrupt,
    Close,
}
enum IoEvent {
    Output(Output),
    Written(String, usize, bool, Option<i32>),
    Interrupted(bool),
    Closed,
}
enum PendingInterrupt {
    Request {
        frame: Frame,
        reply: Reply,
        op: String,
        digest: String,
    },
    Cancellation {
        scope: String,
        started: Instant,
    },
}
struct Start {
    spec: Spec,
    frame: Frame,
    reply: Reply,
}
struct Cancel {
    scope: String,
    stage: usize,
    when: Instant,
    started: Instant,
    plan: Vec<(String, u64)>,
}
struct Engine {
    identity: Identity,
    recover: bool,
    retained: bool,
    retained_snapshot: Option<Value>,
    final_stats: Option<Value>,
    session_capabilities: Option<Value>,
    failed_containment: Option<&'static str>,
    life: Lifecycle,
    epoch: u64,
    attached: bool,
    attachment_active: Option<Arc<AtomicBool>>,
    event_sink: Option<SyncSender<Frame>>,
    events: EventWindow,
    cancel_outcomes: std::collections::VecDeque<Value>,
    custody_lost: bool,
    last_request: Instant,
    storage: Storage,
    controls: Receiver<Control>,
    io_rx: Receiver<IoEvent>,
    io_tx: SyncSender<IoEvent>,
    input: Input,
    input_failure_os_error: Option<i32>,
    writer: Option<SyncSender<InputCommand>>,
    pending_interrupt: Option<PendingInterrupt>,
    writer_done: bool,
    child: Option<Box<dyn ManagedChild>>,
    spec: Option<Spec>,
    start: Option<Start>,
    running_reply: Option<(Frame, Reply)>,
    running_snapshot: Option<Value>,
    running_inflight: bool,
    running_retry: Instant,
    running_retry_delay: Duration,
    stream_snapshot: storage::Streams,
    physical: u64,
    pending_output: usize,
    trim_pending: bool,
    streams_done: bool,
    created: Instant,
    started: Option<Instant>,
    started_wall: u64,
    last_activity: Instant,
    reason: String,
    cancel: Option<Cancel>,
    unblock_requested: bool,
    cleanup: Option<Value>,
    drain: Option<Instant>,
    final_pending: bool,
    final_retry: Instant,
    final_retry_delay: Duration,
    direct_expiry: Option<Instant>,
    vm: Option<Box<dyn VmWatch>>,
    stop_workers: Arc<AtomicBool>,
    stop_input: Arc<AtomicBool>,
    input_worker: Option<thread::JoinHandle<()>>,
    output_workers: Vec<thread::JoinHandle<()>>,
    transport_lost: bool,
    terminate: bool,
    controls_history: std::collections::VecDeque<(String, String, Value)>,
}
fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}
fn respond(r: Reply, frames: Vec<Frame>) {
    let _ = r.try_send(frames);
}
fn one(r: Reply, f: Frame) {
    respond(r, vec![f]);
}
fn invalid_start(f: &Frame, reason: &str) -> Frame {
    Frame::json(
        REPLY,
        f.request,
        f.epoch,
        json!({"status":"error","error":{"code":"invalid_spec","stage":"start","retry":"never","detail":{"reason":reason}}}),
    )
}
fn native_error(f: &Frame, e: &io::Error, stage: &str) -> Frame {
    let code = if stage == "spawn" && e.to_string() == "containment_unavailable" {
        "containment_unavailable"
    } else if e.kind() == io::ErrorKind::Unsupported {
        "unsupported_capability"
    } else if e.kind() == io::ErrorKind::InvalidInput {
        "invalid_spec"
    } else if stage == "spawn" {
        "spawn_failed"
    } else {
        "cleanup_unconfirmed"
    };
    let rollback = sub_platform::LaunchFailure::get(e);
    let uncertain = rollback.is_some_and(|failure| failure.cleanup[0] != "confirmed");
    let detail = if stage == "spawn" {
        json!({"cleanup":rollback.map_or_else(|| json!(["not_requested"]), |f| f.cleanup.clone()),
               "containment_actual":rollback.and_then(|f| f.actual)})
    } else {
        json!({})
    };
    let native = rollback.map_or_else(
        || {
            let mut cause = Some(e);
            while let Some(error) = cause {
                if let Some(code) = error.raw_os_error() {
                    return Some(code);
                }
                cause = error
                    .get_ref()
                    .and_then(|inner| inner.downcast_ref::<io::Error>());
            }
            None
        },
        sub_platform::LaunchFailure::native_code,
    );
    Frame::json(
        REPLY,
        f.request,
        f.epoch,
        json!({"status":"error","error":{"code":code,"stage":stage,"retry":if uncertain || stage=="spawn" && !matches!(code,"unsupported_capability"|"containment_unavailable"|"invalid_spec"){"reconcile"}else{"never"},"native":{"code":native},"detail":detail}}),
    )
}
fn write_input(w: &mut dyn Write, stop: &AtomicBool, data: &[u8]) -> (usize, Option<i32>) {
    let mut n = 0;
    while n < data.len() && !stop.load(Ordering::Acquire) {
        match w.write(&data[n..]) {
            Ok(0) => break,
            Ok(m) => n += m,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                ) => {}
            Err(e) => return (n, e.raw_os_error()),
        }
    }
    (n, None)
}
impl Engine {
    fn new(
        identity: Identity,
        session: Option<Session>,
        retained: bool,
        controls: Receiver<Control>,
        vm: Option<Box<dyn VmWatch>>,
    ) -> Self {
        let recover = session.is_some();
        let retained_snapshot = if retained {
            session.as_ref().map(|s| s.manifest.observation())
        } else {
            None
        };
        let final_stats = retained_snapshot.as_ref().and_then(|s| {
            let stats = &s["final"]["native_stats"];
            stats.is_object().then(|| stats.clone())
        });
        let mut life = Lifecycle::default();
        let mut streams: storage::Streams = Default::default();
        if retained {
            let m = &session.as_ref().unwrap().manifest;
            life.phase = Phase::Finalized;
            life.result = Some(m.snapshot["final"].clone());
            life.root = Some(m.snapshot["root_exit"].clone());
            life.sequence = m.snapshot["event_seq"]
                .as_u64()
                .unwrap_or(0)
                .max(m.snapshot["final"]["final_event_seq"].as_u64().unwrap_or(0));
            streams = [1, 2, 3].map(|ch| m.streams.get(&ch).map(|r| storage::observed(&r.state)));
        }
        let physical = session
            .as_ref()
            .map(|s| {
                s.manifest
                    .streams
                    .values()
                    .flat_map(|r| r.segments.iter())
                    .map(|s| s.len)
                    .sum()
            })
            .unwrap_or(0);
        let storage = Storage::new(session, retained);
        let (io_tx, io_rx) = mpsc::sync_channel(8);
        let now = Instant::now();
        Self {
            identity,
            recover,
            retained,
            retained_snapshot,
            final_stats,
            session_capabilities: None,
            failed_containment: None,
            life,
            epoch: 0,
            attached: false,
            attachment_active: None,
            event_sink: None,
            events: EventWindow::default(),
            cancel_outcomes: std::collections::VecDeque::new(),
            custody_lost: false,
            last_request: now,
            storage,
            controls,
            io_rx,
            io_tx,
            input: Input::default(),
            input_failure_os_error: None,
            writer: None,
            pending_interrupt: None,
            writer_done: retained,
            child: None,
            spec: None,
            start: None,
            running_reply: None,
            running_snapshot: None,
            running_inflight: false,
            running_retry: now,
            running_retry_delay: Duration::from_millis(100),
            stream_snapshot: streams,
            physical,
            pending_output: 0,
            trim_pending: false,
            streams_done: retained,
            created: now,
            started: None,
            started_wall: 0,
            last_activity: now,
            reason: "natural".into(),
            cancel: None,
            unblock_requested: false,
            cleanup: None,
            drain: None,
            final_pending: false,
            final_retry: now,
            final_retry_delay: Duration::from_millis(100),
            direct_expiry: None,
            vm,
            stop_workers: Arc::new(AtomicBool::new(false)),
            stop_input: Arc::new(AtomicBool::new(false)),
            input_worker: None,
            output_workers: Vec::new(),
            transport_lost: false,
            terminate: false,
            controls_history: std::collections::VecDeque::new(),
        }
    }
    fn streams(&self) -> Value {
        match &self.storage {
            Storage::Direct(store) => storage::stream_value(&store.streams()),
            Storage::Durable(_) => storage::stream_value(&self.stream_snapshot),
        }
    }
    fn retained_bytes(&self) -> u64 {
        match &self.storage {
            Storage::Direct(store) => store.physical(),
            Storage::Durable(_) => self.physical,
        }
    }
    fn blocked_output(&self) -> usize {
        match &self.storage {
            Storage::Direct(store) => store.pending(),
            Storage::Durable(_) => self.pending_output,
        }
    }
    fn output_done(&self) -> bool {
        match &self.storage {
            Storage::Direct(store) => store.done(),
            Storage::Durable(_) => self.streams_done,
        }
    }
    fn note_stream_change(
        life: &mut Lifecycle,
        events: &mut EventWindow,
        old: &storage::Streams,
        new: &storage::Streams,
    ) {
        if old == new {
            return;
        }
        life.sequence += 1;
        // Match the old wire-object ordering for simultaneous changes.
        for ch in [2u8, 1, 3] {
            let index = usize::from(ch - 1);
            let Some(state) = &new[index] else { continue };
            let old = old[index].as_ref();
            if state.eof && !old.is_some_and(|s| s.eof) {
                events.offer("stream_closed", json!({"channel":storage::name(ch)}));
            } else if state.truncated && !old.is_some_and(|s| s.truncated) {
                events.offer(
                    "gap",
                    json!({"channel":storage::name(ch),"reason":state.reason}),
                );
            }
        }
    }
    // The direct owner keeps only the authoritative store. Compare transient
    // typed observations around a bounded mutation, never enqueue state JSON.
    fn direct_change<T>(&mut self, f: impl FnOnce(&mut storage::Store) -> T) -> T {
        let Storage::Direct(store) = &mut self.storage else {
            unreachable!("direct store")
        };
        let before = store.streams();
        let result = f(store);
        store.update_metrics();
        let after = store.streams();
        let overflow = store.take_overflow();
        if let Some(reason) = overflow {
            self.begin_cancel("containment", reason, true);
        }
        Self::note_stream_change(&mut self.life, &mut self.events, &before, &after);
        result
    }
    // Common output operations complete inline for memory, and transfer
    // ownership to the existing bounded mailbox for durable sessions.
    fn submit_output(&mut self, command: storage::Command) -> Result<(), storage::Command> {
        if let Some(worker) = self.storage.worker() {
            return worker.send(command);
        }
        use storage::Command as C;
        match command {
            C::Data(o) => self.direct_change(|store| store.data(o)),
            C::Read(f, reply) => {
                let Storage::Direct(store) = &mut self.storage else {
                    unreachable!()
                };
                respond(reply, store.read_counted(&f));
            }
            C::Ack(f, reply) => {
                let terminal = self.life.phase == Phase::Finalized;
                let frames = self.direct_change(|store| store.ack(&f, terminal));
                respond(reply, frames);
                if self.blocked_output() != 0 {
                    self.direct_change(storage::Store::drain_pending);
                }
            }
            C::Reset => {
                let Storage::Direct(store) = &mut self.storage else {
                    unreachable!()
                };
                store.reset();
            }
            C::Unblock => self.direct_change(storage::Store::unblock),
            C::Truncate => self.direct_change(storage::Store::truncate),
            C::Stop => {}
            C::Prepare { .. } | C::Running(_) | C::Final(_) => {
                unreachable!("durable-only operation")
            }
        }
        Ok(())
    }
    #[cfg(test)]
    fn worker(&self) -> &storage::Worker {
        self.storage.worker().expect("durable test engine")
    }
    fn snapshot(&self) -> Value {
        let mut v = if let Some(original) = &self.retained_snapshot {
            original.clone()
        } else {
            let mut v = self.identity.public();
            v["phase"] = json!(self.life.phase);
            v["root_exit"] = self.life.root.clone().unwrap_or(Value::Null);
            v["final"] = self.life.result.clone().unwrap_or(Value::Null);
            v["accepted_input"] = json!(self.input.accepted.to_string());
            v["written_input"] = json!(self.input.written.to_string());
            v["stdin_closed"] = json!(self.input.closed);
            v["pid"] = json!(self.child.as_ref().map(|c| c.pid()));
            v["containment_actual"] = json!(
                self.child
                    .as_ref()
                    .map(|c| c.actual())
                    .or(self.failed_containment)
            );
            if let Some(capabilities) = &self.session_capabilities {
                v["capabilities"] = capabilities.clone();
            }
            v["cleanup"] = self.cleanup.clone().unwrap_or(Value::Null);
            v["pending_controls"] = json!({"cancel":self.cancel.as_ref().map(|c|json!({"scope":c.scope,"next_stage":c.stage,"plan":c.plan})),"outcomes":self.cancel_outcomes});
            v
        };
        v["event_seq"] = json!(self.life.sequence);
        v["attachment_epoch"] = json!(self.epoch.to_string());
        v["attached"] = json!(self.attached);
        v["freshness"] = json!("authoritative");
        v["streams"] = self.streams();
        v["retained_bytes"] = json!(self.retained_bytes());
        v["durability_pending"] = json!(if self.retained_snapshot.is_some() {
            self.trim_pending
        } else {
            self.recover
                && (self.trim_pending
                    || self.running_snapshot.is_some()
                    || self.life.phase == Phase::Finalizing)
        });
        v
    }
    fn flush_event(&mut self) {
        let Some(sink) = &self.event_sink else {
            return;
        };
        let Some((tag, detail)) = self.events.next() else {
            return;
        };
        let sequence = self.life.sequence;
        let frame = Frame::json(
            EVENT,
            0,
            self.epoch,
            json!({"event_seq":sequence,"tag":tag,"data":detail,"snapshot":self.snapshot()}),
        );
        if sink.try_send(frame).is_ok() {
            self.events.sent(sequence);
        }
    }
    fn disconnect_epoch(&mut self, epoch: u64) {
        if epoch != self.epoch && !(self.retained && self.epoch == 0) {
            return;
        }
        if let Some(active) = self.attachment_active.take() {
            active.store(false, Ordering::Release);
        }
        self.event_sink = None;
        self.events = EventWindow::default();
        let was_attached = self.attached;
        if self.attached {
            self.attached = false;
            self.life.sequence += 1;
        }
        if !self.recover {
            self.transport_lost = true;
            self.begin_cancel("containment", "vm_down", false);
        } else if self.retained {
            self.terminate = true;
        } else if was_attached {
            self.abort_prepared();
        }
    }
    fn refresh_attachment(&mut self) {
        if self
            .attachment_active
            .as_ref()
            .is_some_and(|active| !active.load(Ordering::Acquire))
        {
            self.disconnect_epoch(self.epoch);
        }
    }
    fn attach(
        &mut self,
        takeover: bool,
        request: u64,
        r: Reply,
        active: Arc<AtomicBool>,
        events: SyncSender<Frame>,
    ) {
        self.refresh_attachment();
        if self.terminate || !active.load(Ordering::Acquire) {
            return;
        }
        if self.attached && !takeover || !self.recover && self.epoch != 0 {
            one(
                r,
                Frame::json(
                    ERROR,
                    request,
                    0,
                    json!({"code":"attachment_busy","stage":"attach","retry":"safe"}),
                ),
            );
            return;
        }
        let Some(epoch) = self.epoch.checked_add(1) else {
            one(
                r,
                Frame::json(
                    ERROR,
                    request,
                    0,
                    json!({"code":"stale_attachment","stage":"attach","retry":"never"}),
                ),
            );
            return;
        };
        if self.submit_output(storage::Command::Reset).is_err() {
            one(
                r,
                Frame::json(
                    ERROR,
                    request,
                    0,
                    json!({"code":"busy","stage":"attach","retry":"safe"}),
                ),
            );
            return;
        }
        if let Some(old) = self.attachment_active.replace(active) {
            old.store(false, Ordering::Release);
        }
        self.epoch = epoch;
        self.attached = true;
        self.event_sink = Some(events);
        self.events = EventWindow::default();
        self.events
            .offer("attachment_changed", json!({"attached":true}));
        self.last_request = Instant::now();
        self.life.sequence += 1;
        if r.try_send(vec![Frame::json(
            ATTACHED,
            request,
            epoch,
            json!({"attachment_epoch":epoch.to_string(),"capabilities":sub_platform::capabilities(),"guardian_build":env!("CARGO_PKG_VERSION"),"state_summary":self.snapshot()}),
        )]).is_err() {
            self.disconnect_epoch(epoch);
        }
    }
    fn start_command(&mut self, f: Frame, r: Reply) {
        if self.life.phase != Phase::Prepared || self.start.is_some() {
            one(r, f.error("session_exists", "start", "reconcile"));
            return;
        }
        let Ok(v) = f.value() else {
            one(r, f.error("invalid_spec", "start", "never"));
            return;
        };
        if fixed::<16>(&v["op_id"]).is_err() || fixed::<32>(&v["spec_digest"]).is_err() {
            one(r, f.error("invalid_spec", "start", "never"));
            return;
        }
        let Ok(spec) = serde_json::from_value::<Spec>(v["spec"].clone()) else {
            one(r, invalid_start(&f, "spec_shape"));
            return;
        };
        if let Err(e) = spec.validate() {
            // Spec::validate emits fixed diagnostic labels, never argv or environment values.
            let reason = match e.to_string().as_str() {
                "invalid cwd" => "cwd",
                "invalid environment" => "environment",
                "metadata too large" => "metadata",
                "invalid terminal configuration" => "terminal",
                _ => "spec_constraints",
            };
            one(r, invalid_start(&f, reason));
            return;
        }
        let op = v["op_id"].as_str().unwrap().to_owned();
        let dg = v["spec_digest"].as_str().unwrap().to_owned();
        if !self.recover {
            self.direct_change(|store| store.configure(&spec));
            self.launch(Start {
                spec,
                frame: f,
                reply: r,
            });
            return;
        }
        if self
            .storage
            .worker()
            .expect("durable prepare")
            .send(storage::Command::Prepare {
                op,
                digest: dg,
                spec: Box::new(spec.clone()),
            })
            .is_err()
        {
            one(r, f.error("busy", "start", "safe"));
            return;
        }
        self.start = Some(Start {
            spec,
            frame: f,
            reply: r,
        });
    }
    fn prepared(&mut self, ok: bool) {
        let Some(start) = self.start.take() else {
            return;
        };
        if !ok {
            one(
                start.reply,
                start
                    .frame
                    .error("persistence_unavailable", "start", "safe"),
            );
            self.terminate = true;
            return;
        }
        self.launch(start);
    }
    fn launch(&mut self, Start { spec, frame, reply }: Start) {
        let _ = self.life.step(Transition::StartAuthorized);
        if !self.recover && self.transport_lost {
            self.terminate = true;
            return;
        }
        let chunk = spec.output_bytes.min(CHUNK as u64).max(1) as usize;
        match sub_platform::spawn(&spec, |ch, reader| self.spawn_reader(ch, reader, chunk)) {
            Ok(p) => {
                #[cfg(test)]
                crash_tests::gate("root_created", Some(p.child.pid()));
                self.started = Some(Instant::now());
                self.started_wall = wall_ms();
                self.last_activity = Instant::now();
                self.session_capabilities =
                    Some(sub_platform::session_capabilities(&spec, p.child.actual()));
                self.child = Some(p.child);
                self.spec = Some(spec);
                self.input.closed = p.stdin.is_none();
                self.writer_done = p.stdin.is_none();
                if let Some(writer) = p.stdin {
                    self.spawn_writer(writer);
                }
                let _ = self.life.step(Transition::LaunchObserved);
                if self.recover {
                    self.running_reply = Some((frame, reply));
                    self.running_snapshot = Some(self.snapshot());
                    self.try_running_publication();
                } else {
                    self.started_reply(Some((frame, reply)));
                }
            }
            Err(e) => {
                self.reason = "spawn_error".into();
                self.spec = Some(spec);
                let rollback = sub_platform::LaunchFailure::get(&e);
                self.failed_containment = rollback.and_then(|failure| failure.actual);
                self.cleanup = Some(rollback.map_or_else(
                    || json!(["not_requested"]),
                    |failure| failure.cleanup.clone(),
                ));
                // ConPTY starts its reader before process creation. Failed
                // startup must release that worker as well as the job.
                self.abort_output();
                self.drain = Some(Instant::now());
                // Wait for the storage worker to observe truncation; retry at
                // the drain deadline if its command queue was full.
                self.input.writer_closed();
                self.writer_done = true;
                self.life.observe_exit(json!(["unknown", "spawn_failed"]));
                let _ = self.submit_output(storage::Command::Truncate);
                let _ = self.life.step(Transition::BeginFinal);
                one(reply, native_error(&frame, &e, "spawn"));
            }
        }
    }
    fn try_running_publication(&mut self) {
        if self.running_inflight {
            return;
        }
        if let Some(snapshot) = &self.running_snapshot {
            self.running_inflight = self
                .storage
                .worker()
                .expect("durable running publication")
                .send(storage::Command::Running(snapshot.clone()))
                .is_ok();
            if !self.running_inflight {
                self.running_publication(false);
            }
        }
    }
    fn running_publication(&mut self, ok: bool) {
        self.running_inflight = false;
        let reply = self.running_reply.take();
        if ok {
            self.running_snapshot = None;
            self.started_reply(reply);
        } else {
            if let Some((f, r)) = reply {
                one(
                    r,
                    f.error("outcome_unknown", "running_publication", "reconcile"),
                );
            }
            // Creation has already been observed. Keep native custody and
            // retry the original receipt, never the process creation request.
            self.running_retry = Instant::now() + self.running_retry_delay;
            self.running_retry_delay = (self.running_retry_delay * 2).min(Duration::from_secs(5));
            self.life.sequence += 1;
            self.events
                .offer("recovery_required", json!({"reason":"persistence_failure"}));
        }
    }
    fn started_reply(&mut self, reply: Option<(Frame, Reply)>) {
        self.life.sequence += 1;
        if let Some((f, r)) = reply {
            one(r, f.reply(self.snapshot()));
        }
        self.events.offer("started", json!({}));
    }
    fn abort_prepared(&mut self) {
        if self.life.phase != Phase::Prepared || self.start.is_some() {
            return;
        }
        self.reason = "spawn_error".into();
        self.cleanup = Some(json!(["not_requested"]));
        self.life.observe_exit(json!(["unknown", "spawn_failed"]));
        self.input.writer_closed();
        self.writer_done = true;
        self.streams_done = true;
        let _ = self.life.step(Transition::AbortPrepared);
    }
    fn spawn_writer(&mut self, mut w: sub_platform::Writer) {
        let (tx, rx) = mpsc::sync_channel(65);
        self.writer = Some(tx);
        let et = self.io_tx.clone();
        let stop = self.stop_input.clone();
        self.input_worker = Some(thread::spawn(move || {
            while let Ok(cmd) = rx.recv() {
                match cmd {
                    InputCommand::Close => break,
                    InputCommand::Interrupt => {
                        let delivered = write_input(&mut *w, &stop, &[3]).0 == 1;
                        if et.send(IoEvent::Interrupted(delivered)).is_err() {
                            return;
                        }
                        if !delivered {
                            break;
                        }
                    }
                    InputCommand::Bytes(id, data) => {
                        let (n, failure) = write_input(&mut *w, &stop, &data);
                        let ok = n == data.len();
                        if et.send(IoEvent::Written(id, n, ok, failure)).is_err() {
                            return;
                        }
                        if !ok {
                            while let Ok(InputCommand::Bytes(id, _)) = rx.try_recv() {
                                let _ = et.send(IoEvent::Written(id, 0, false, None));
                            }
                            break;
                        }
                    }
                }
            }
            drop(w);
            let _ = et.send(IoEvent::Closed);
        }));
    }
    fn spawn_reader(&mut self, ch: u8, mut r: sub_platform::Reader, chunk: usize) {
        let et = self.io_tx.clone();
        let stop = self.stop_workers.clone();
        self.output_workers.push(thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let mut b = vec![0; chunk];
                let (data, error) = match r.read(&mut b) {
                    Ok(0) => (None, false),
                    Ok(n) => {
                        b.truncate(n);
                        (Some(b), false)
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                        ) =>
                    {
                        continue;
                    }
                    Err(_) => (None, true),
                };
                let end = data.is_none();
                let (tx, rx) = mpsc::sync_channel(1);
                if et
                    .send(IoEvent::Output(Output {
                        channel: ch,
                        data,
                        error,
                        permit: tx,
                    }))
                    .is_err()
                {
                    return;
                }
                if rx.recv().is_err() || end {
                    return;
                }
            }
        }));
    }
    fn abort_input(&mut self) {
        self.stop_input.store(true, Ordering::Release);
        self.input.close();
        drop(self.writer.take());
        if let Some(worker) = &self.input_worker {
            sub_platform::interrupt_worker(worker);
        }
    }
    fn abort_output(&self) {
        self.stop_workers.store(true, Ordering::Release);
        for worker in &self.output_workers {
            sub_platform::interrupt_worker(worker);
        }
    }
    fn write(&mut self, f: Frame, r: Reply) {
        if self.life.phase != Phase::Running {
            one(r, f.error("stdin_closed", "write", "never"));
            return;
        }
        let id = hex::encode(&f.payload[..16]);
        let off = u64::from_be_bytes(f.payload[16..24].try_into().unwrap());
        let data = &f.payload[24..];
        match self.input.admit(id.clone(), off, data) {
            Ok((rec, new)) => {
                if new
                    && self.writer.as_ref().is_none_or(|w| {
                        w.try_send(InputCommand::Bytes(id.clone(), data.to_vec()))
                            .is_err()
                    })
                {
                    self.input.complete(&id, 0, false);
                    one(r, f.error("stdin_closed", "write", "reconcile"));
                    return;
                }
                one(r, f.reply(rec));
            }
            Err(code) => one(
                r,
                f.error(code, "write", if code == "busy" { "safe" } else { "never" }),
            ),
        }
    }
    fn close(&mut self, f: Frame, r: Reply) {
        if fixed::<16>(&f.value().unwrap_or(Value::Null)["op_id"]).is_err() {
            one(r, f.error("invalid_spec", "close_stdin", "never"));
            return;
        }
        if self.spec.as_ref().is_some_and(|s| s.terminal.is_some()) {
            one(r, f.error("unsupported_capability", "close_stdin", "never"));
            return;
        }
        if self.input.close() {
            if let Some(w) = &self.writer {
                if w.try_send(InputCommand::Close).is_err() {
                    one(r, f.error("stdin_closed", "close_stdin", "reconcile"));
                    return;
                }
            } else {
                self.input.closed = true;
            }
        }
        one(
            r,
            f.reply(json!({"accepted":true,"closed":self.input.closed})),
        );
    }
    fn terminal_control_byte(&self) -> bool {
        cfg!(windows) && self.spec.as_ref().is_some_and(|s| s.terminal.is_some())
    }
    fn queue_interrupt(&mut self, pending: PendingInterrupt) -> bool {
        if self.pending_interrupt.is_some()
            || self
                .writer
                .as_ref()
                .is_none_or(|w| w.try_send(InputCommand::Interrupt).is_err())
        {
            return false;
        }
        self.pending_interrupt = Some(pending);
        true
    }
    fn record_cancel_stage(
        &mut self,
        stage: &str,
        scope: &str,
        outcome: &str,
        native: Option<i32>,
        started: Instant,
    ) {
        let record = json!({"stage":stage,"scope":scope,"outcome":outcome,"native_code":native,"elapsed_ms":started.elapsed().as_millis() as u64});
        if self.cancel_outcomes.len() == 8 {
            self.cancel_outcomes.pop_front();
        }
        self.cancel_outcomes.push_back(record.clone());
        self.life.sequence += 1;
        self.events.offer("cancellation_stage", record);
    }
    fn remember_control(&mut self, op: String, digest: String, value: &Value) {
        if self.controls_history.len() >= sub_guardian_core::HISTORY {
            self.controls_history.pop_front();
        }
        self.controls_history.push_back((op, digest, value.clone()));
    }
    fn finish_interrupt(&mut self, delivered: bool) {
        match self.pending_interrupt.take() {
            Some(PendingInterrupt::Request {
                frame,
                reply,
                op,
                digest,
            }) => {
                if delivered {
                    let val = json!({"op_id":op,"scope":"containment","stage":"interrupt","accepted":true,"mode":"terminal_control_byte"});
                    self.remember_control(op, digest, &val);
                    one(reply, frame.reply(val));
                } else {
                    one(reply, frame.error("stdin_closed", "interrupt", "never"));
                }
            }
            Some(PendingInterrupt::Cancellation { scope, started }) => {
                self.record_cancel_stage(
                    "interrupt",
                    &scope,
                    if delivered { "delivered" } else { "failed" },
                    None,
                    started,
                );
            }
            None => {}
        }
    }
    fn begin_cancel(&mut self, scope: &str, reason: &str, immediate: bool) {
        if self.life.phase == Phase::Finalized {
            return;
        }
        if self.reason == "natural" {
            self.reason = reason.into()
        }
        // A later cancellation may broaden the scope, but must never narrow
        // a previously accepted containment cancellation.
        let scope = if self
            .cancel
            .as_ref()
            .is_some_and(|c| c.scope == "containment")
        {
            "containment"
        } else {
            scope
        };
        if let Some(cancel) = &mut self.cancel
            && !immediate
        {
            if cancel.scope == "root" && scope == "containment" {
                cancel.scope = scope.into();
                // Repeat the most recent stage at the stronger scope, even if
                // the original root-only sequence already ran to completion.
                cancel.stage = cancel.stage.saturating_sub(1);
                cancel.when = Instant::now();
                self.life.sequence += 1;
            }
            return;
        }
        let plan = if immediate {
            vec![("kill".into(), 0)]
        } else {
            self.spec
                .as_ref()
                .map(|s| s.cancel_plan.clone())
                .unwrap_or_else(|| vec![("kill".into(), 0)])
        };
        // ConPTY interrupts use the ordered input worker. Stop admitting user
        // writes now, but let the first interrupt stage attempt delivery. The
        // escalation deadline never depends on the worker completing.
        if self.terminal_control_byte()
            && scope == "containment"
            && plan.first().is_some_and(|(stage, _)| stage == "interrupt")
        {
            self.input.close();
        } else {
            self.abort_input();
        }
        self.cancel = Some(Cancel {
            scope: scope.into(),
            stage: 0,
            when: Instant::now(),
            started: Instant::now(),
            plan,
        });
        self.life.sequence += 1;
    }
    fn signal(&mut self, f: Frame, r: Reply) {
        let v = f.value().unwrap_or(Value::Null);
        let scope = v["scope"].as_str().unwrap_or("");
        if !matches!(scope, "root" | "containment") || fixed::<16>(&v["op_id"]).is_err() {
            one(r, f.error("invalid_spec", "control", "never"));
            return;
        }
        let op = v["op_id"].as_str().unwrap().to_owned();
        let sig = digest(&[&[f.kind], f.payload.as_slice()].concat());
        if let Some((_, d, result)) = self.controls_history.iter().find(|(id, _, _)| id == &op) {
            if d == &sig {
                one(r, f.reply(result.clone()))
            } else {
                one(r, f.error("invalid_spec", "control", "never"))
            }
            return;
        }
        if self.child.is_none() || self.life.phase == Phase::Finalized {
            one(r, f.error("not_finalized", "control", "never"));
            return;
        }
        let stage = match f.kind {
            INTERRUPT => "interrupt",
            TERMINATE => "terminate",
            KILL => "kill",
            _ => "cancel",
        };
        if stage == "interrupt" && self.terminal_control_byte() {
            if scope != "containment" {
                one(r, f.error("unsupported_capability", "interrupt", "never"));
            } else if self.input.closing || self.writer.is_none() {
                one(r, f.error("stdin_closed", "interrupt", "never"));
            } else if self.pending_interrupt.is_some() {
                one(r, f.error("busy", "interrupt", "reconcile"));
            } else if self
                .writer
                .as_ref()
                .is_some_and(|w| w.try_send(InputCommand::Interrupt).is_ok())
            {
                self.pending_interrupt = Some(PendingInterrupt::Request {
                    frame: f,
                    reply: r,
                    op,
                    digest: sig,
                });
            } else {
                one(r, f.error("busy", "interrupt", "safe"));
            }
            return;
        }
        let result = if stage == "cancel" {
            self.begin_cancel(
                scope,
                if v["reason"] == "owner_down" {
                    "owner_down"
                } else {
                    "cancelled"
                },
                false,
            );
            Ok(())
        } else if stage == "kill" && self.cancel.is_some() {
            self.begin_cancel(scope, "cancelled", true);
            Ok(())
        } else {
            let p = self.child.as_mut().unwrap();
            let x = p.signal(stage, scope);
            if x.is_ok() && stage == "kill" {
                self.abort_input();
                if self.reason == "natural" {
                    self.reason = "cancelled".into();
                }
            }
            x
        };
        match result {
            Ok(()) => {
                let val = json!({"op_id":op,"scope":scope,"stage":stage,"accepted":true});
                self.remember_control(op, sig, &val);
                one(r, f.reply(val));
            }
            Err(e) => one(r, native_error(&f, &e, stage)),
        }
    }
    fn request(&mut self, f: Frame, r: Reply) {
        self.refresh_attachment();
        if f.epoch != self.epoch || !self.attached {
            one(r, f.error("stale_attachment", "request", "never"));
            return;
        }
        self.last_request = Instant::now();
        match f.kind {
            SNAPSHOT => one(
                r,
                Frame::json(SNAPSHOT_REPLY, f.request, f.epoch, self.snapshot()),
            ),
            PING => one(
                r,
                Frame::json(PONG, f.request, f.epoch, f.value().unwrap_or(json!({}))),
            ),
            START => self.start_command(f, r),
            WRITE => self.write(f, r),
            CLOSE_STDIN => self.close(f, r),
            OP_STATUS => {
                let v = f.value().unwrap_or(Value::Null);
                let id = v["op_id"].as_str().unwrap_or("");
                match self.input.query(id) {
                    Some(x) => one(r, f.reply(x)),
                    None => one(r, f.error("operation_expired", "op_status", "never")),
                }
            }
            INTERRUPT | TERMINATE | KILL | CANCEL => self.signal(f, r),
            CREDIT | ACK => {
                let command = if f.kind == CREDIT {
                    storage::Command::Read(f, r)
                } else {
                    storage::Command::Ack(f, r)
                };
                if let Err(storage::Command::Read(f, r) | storage::Command::Ack(f, r)) =
                    self.submit_output(command)
                {
                    one(r, f.error("busy", "storage", "safe"));
                }
            }
            RESIZE => {
                let v = f.value().unwrap_or(Value::Null);
                if fixed::<16>(&v["op_id"]).is_err() {
                    one(r, f.error("invalid_spec", "resize", "never"));
                    return;
                }
                let rows = v["rows"].as_u64().and_then(|n| u16::try_from(n).ok());
                let cols = v["cols"].as_u64().and_then(|n| u16::try_from(n).ok());
                match (self.child.as_mut(), rows, cols) {
                    (Some(p), Some(rows), Some(cols)) => match p.resize(rows, cols) {
                        Ok(()) => one(r, f.reply(json!({}))),
                        Err(e) => one(r, native_error(&f, &e, "resize")),
                    },
                    _ => one(r, f.error("invalid_spec", "resize", "never")),
                }
            }
            STATS => {
                let mut v = if let Some(stats) = &self.final_stats {
                    stats.clone()
                } else if self.life.phase == Phase::Finalized {
                    json!({"source":"native","freshness":"stale"})
                } else {
                    self.child
                        .as_mut()
                        .map(|p| p.stats())
                        .unwrap_or_else(|| json!({"source":"native","freshness":"sampled"}))
                };
                if let Some(snapshot) = &self.retained_snapshot {
                    for key in ["accepted_input", "written_input"] {
                        if let Some(value) = snapshot.get(key) {
                            v[key] = value.clone();
                        }
                    }
                } else {
                    v["accepted_input"] = json!(self.input.accepted.to_string());
                    v["written_input"] = json!(self.input.written.to_string());
                }
                v["retained_bytes"] = json!(self.retained_bytes());
                v["blocked_output_chunks"] = json!(self.blocked_output());
                v["metrics_scope"] = json!(if self.retained {
                    "retained_reader"
                } else {
                    "guardian"
                });
                v["input_queue_bytes"] = json!(self.input.queued_bytes());
                if !self.retained {
                    v["input_busy_count"] = json!(self.input.busy_count);
                    v["input_failure_os_error"] = json!(self.input_failure_os_error);
                }
                v["output_metrics"] = self.storage.metrics();
                if let Some(spec) = &self.spec {
                    v["output_quota_bytes"] = json!(spec.output_bytes);
                    v["overflow_mode"] = json!(spec.overflow);
                }
                one(r, f.reply(v));
            }
            EVENT_ACK => {
                let sequence = f.value().ok().and_then(|v| v["event_seq"].as_u64());
                if sequence.is_some_and(|seq| self.events.acknowledge(seq)) {
                    one(r, f.reply(json!({})));
                } else {
                    one(r, f.error("invalid_spec", "monitor", "never"));
                }
            }
            RELEASE => {
                if self.life.phase == Phase::Finalized {
                    let cleanup = self.life.result.as_ref().map(|v| &v["cleanup"]);
                    if self.retained
                        || cleanup.is_some_and(|v| v[0] == "confirmed" || v[0] == "not_requested")
                    {
                        one(r, f.reply(json!({})));
                        self.terminate = true;
                    } else {
                        one(r, f.error("cleanup_unconfirmed", "forget", "never"));
                    }
                } else {
                    one(r, f.error("not_finalized", "forget", "never"));
                }
            }
            _ => one(r, f.error("protocol_mismatch", "request", "never")),
        }
    }
    fn event(&mut self, e: storage::Event) {
        match e {
            storage::Event::Prepared(ok) => self.prepared(ok),
            storage::Event::Running(ok) => self.running_publication(ok),
            storage::Event::State {
                streams,
                physical,
                pending,
                durability_pending,
                done,
                completion,
            } => {
                Self::note_stream_change(
                    &mut self.life,
                    &mut self.events,
                    &self.stream_snapshot,
                    streams.as_ref(),
                );
                self.stream_snapshot = *streams;
                self.physical = physical;
                self.pending_output = pending;
                self.trim_pending = durability_pending;
                self.streams_done = done;
                // Report ACK completion only after the reactor observes the
                // corresponding native state, so later status cannot lag it.
                if let Some((reply, frames)) = completion {
                    respond(reply, frames);
                }
            }
            storage::Event::Final(ok, v) => self.finish_finalization(ok, v),
            storage::Event::Overflow(reason) => self.begin_cancel("containment", reason, true),
        }
    }
    fn finish_finalization(&mut self, ok: bool, v: Value) {
        self.final_pending = false;
        if ok {
            self.accept_final(v);
        } else {
            self.final_retry = Instant::now() + self.final_retry_delay;
            self.final_retry_delay = (self.final_retry_delay * 2).min(Duration::from_secs(5));
        }
    }
    fn accept_final(&mut self, v: Value) {
        self.final_stats = Some(v["final"]["native_stats"].clone());
        self.life.result = Some(v["final"].clone());
        let _ = self.life.step(Transition::FinalPublished);
        self.events.offer("finalized", json!({}));
        if self.recover && !self.retained {
            self.terminate = true;
        } else if !self.recover {
            let retention_ms = self
                .spec
                .as_ref()
                .map_or(sub_platform::DEFAULT_RETENTION_MS, |spec| spec.retention_ms);
            self.direct_expiry = Some(Instant::now() + Duration::from_millis(retention_ms));
        }
    }
    fn tick(&mut self) {
        let now = Instant::now();
        let custody_failed = if let Some(child) = &mut self.child {
            child.maintain();
            self.cleanup.is_none() && child.health().is_err()
        } else {
            false
        };
        if custody_failed && !self.custody_lost {
            self.custody_lost = true;
            self.begin_cancel("containment", "guardian_lost", true);
        }
        if self.stop_input.load(Ordering::Acquire) && !self.writer_done {
            self.abort_input();
        }
        self.output_workers.retain(|w| !w.is_finished());
        if self.input_worker.as_ref().is_some_and(|w| w.is_finished()) {
            self.input_worker.take();
        }
        if !self.recover && self.vm.as_ref().is_some_and(|w| w.dead().unwrap_or(true)) {
            self.transport_lost = true;
            self.begin_cancel("containment", "vm_down", false)
        }
        if self.life.phase == Phase::Prepared
            && self.start.is_none()
            && now.duration_since(self.created) >= Duration::from_secs(60)
        {
            if self.recover {
                self.abort_prepared();
            } else {
                self.terminate = true;
                return;
            }
        }
        self.refresh_attachment();
        if self.life.phase == Phase::Finalized {
            if self.transport_lost
                || self.direct_expiry.is_some_and(|expiry| now >= expiry)
                || self.retained && now.duration_since(self.last_request) >= Duration::from_secs(30)
            {
                self.terminate = true;
            }
            return;
        }
        if self.running_snapshot.is_some() && !self.running_inflight && now >= self.running_retry {
            self.try_running_publication();
        }
        if self.life.phase == Phase::Running
            && let Some(s) = &self.spec
        {
            let deadline = s.deadline_ms.is_some_and(|ms| {
                self.started
                    .is_some_and(|t| now.duration_since(t) >= Duration::from_millis(ms))
            });
            let idle = s.idle_timeout_ms.is_some_and(|ms| {
                now.duration_since(self.last_activity) >= Duration::from_millis(ms)
            });
            if deadline || idle {
                self.begin_cancel("containment", "deadline", false)
            }
        }
        if self.cancel.is_some() && !self.unblock_requested {
            self.unblock_requested = self.submit_output(storage::Command::Unblock).is_ok();
        }
        let due = self
            .cancel
            .as_ref()
            .filter(|c| self.cleanup.is_none() && c.stage < c.plan.len() && now >= c.when)
            .map(|c| {
                let (stage, delay) = &c.plan[c.stage];
                (stage.clone(), *delay, c.scope.clone(), c.started)
            });
        if let Some((stage, delay, scope, started)) = due {
            let deferred =
                stage == "interrupt" && scope == "containment" && self.terminal_control_byte();
            let grace = if deferred {
                if self.queue_interrupt(PendingInterrupt::Cancellation {
                    scope: scope.clone(),
                    started,
                }) {
                    // Even a blocked input pipe cannot postpone the next stage.
                    delay
                } else {
                    self.record_cancel_stage(&stage, &scope, "failed", None, started);
                    0
                }
            } else {
                if self.terminal_control_byte() {
                    if matches!(
                        self.pending_interrupt,
                        Some(PendingInterrupt::Cancellation { .. })
                    ) {
                        self.finish_interrupt(false);
                    }
                    self.abort_input();
                }
                let result = self.child.as_mut().map(|p| p.signal(&stage, &scope));
                let outcome = match &result {
                    Some(Ok(())) => "delivered",
                    Some(Err(e)) if e.kind() == io::ErrorKind::Unsupported => "unsupported",
                    Some(Err(_)) => "failed",
                    None => "no_process",
                };
                let native = result
                    .as_ref()
                    .and_then(|r| r.as_ref().err())
                    .and_then(io::Error::raw_os_error);
                self.record_cancel_stage(&stage, &scope, outcome, native, started);
                if outcome == "delivered" { delay } else { 0 }
            };
            if let Some(c) = &mut self.cancel {
                c.stage += 1;
                c.when = now + Duration::from_millis(grace);
            }
        }
        if let Some(p) = &mut self.child {
            match p.root_exit() {
                Ok(Some(exit)) if self.life.root.is_none() => {
                    self.life.observe_exit(exit);
                    self.events.offer("root_exited", json!({}));
                    if self
                        .spec
                        .as_ref()
                        .is_some_and(|s| s.on_root_exit == "terminate_containment")
                        && p.actual() != "root"
                    {
                        let _ = p.signal("kill", "containment");
                    }
                }
                _ => {}
            }
            if self.life.root.is_some() && self.cleanup.is_none() {
                match p.empty() {
                    Ok(true) => {
                        if self.cleanup.is_none() {
                            self.cleanup = Some(if self.custody_lost {
                                json!(["unconfirmed", "custodian_lost", {"empty_observed":true}])
                            } else {
                                json!(["confirmed", p.actual()])
                            });
                            // No member remains to read stdin. Drop the command
                            // sender so an idle writer exits and reports closure.
                            self.stop_input.store(true, Ordering::Release);
                            self.input.close();
                            drop(self.writer.take());
                            let mut stats = p.stats();
                            stats["freshness"] = json!("final");
                            self.final_stats = Some(stats);
                            if p.finish().is_err() {
                                self.cleanup =
                                    Some(json!(["unconfirmed", "observation_failed", {}]));
                            }
                            self.drain = Some(now);
                            self.life.sequence += 1;
                            self.events.offer("containment_finalized", json!({}));
                        }
                    }
                    Ok(false) => {
                        if self
                            .spec
                            .as_ref()
                            .is_some_and(|s| s.on_root_exit == "terminate_containment")
                        {
                            let _ = p.signal("kill", "containment");
                            self.drain.get_or_insert(now);
                        }
                    }
                    Err(_) => {
                        let _ = p.signal("kill", "containment");
                        self.cleanup = Some(json!(["unconfirmed", "observation_failed", {}]));
                        self.life.sequence += 1;
                        self.events.offer("containment_finalized", json!({}));
                        self.drain.get_or_insert(now);
                    }
                }
            }
        }
        if let Some(start) = self.drain {
            let timeout = self
                .spec
                .as_ref()
                .map(|s| s.drain_timeout_ms)
                .unwrap_or(5000);
            if now.duration_since(start) >= Duration::from_millis(timeout) {
                if self.cleanup.is_none() {
                    self.cleanup = Some(json!(["unconfirmed", "cleanup_timeout", {}]));
                    self.life.sequence += 1;
                    self.events.offer("containment_finalized", json!({}));
                }
                if !self.output_done() {
                    let _ = self.submit_output(storage::Command::Truncate);
                }
                self.abort_output();
                self.abort_input();
            }
        }
        if self.life.root.is_some()
            && self.cleanup.is_some()
            && self.output_done()
            && self.writer_done
            && self.output_workers.is_empty()
            && self.running_snapshot.is_none()
            && !self.final_pending
            && now >= self.final_retry
        {
            if self.life.phase != Phase::Finalizing {
                let _ = self.life.step(Transition::BeginFinal);
            }
            if self.final_stats.is_none()
                && let Some(child) = &mut self.child
            {
                let mut stats = child.stats();
                stats["freshness"] = json!("final");
                self.final_stats = Some(stats);
            }
            let mut v = self.snapshot();
            let actual = v["containment_actual"].clone();
            v["phase"] = json!("finalized");
            v["durability_pending"] = json!(false);
            v["final"] = json!({"id":self.identity.id,"incarnation":self.identity.incarnation,"root_exit":self.life.root,"termination_reason":self.reason,"started_at_wall_ms":self.started_wall,"finished_at_wall_ms":wall_ms(),"elapsed_ms":self.started.map(|t|t.elapsed().as_millis()as u64).unwrap_or(0),"containment_requested":self.spec.as_ref().map(|s|&s.containment),"containment_actual":actual,"cleanup":self.cleanup,"final_event_seq":self.life.sequence+1,"stream_summaries":self.streams(),"output_complete":false});
            v["final"]["native_stats"] = self
                .final_stats
                .clone()
                .unwrap_or_else(|| json!({"source":"native","freshness":"final"}));
            v["final"]["native_stats"]["final_guardian_input"] = json!({
                "accepted_bytes":self.input.accepted,
                "written_bytes":self.input.written,
                "queue_bytes":self.input.queued_bytes(),
                "busy_count":self.input.busy_count,
                "failure_os_error":self.input_failure_os_error
            });
            if let Storage::Direct(store) = &self.storage {
                store.complete_snapshot(&mut v);
                self.accept_final(v);
            } else if self
                .storage
                .worker()
                .expect("durable final publication")
                .send(storage::Command::Final(v))
                .is_ok()
            {
                self.final_pending = true;
            }
        }
    }
    fn run(mut self) {
        let mut pending = std::collections::VecDeque::new();
        while !self.terminate {
            match self.controls.recv_timeout(Duration::from_millis(10)) {
                Ok(Control::Attach {
                    takeover,
                    request,
                    reply,
                    active,
                    events,
                }) => self.attach(takeover, request, reply, active, events),
                Ok(Control::Inspect { request, reply }) => {
                    self.refresh_attachment();
                    one(
                        reply,
                        Frame::json(SNAPSHOT_REPLY, request, 0, self.snapshot()),
                    );
                }
                Ok(Control::Request(f, r)) => self.request(f, r),
                Ok(Control::Disconnected(epoch)) => self.disconnect_epoch(epoch),
                Err(_) => {}
            }
            for _ in 0..16 {
                let Some(worker) = self.storage.worker() else {
                    break;
                };
                match worker.events.try_recv() {
                    Ok(e) => self.event(e),
                    Err(_) => break,
                }
            }
            for _ in 0..4 {
                match self.io_rx.try_recv() {
                    Ok(IoEvent::Output(o)) => {
                        if o.data.is_some() {
                            self.last_activity = Instant::now()
                        }
                        if self.recover {
                            pending.push_back(o);
                        } else {
                            // The reader owns one charged chunk until the local
                            // store retains it, blocks it, or records its loss.
                            let _ = self.submit_output(storage::Command::Data(o));
                        }
                    }
                    Ok(IoEvent::Written(id, n, ok, failure)) => {
                        self.input_failure_os_error = self.input_failure_os_error.or(failure);
                        if n > 0 {
                            self.last_activity = Instant::now()
                        }
                        self.input.complete(&id, n, ok);
                    }
                    Ok(IoEvent::Interrupted(delivered)) => {
                        if delivered {
                            self.last_activity = Instant::now();
                        }
                        self.finish_interrupt(delivered);
                    }
                    Ok(IoEvent::Closed) => {
                        self.finish_interrupt(false);
                        self.input.writer_closed();
                        self.writer_done = true;
                        self.writer = None;
                        self.life.sequence += 1;
                        self.events.offer("stdin_closed", json!({}));
                    }
                    Err(_) => break,
                }
            }
            while let Some(o) = pending.pop_front() {
                if let Err(storage::Command::Data(o)) =
                    self.submit_output(storage::Command::Data(o))
                {
                    pending.push_front(o);
                    break;
                }
            }
            self.tick();
            self.flush_event();
        }
        self.abort_input();
        self.abort_output();
        let _ = self.submit_output(storage::Command::Stop);
        if self.life.phase != Phase::Finalized
            && let Some(p) = &mut self.child
        {
            let _ = p.signal("kill", "containment");
        }
    }
}
fn identity_args(args: &[String]) -> io::Result<Identity> {
    if args.len() < 3 {
        return Err(invalid());
    }
    for a in &args[..3] {
        fixed_str::<16>(a)?;
    }
    Ok(Identity {
        namespace: args[0].clone(),
        id: args[1].clone(),
        incarnation: args[2].clone(),
        secret: None,
    })
}
fn direct(args: &[String]) -> io::Result<()> {
    let id = identity_args(args)?;
    let pid = args
        .get(3)
        .ok_or_else(invalid)?
        .parse::<u32>()
        .map_err(|_| invalid())?;
    let watch = sub_platform::watch_identity(pid, args.get(4).ok_or_else(invalid)?)?;
    run_stdio(id, None, Some(watch));
    Ok(())
}
fn run_stdio(identity: Identity, session: Option<Session>, vm: Option<Box<dyn VmWatch>>) {
    let retained = session.is_some();
    let (tx, rx) = mpsc::sync_channel(64);
    let itx = tx.clone();
    let iid = identity.clone();
    thread::spawn(move || {
        let _ = connection::serve(iid, itx.clone());
        let _ = itx.send(Control::Disconnected(1));
    });
    Engine::new(identity, session, retained, rx, vm).run();
}
fn bootstrap() -> io::Result<Frame> {
    let f = Frame::read(io::stdin().lock())?;
    if f.kind != HELLO || f.epoch != 0 {
        return Err(invalid());
    }
    Ok(f)
}
fn admin_error(f: &Frame, e: &io::Error) -> Frame {
    let text = e.to_string();
    let code = match text.as_str() {
        "session_exists" => "session_exists",
        "quota_exceeded" => "quota_exceeded",
        "not_finalized" => "not_finalized",
        "namespace_unverifiable" => "namespace_unverifiable",
        "capacity_conflict" => "capacity_conflict",
        "invalid_capacity" => "invalid_spec",
        "inspection_entry_too_large" => "protocol_mismatch",
        "invalid_inspection" => "invalid_spec",
        "incompatible_manifest" => "protocol_mismatch",
        _ if e.kind() == io::ErrorKind::NotFound => "not_found",
        _ if sub_spool::is_contention(e) => "namespace_busy",
        _ => "persistence_unavailable",
    };
    f.error(code, "bootstrap", "safe")
}
fn current_artifact() -> io::Result<ArtifactIdentity> {
    let (sha256, size) = digest_reader(
        std::fs::File::open(std::env::current_exe()?)?,
        64 * 1024 * 1024,
    )?;
    let target = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("windows", "x86_64") => "x86_64-pc-windows-msvc",
        ("linux", "x86_64") => "x86_64-unknown-linux-gnu",
        _ => return Err(io::ErrorKind::Unsupported.into()),
    };
    let pin = ArtifactIdentity {
        version: env!("CARGO_PKG_VERSION").into(),
        target: target.into(),
        sha256,
        size,
        wire_major: 1,
        wire_minor: 0,
    };
    pin.validate()?;
    Ok(pin)
}
#[cfg(test)]
fn test_artifact() -> ArtifactIdentity {
    ArtifactIdentity {
        version: env!("CARGO_PKG_VERSION").into(),
        target: if cfg!(windows) {
            "x86_64-pc-windows-msvc"
        } else {
            "x86_64-unknown-linux-gnu"
        }
        .into(),
        sha256: "01".repeat(32),
        size: 1_048_576,
        wire_major: 1,
        wire_minor: 0,
    }
}
fn guardian() -> io::Result<()> {
    let f = bootstrap()?;
    let v = f.value()?;
    let result = (|| {
        let capacity = if v["capacity"].is_null() {
            Capacity::default()
        } else {
            serde_json::from_value(v["capacity"].clone())
                .map_err(|_| io::Error::other("invalid_capacity"))?
        };
        let ns = Namespace::open_with_capacity(
            Path::new(v["state_dir"].as_str().ok_or_else(invalid)?),
            Some(capacity),
        )?;
        let id = v["session_id"].as_str().ok_or_else(invalid)?;
        fixed::<16>(&v["session_id"])?;
        let incarnation = hex::encode(random::<16>());
        let endpoint = sub_ipc::endpoint(&ns.root, id, &incarnation);
        let secret = hex::encode(random::<32>());
        let session = ns.create(
            id,
            incarnation,
            secret,
            endpoint.clone(),
            wall_ms(),
            current_artifact()?,
        )?;
        let listener = sub_ipc::Listener::bind(&endpoint)?;
        let identity = Identity::from_manifest(&session.manifest)?;
        let mut ready = identity.public();
        ready["secret"] = json!(session.manifest.secret);
        ready["endpoint"] = json!(endpoint);
        ready["artifact"] = json!(session.manifest.artifact);
        Ok::<_, io::Error>((session, listener, identity, ready))
    })();
    match result {
        Err(e) => {
            admin_error(&f, &e).write(io::stdout().lock())?;
            Err(e)
        }
        Ok((session, listener, identity, ready)) => {
            f.reply(ready).write(io::stdout().lock())?;
            let (tx, rx) = mpsc::sync_channel(64);
            connection::listen(listener, identity.clone(), tx);
            Engine::new(identity, Some(session), false, rx, None).run();
            Ok(())
        }
    }
}
fn launch() -> io::Result<()> {
    let f = bootstrap()?;
    let mut c = Command::new(std::env::current_exe()?);
    c.arg("guardian")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    sub_platform::detach(&mut c);
    let mut p = c.spawn()?;
    let mut input = p.stdin.take().ok_or_else(invalid)?;
    f.write(&mut input)?;
    drop(input);
    let mut out = p.stdout.take().ok_or_else(invalid)?;
    let reply = Frame::read(&mut out)?;
    reply.write(io::stdout().lock())?;
    Ok(())
}
const INSPECT_PAGE: usize = 16;

fn inspect_entry(ns: &Namespace, id: &str, targeted: bool, deadline: Instant) -> io::Result<Value> {
    match ns.inspect(id) {
        Ok((mut m, mut outcome)) => {
            if m.endpoint != sub_ipc::endpoint(&ns.root, id, &m.incarnation) {
                return Ok(
                    json!({"session_id":id,"outcome":"outcome_unknown","reason":"manifest_corrupt"}),
                );
            }
            let mut observed = None;
            if outcome == "unreachable" && Instant::now() < deadline {
                let deadline = deadline.min(Instant::now() + Duration::from_secs(1));
                if let Ok(live) =
                    connection::inspect_live(&Identity::from_manifest(&m)?, &m.endpoint, deadline)
                {
                    outcome = match live["phase"].as_str() {
                        Some("running" | "finalizing") if !live["pid"].is_null() => "running",
                        Some("finalized")
                            if live["final"]["cleanup"] == json!(["not_requested"])
                                && live["final"]["root_exit"]
                                    == json!(["unknown", "spawn_failed"]) =>
                        {
                            "never_started"
                        }
                        Some("finalized") if !live["final"].is_null() => "finished",
                        _ => "outcome_unknown",
                    };
                    observed = Some(live);
                } else if let Ok((latest, classification)) = ns.inspect(id)
                    && latest.incarnation == m.incarnation
                    && classification != "unreachable"
                {
                    // Final publication may race the handshake. Never merge incarnations.
                    m = latest;
                    outcome = classification;
                }
            }
            let live_observed = observed.is_some();
            let mut snapshot = observed.unwrap_or_else(|| m.observation());
            if !live_observed {
                if matches!(outcome, "lost" | "unreachable" | "outcome_unknown") {
                    snapshot["freshness"] = json!("stale");
                    snapshot["attached"] = Value::Null;
                } else {
                    snapshot["freshness"] = json!("authoritative");
                    snapshot["attached"] = json!(false);
                }
            }
            let mut e = m.public();
            e["outcome"] = json!(outcome);
            e["reason"] = match outcome {
                "unreachable" => json!("inspection_unavailable"),
                "lost" | "outcome_unknown"
                    if !live_observed
                        && matches!(m.phase.as_str(), "starting" | "running")
                        && m.host_restarted() =>
                {
                    json!("host_restarted")
                }
                "running" if live_observed && snapshot["durability_pending"] == true => {
                    json!("persistence_failure")
                }
                "lost" => json!("guardian_lost"),
                "outcome_unknown" if snapshot["phase"] == "prepared" => json!("preparing"),
                "outcome_unknown" if snapshot["phase"] == "starting" => json!("starting"),
                _ => Value::Null,
            };
            e["snapshot"] = snapshot;
            // Only an exact targeted lookup supplies the bootstrap credential.
            if targeted {
                e["secret"] = json!(m.secret);
            }
            Ok(e)
        }
        Err(e) if e.to_string() == "incompatible_manifest" => {
            Ok(json!({"session_id":id,"outcome":"outcome_unknown","reason":"protocol_mismatch"}))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound && targeted => Err(e),
        Err(e) if sub_spool::is_contention(&e) || e.kind() == io::ErrorKind::PermissionDenied => {
            Ok(json!({"session_id":id,"outcome":"unreachable","reason":"inspection_unavailable"}))
        }
        Err(_) => {
            Ok(json!({"session_id":id,"outcome":"outcome_unknown","reason":"manifest_corrupt"}))
        }
    }
}

fn valid_record_key(key: &str) -> bool {
    match key.as_bytes().first() {
        Some(b'0') => fixed_str::<16>(&key[1..]).is_ok(),
        Some(b'1' | b'2') => fixed_str::<32>(&key[1..]).is_ok(),
        _ => false,
    }
}

fn inspection_page(ns: &Namespace, f: &Frame, v: &Value, deadline: Instant) -> io::Result<Value> {
    let targeted = v["session_id"].is_string();
    if (!v["session_id"].is_null() && !targeted) || (targeted && !v["continuation"].is_null()) {
        return Err(io::Error::other("invalid_inspection"));
    }
    let records = if targeted {
        fixed::<16>(&v["session_id"]).map_err(|_| io::Error::other("invalid_inspection"))?;
        let id = v["session_id"]
            .as_str()
            .ok_or_else(|| io::Error::other("invalid_inspection"))?;
        vec![(format!("0{id}"), Some(id.to_owned()))]
    } else {
        let after = if v["continuation"].is_null() {
            ""
        } else {
            let c = &v["continuation"];
            let key = c["after"]
                .as_str()
                .filter(|k| valid_record_key(k))
                .ok_or_else(|| io::Error::other("invalid_inspection"))?;
            if c["namespace_id"] != ns.id || c.as_object().is_none_or(|m| m.len() != 2) {
                return Err(io::Error::other("invalid_inspection"));
            }
            key
        };
        ns.inspection_records()?
            .into_iter()
            .filter(|(key, _)| key.as_str() > after)
            .collect()
    };
    let limit = match v.get("page_size") {
        None => INSPECT_PAGE,
        Some(n) => n
            .as_u64()
            .filter(|n| (1..=INSPECT_PAGE as u64).contains(n))
            .ok_or_else(|| io::Error::other("invalid_inspection"))? as usize,
    };
    let mut entries = Vec::new();
    let mut continuation = Value::Null;
    let mut iter = records.into_iter().peekable();
    while let Some((key, id)) = iter.next() {
        // Stop on the common deadline before starting another observation. A
        // continuation is a key, not an offset into a mutable directory list.
        if !entries.is_empty() && Instant::now() >= deadline {
            break;
        }
        let mut entry = if let Some(id) = &id {
            inspect_entry(ns, id, targeted, deadline)?
        } else {
            let reason = if key.starts_with('2') {
                "deletion_pending"
            } else {
                "invalid_record_name"
            };
            json!({"outcome":"outcome_unknown","reason":reason})
        };
        entry["record_key"] = json!(key);
        let next = json!({"namespace_id":ns.id,"after":key});
        entries.push(entry);
        // Use the actual encoded reply, including the envelope and continuation,
        // to enforce the smaller JSON control cap, not merely the frame cap.
        let candidate = json!({"namespace_id":ns.id,"entries":entries,"continuation":next});
        let payload = f.reply(candidate).payload;
        if payload.len() > MAX_CONTROL || parse_json(&payload).is_err() {
            let oversized = entries.pop().unwrap();
            if !entries.is_empty() {
                break;
            }
            if targeted {
                return Err(io::Error::other("inspection_entry_too_large"));
            }
            // Never skip an unrepresentable record or claim it is absent.
            entries.push(
                json!({"session_id":oversized["session_id"],"incarnation":oversized["incarnation"],
                "record_key":key,"outcome":"unreachable","reason":"inspection_entry_too_large"}),
            );
        }
        continuation = next;
        if iter.peek().is_none() {
            continuation = Value::Null;
            break;
        }
        if entries.len() >= limit {
            break;
        }
    }
    Ok(json!({"namespace_id":ns.id,"entries":entries,"continuation":continuation}))
}

fn admin_command(operation: impl FnOnce(&Frame, &Value) -> io::Result<Value>) -> io::Result<()> {
    let f = bootstrap()?;
    let v = f.value()?;
    match operation(&f, &v) {
        Ok(v) => f.reply(v).write(io::stdout().lock()),
        Err(e) => admin_error(&f, &e).write(io::stdout().lock()),
    }
}
fn admin_deadline(v: &Value) -> Instant {
    let budget = v["timeout_ms"].as_u64().unwrap_or(5000).clamp(1, 60_000);
    Instant::now() + Duration::from_millis(budget.saturating_sub(100).max(1))
}
fn admin_namespace(path: &Path, read_only: bool) -> io::Result<Namespace> {
    if read_only {
        Namespace::open_existing(path)
    } else {
        Namespace::open(path)
    }
}
fn inspect() -> io::Result<()> {
    admin_command(|f, v| {
        let deadline = admin_deadline(v);
        let path = Path::new(v["state_dir"].as_str().ok_or_else(invalid)?);
        let read_only = match v.get("read_only") {
            None | Some(Value::Bool(false)) => false,
            Some(Value::Bool(true)) => true,
            _ => return Err(io::Error::other("invalid_inspection")),
        };
        inspection_page(&admin_namespace(path, read_only)?, f, v, deadline)
    })
}
fn maintenance() -> io::Result<()> {
    admin_command(|_, v| {
        let deadline = admin_deadline(v);
        let path = Path::new(v["state_dir"].as_str().ok_or_else(invalid)?);
        let read_only = v["read_only"].as_bool().ok_or_else(invalid)?;
        admin_namespace(path, read_only)?.maintenance(wall_ms(), deadline, read_only)
    })
}
fn forget() -> io::Result<()> {
    admin_command(|_, v| {
        let ns = admin_namespace(
            Path::new(v["state_dir"].as_str().ok_or_else(invalid)?),
            true,
        )?;
        let id = v["session_id"].as_str().ok_or_else(invalid)?;
        let inc = v["incarnation"].as_str().ok_or_else(invalid)?;
        if !v["namespace_id"].is_null() && v["namespace_id"] != ns.id {
            return Err(invalid());
        }
        ns.forget(id, inc)?;
        Ok(json!({}))
    })
}

enum BridgeRoute {
    Live(sub_ipc::Stream),
    Retained(Box<Session>),
}

fn bridge_route(state: &Path, id: &str, inc: &str, deadline: Instant) -> io::Result<BridgeRoute> {
    let ns = Namespace::open_existing(state)?;
    let (m, outcome) = ns.inspect(id)?;
    if m.incarnation != inc || m.endpoint != sub_ipc::endpoint(&ns.root, id, inc) {
        return Err(invalid());
    }
    if m.phase == "finalized" {
        // Final publication can precede lifetime lock release. Never relay to
        // the exiting guardian once the immutable terminal record is visible.
        let session = ns.retained(id)?;
        if session.manifest.incarnation != inc {
            return Err(invalid());
        }
        return Ok(BridgeRoute::Retained(Box::new(session)));
    }
    if outcome != "unreachable" {
        // A free lifetime lock and nonterminal manifest cannot serve requests.
        return Err(io::ErrorKind::NotConnected.into());
    }
    connect_bridge(&m.endpoint, deadline)
}

fn connect_bridge(endpoint: &str, deadline: Instant) -> io::Result<BridgeRoute> {
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    match sub_ipc::connect_for(endpoint, budget.min(Duration::from_millis(250))) {
        Ok(stream) => Ok(BridgeRoute::Live(stream)),
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Err(e),
        // The endpoint can disappear between observing a held lifetime lock
        // and connecting. Resolve again rather than assuming a final record.
        Err(_) => Err(io::ErrorKind::WouldBlock.into()),
    }
}

fn bridge(args: &[String]) -> io::Result<()> {
    let state = PathBuf::from(args.first().ok_or_else(invalid)?);
    let id = args.get(1).ok_or_else(invalid)?;
    let inc = args.get(2).ok_or_else(invalid)?;
    let deadline = Instant::now() + Duration::from_secs(2);
    let session = loop {
        match bridge_route(&state, id, inc, deadline) {
            Ok(BridgeRoute::Live(stream)) => {
                return connection::relay(stream);
            }
            Ok(BridgeRoute::Retained(session)) => break *session,
            Err(e) if sub_spool::is_contention(&e) && Instant::now() < deadline => {
                // Poll only the unresolved native lock/endpoint predicate.
                thread::sleep(Duration::from_millis(5));
            }
            Err(e) => return Err(e),
        }
    };
    let identity = Identity::from_manifest(&session.manifest)?;
    run_stdio(identity, Some(session), None);
    Ok(())
}

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let receipt = matches!(
        args.first().map(String::as_str),
        Some("version" | "vm-identity" | "probe")
    ) && args.last().is_some_and(|arg| arg == "--await-receipt");
    if receipt {
        let _ = args.pop();
    }
    let result = match args.first().map(String::as_str) {
        Some("version") => {
            println!("subd {} protocol 1.0", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("vm-identity") => {
            let r = args
                .get(1)
                .and_then(|x| x.parse::<u32>().ok())
                .ok_or_else(invalid)
                .and_then(sub_platform::identity);
            match r {
                Ok(id) => {
                    println!("{id}");
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
        Some("probe") => {
            println!("{}", sub_platform::capabilities());
            Ok(())
        }
        Some("direct") => direct(&args[1..]),
        Some("guardian") => guardian(),
        Some("launch") => launch(),
        Some("inspect") => inspect(),
        Some("maintenance") => maintenance(),
        Some("forget") => forget(),
        Some("bridge") => bridge(&args[1..]),
        #[cfg(windows)]
        Some("console-echo") => match (
            args.get(1).map(String::as_str),
            args.get(2).and_then(|v| v.parse::<usize>().ok()),
            args.get(3).and_then(|v| v.parse::<usize>().ok()),
        ) {
            (Some(mode @ ("on" | "off")), Some(ready), Some(root)) if args.len() == 4 => {
                sub_platform::console_echo(mode == "on", ready, root)
            }
            _ => Err(invalid()),
        },
        #[cfg(target_os = "linux")]
        Some("custodian") => {
            let p = args.get(1).map(Path::new);
            let pid = args.get(2).and_then(|p| p.parse().ok());
            match (p, pid, args.get(3), args.get(4), args.get(5)) {
                (Some(p), Some(pid), Some(identity), Some(leaf), Some(parent)) => {
                    sub_platform::custodian(p, pid, identity, leaf, parent)
                }
                _ => Err(invalid()),
            }
        }
        _ => Err(invalid()),
    };
    let result = result.and_then(|()| {
        if receipt {
            sub_protocol::await_text_receipt()
        } else {
            Ok(())
        }
    });
    if let Err(error) = result {
        if std::env::var_os("SUB_NATIVE_DIAGNOSTICS").is_some_and(|value| value == "1") {
            eprintln!(
                "subd command failed: {:?}, os_error={:?}",
                error.kind(),
                error.raw_os_error()
            );
        }
        std::process::exit(1)
    }
}

#[cfg(test)]
mod input_worker_tests {
    use super::*;
    use std::collections::VecDeque;

    struct ScriptedWriter {
        steps: VecDeque<io::Result<usize>>,
        bytes: Vec<u8>,
    }
    impl Write for ScriptedWriter {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            let count = self.steps.pop_front().expect("unexpected write")?;
            self.bytes.extend_from_slice(&data[..count]);
            Ok(count)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn shared_input_writer_preserves_partial_progress_and_native_error() {
        let mut writer = ScriptedWriter {
            steps: VecDeque::from([
                Ok(2),
                Err(io::ErrorKind::Interrupted.into()),
                Err(io::ErrorKind::WouldBlock.into()),
                Ok(1),
                Err(io::Error::from_raw_os_error(5)),
            ]),
            bytes: Vec::new(),
        };
        let stop = AtomicBool::new(false);
        assert_eq!(write_input(&mut writer, &stop, b"abcde"), (3, Some(5)));
        assert_eq!(writer.bytes.as_slice(), b"abc");
        assert!(writer.steps.is_empty());
    }

    #[test]
    fn shared_input_writer_handles_interrupt_zero_and_stopped_input() {
        let stop = AtomicBool::new(false);
        let mut writer = ScriptedWriter {
            steps: VecDeque::from([Err(io::ErrorKind::Interrupted.into()), Ok(1), Ok(0)]),
            bytes: Vec::new(),
        };
        assert_eq!(write_input(&mut writer, &stop, &[3]), (1, None));
        assert_eq!(write_input(&mut writer, &stop, b"data"), (0, None));
        assert_eq!(writer.bytes.as_slice(), &[3]);
        stop.store(true, Ordering::Release);
        assert_eq!(write_input(&mut writer, &stop, b"ignored"), (0, None));
        assert!(writer.steps.is_empty());
    }
}

#[cfg(test)]
mod inspection_tests {
    use super::*;

    struct TestRoot(PathBuf);
    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn test_session(label: &str) -> (TestRoot, Namespace, Session) {
        let root = TestRoot(
            std::env::temp_dir().join(format!("sub-{label}-{}", hex::encode(random::<16>()))),
        );
        let ns = Namespace::open(&root.0).unwrap();
        let id = hex::encode(random::<16>());
        let inc = hex::encode(random::<16>());
        let endpoint = sub_ipc::endpoint(&ns.root, &id, &inc);
        let session = ns
            .create(
                &id,
                inc,
                hex::encode(random::<32>()),
                endpoint,
                100,
                test_artifact(),
            )
            .unwrap();
        (root, ns, session)
    }

    fn stop_storage(engine: &Engine) {
        assert!(engine.worker().send(storage::Command::Stop).is_ok());
        assert!(matches!(
            engine.worker().events.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }

    #[test]
    fn prepared_abort_commits_no_execution_and_denies_start() {
        let (_root, ns, session) = test_session("prepared");
        let identity = Identity::from_manifest(&session.manifest).unwrap();
        let id = identity.id.clone();
        let inc = identity.incarnation.clone();
        let (_tx, rx) = mpsc::sync_channel(1);
        let mut engine = Engine::new(identity, Some(session), false, rx, None);
        // Definitively attached controller disconnected before START acceptance.
        engine.epoch = 1;
        engine.attached = true;
        engine.disconnect_epoch(1);
        assert_eq!(engine.life.phase, Phase::Finalizing);
        let (tx, rx) = mpsc::sync_channel(1);
        engine.start_command(Frame::json(START, 1, 1, json!({})), tx);
        let reply = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(reply[0].value().unwrap()["error"]["code"], "session_exists");
        engine.tick();
        let event = engine
            .worker()
            .events
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        assert!(matches!(&event, storage::Event::Final(true, _)));
        engine.event(event);
        assert_eq!(engine.life.phase, Phase::Finalized);
        assert!(engine.terminate);
        // A bridge must not take ownership before the guardian releases its lock.
        assert!(matches!(bridge_route(&ns.root, &id, &inc, Instant::now()),
            Err(e) if sub_spool::is_contention(&e)));
        stop_storage(&engine);
        let record = inspect_entry(&ns, &id, false, Instant::now()).unwrap();
        assert_eq!(record["outcome"], "never_started");
        assert_eq!(
            record["snapshot"]["final"]["cleanup"],
            json!(["not_requested"])
        );
        assert!(matches!(
            bridge_route(&ns.root, &id, &inc, Instant::now()),
            Ok(BridgeRoute::Retained(_))
        ));
        assert!(bridge_route(&ns.root, &id, &hex::encode(random::<16>()), Instant::now()).is_err());
    }

    #[test]
    fn attachment_snapshot_preserves_retained_final_facts() {
        let (_root, _ns, session) = test_session("snapshot-projection");
        let identity = Identity::from_manifest(&session.manifest).unwrap();
        let (_tx, rx) = mpsc::sync_channel(1);
        let mut engine = Engine::new(identity, Some(session), false, rx, None);
        let mut original = engine.snapshot();
        original["phase"] = json!("finalized");
        original["final"] = json!({"root_exit":["code",7],"final_event_seq":12});
        original["accepted_input"] = json!("19");
        original["written_input"] = json!("17");
        engine.retained_snapshot = Some(original.clone());
        engine.life.sequence = 15;
        engine.epoch = 2;
        engine.attached = true;
        engine.physical = 8;
        engine.stream_snapshot[0] = Some(sub_guardian_core::StreamState {
            ack: 4,
            ..Default::default()
        });
        engine.trim_pending = true;
        original["event_seq"] = json!(15);
        original["attachment_epoch"] = json!("2");
        original["attached"] = json!(true);
        original["retained_bytes"] = json!(8);
        original["streams"] = storage::stream_value(&engine.stream_snapshot);
        original["durability_pending"] = json!(true);
        assert_eq!(engine.snapshot(), original);
        stop_storage(&engine);
    }

    #[test]
    fn failed_running_receipt_retries_without_new_start_or_cancel() {
        let (_root, ns, mut session) = test_session("running-retry");
        session.manifest.phase = "starting".into();
        session.publish().unwrap();
        let identity = Identity::from_manifest(&session.manifest).unwrap();
        let id = identity.id.clone();
        let (_tx, rx) = mpsc::sync_channel(1);
        let mut engine = Engine::new(identity, Some(session), false, rx, None);
        // Inject an unsuccessful completion into the reactor after observed
        // launch. The retry itself uses the real native storage worker.
        engine.life.step(Transition::StartAuthorized).unwrap();
        engine.life.step(Transition::LaunchObserved).unwrap();
        engine.running_snapshot = Some(engine.snapshot());
        let (tx, rx) = mpsc::sync_channel(1);
        engine.running_reply = Some((Frame::json(START, 1, 1, json!({})), tx));
        engine.running_inflight = true;
        engine.running_publication(false);
        let reply = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(
            reply[0].value().unwrap()["error"]["code"],
            "outcome_unknown"
        );
        assert_eq!(engine.snapshot()["durability_pending"], true);
        assert!(engine.cancel.is_none() && engine.start.is_none());
        assert_eq!(ns.load(&id).unwrap().phase, "starting");
        engine.running_retry = Instant::now();
        engine.tick();
        let event = engine
            .worker()
            .events
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        assert!(matches!(&event, storage::Event::Running(true)));
        engine.event(event);
        assert_eq!(engine.life.phase, Phase::Running);
        assert_eq!(engine.snapshot()["durability_pending"], false);
        assert_eq!(ns.load(&id).unwrap().phase, "running");
        assert!(engine.cancel.is_none() && engine.start.is_none());
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        stop_storage(&engine);
    }

    #[test]
    fn stale_boot_evidence_never_overrides_live_lock_or_old_record_uncertainty() {
        let (_root, ns, mut session) = test_session("boot");
        let id = session.manifest.session_id.clone();
        let current = sub_platform::boot_identity().unwrap();
        assert_eq!(
            session.manifest.boot_identity.as_deref(),
            Some(current.as_str())
        );
        assert!(!session.manifest.host_restarted());
        let prior = if let Some(boot) = current.strip_prefix("windows:") {
            format!("windows:{}", boot.parse::<u32>().unwrap().wrapping_add(1))
        } else {
            assert!(current.starts_with("linux:"));
            if current == "linux:11111111111111111111111111111111" {
                "linux:22222222222222222222222222222222".into()
            } else {
                "linux:11111111111111111111111111111111".into()
            }
        };
        session.manifest.boot_identity = None;
        session.manifest.phase = "running".into();
        session.publish().unwrap();
        assert!(!session.manifest.host_restarted());
        session.manifest.boot_identity = Some(prior);
        session.publish().unwrap();
        let live = inspect_entry(&ns, &id, false, Instant::now()).unwrap();
        assert_eq!(live["outcome"], "unreachable");
        assert_ne!(live["reason"], "host_restarted");
        drop(session);
        let stale = inspect_entry(&ns, &id, false, Instant::now()).unwrap();
        assert_eq!(stale["outcome"], "lost");
        assert_eq!(stale["reason"], "host_restarted");
        assert_eq!(stale["snapshot"]["freshness"], "stale");
        assert!(stale["snapshot"]["final"].is_null());
    }

    #[test]
    fn inspection_respects_encoded_control_budget_and_does_not_skip_rows() {
        let root = TestRoot(
            std::env::temp_dir().join(format!("sub-inspect-{}", hex::encode(random::<16>()))),
        );
        let ns = Namespace::open(&root.0).unwrap();
        let mut ids = Vec::new();
        for n in 1..=3u128 {
            let id = hex::encode(n.to_be_bytes());
            let inc = hex::encode(random::<16>());
            let endpoint = sub_ipc::endpoint(&ns.root, &id, &inc);
            let mut s = ns
                .create(
                    &id,
                    inc,
                    hex::encode(random::<32>()),
                    endpoint,
                    100,
                    test_artifact(),
                )
                .unwrap();
            // Two of these individually valid observations cannot fit in one
            // control reply. The page size limit alone is insufficient.
            s.manifest.snapshot = json!({"phase":"prepared", "padding":"x".repeat(130_000)});
            s.publish().unwrap();
            ids.push(id);
        }
        let frame = Frame::json(HELLO, 1, 0, json!({}));
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut cursor = Value::Null;
        for (i, id) in ids.iter().enumerate() {
            let page =
                inspection_page(&ns, &frame, &json!({"continuation":cursor}), deadline).unwrap();
            let payload = frame.reply(page.clone()).payload;
            assert!(payload.len() <= MAX_CONTROL);
            assert!(parse_json(&payload).is_ok());
            let entries = page["entries"].as_array().unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0]["session_id"], id.as_str());
            assert!(entries[0].get("secret").is_none());
            cursor = page["continuation"].clone();
            assert_eq!(cursor.is_null(), i == ids.len() - 1);
        }
    }
}
