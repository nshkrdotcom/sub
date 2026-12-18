//! Direct registered owner. Execution, cleanup, drain and final publication are separate facts.
#[cfg(target_os = "linux")]
use crate::linux::{Root, VmWatch, vm_watch_available};
#[cfg(windows)]
use crate::windows::{Root, VmWatch, vm_watch_available};
use crate::{
    lifecycle::{Cleanup, CleanupState, Grace, Population},
    spec::{Spec, Start},
    streaming::{Outbox, Pipes, Progress, packet, reply},
    wire::*,
};
use bytes::Bytes;
use futures_util::{
    FutureExt, Sink, SinkExt, Stream, TryStreamExt,
    future::{Either, select},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    future::{pending, poll_fn},
    io,
    path::Path,
    pin::pin,
    process::ExitStatus,
    task::Poll,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, sleep_until, timeout};

#[cfg(target_os = "linux")]
pub use crate::linux::vm_identity;
#[cfg(windows)]
pub use crate::windows::vm_identity;

const IO_LIMIT: Duration = Duration::from_secs(10);
const CLEANUP_LIMIT: Duration = Duration::from_secs(5);

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn capabilities() -> Value {
    json!({"platform":std::env::consts::OS,"arch":std::env::consts::ARCH,
        "protocol":[1,0],"transport":"port","supported":false,"startup_only":false,"streaming_candidate":true,
        "vm_death_watch":vm_watch_available(),
        "containment_available":if cfg!(windows) { vec!["group","strong"] } else { vec!["group"] },
        "pipe_binary":true,"independent_stderr":true,"stdin_half_close":true,
        "terminal":if cfg!(target_os = "linux") { "unix_pty" } else { "none" },"terminal_resize":cfg!(target_os = "linux"),"recoverable":false,
        "interrupt_modes":[],"terminate_modes":[],"resource_limits":[],"credentials":["current"],
        "limitations":["restricted_direct_candidate"]})
}

fn actual() -> &'static str {
    if cfg!(windows) { "strong" } else { "group" }
}
fn profile_capabilities(terminal: bool) -> Value {
    let mut cap = capabilities();
    if terminal {
        cap["independent_stderr"] = json!(false);
        cap["stdin_half_close"] = json!(false);
        cap["pipe_binary"] = json!(false);
    }
    cap
}
fn supported(spec: &Spec) -> bool {
    let mut cap = profile_capabilities(spec.terminal.is_some());
    cap["containment_actual"] = json!(actual());
    let containment = spec.containment == "group" || cfg!(windows) && spec.containment == "strong";
    containment
        && Path::new(&spec.executable).is_absolute()
        && (spec.terminal.is_none() || cfg!(target_os = "linux"))
        && spec.cgroup_dir.is_none()
        && spec.credentials == json!("current")
        && spec.limits.is_empty()
        && spec.on_root_exit == "terminate_containment"
        && spec
            .cancel_plan
            .last()
            .is_some_and(|(stage, ms)| stage == "kill" && *ms == 0)
        && spec.cancel_plan[..spec.cancel_plan.len() - 1]
            .iter()
            .all(|(stage, _)| stage != "kill")
        && spec.required_capabilities.iter().all(|(key, want)| {
            cap.get(key).is_some_and(|got| {
                got == want || got.as_array().is_some_and(|items| items.contains(want))
            })
        })
}

// BEAM hashes JSON.encode!(spec.native). Check the original nested spec bytes,
// not a serde reserialization (which could reorder fields or escape text).
fn verified_start(frame: &Frame) -> io::Result<Start> {
    #[derive(serde::Deserialize)]
    struct Raw<'a> {
        #[serde(borrow)]
        spec: &'a serde_json::value::RawValue,
    }
    let start = Start::parse(frame)?;
    let raw: Raw<'_> = serde_json::from_slice(frame.payload()).map_err(|_| invalid())?;
    if digest(raw.spec.get().as_bytes()) != start.spec_digest {
        return Err(invalid());
    }
    Ok(start)
}

fn launch(spec: &Spec, stdio: [File; 3]) -> io::Result<Root> {
    #[cfg(windows)]
    let mut command = windows_spawn::Command::new(&spec.executable);
    #[cfg(target_os = "linux")]
    let mut command = tokio::process::Command::new(&spec.executable);
    command
        .args(&spec.args)
        .current_dir(&spec.cwd)
        .env_clear()
        .envs(&spec.env);
    #[cfg(windows)]
    {
        Root::pipes(command, stdio)
    }
    #[cfg(target_os = "linux")]
    {
        if spec.terminal.is_some() {
            Root::terminal(command, stdio)
        } else {
            Root::group(command, stdio)
        }
    }
}

#[derive(Default)]
struct Owner {
    // Once sealed, no later request can acquire another root, including failure.
    sealed: bool,
    intent: Option<(String, String)>,
    root: Option<Root>,
    pipes: Option<Pipes>,
    stop_reason: Option<&'static str>,
    pid: Option<u32>,
    status: Option<ExitStatus>,
    failure: Option<(&'static str, &'static str)>,
    cleanup: Option<Cleanup>,
    deadline: Option<Instant>,
    idle_duration: Option<Duration>,
    idle_at: Option<Instant>,
    cancel_plan: Vec<(String, u64)>,
    grace: Option<Grace>,
    root_wait_failed: bool,
    sequence: u64,
    favor_pipe: bool,
    started: Option<(Instant, u64)>,
    finished: Option<(u64, u64)>,
    containment_requested: Option<String>,
    retention_ms: u64,
    final_result: Option<Value>,
    expires: Option<Instant>,
}
fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn record_root_time(started: Option<(Instant, u64)>, finished: &mut Option<(u64, u64)>) {
    if let Some((start, _)) = started {
        finished.get_or_insert_with(|| (wall_ms(), start.elapsed().as_millis() as u64));
    }
}

impl Owner {
    fn register(&mut self, start: &Start) -> bool {
        if self.sealed {
            return false;
        }
        self.sealed = true;
        self.intent = Some((start.op_id.clone(), start.spec_digest.clone()));
        self.sequence += 1;
        true
    }
    fn abort(&mut self) {
        self.sealed = true;
        self.failure = Some(("spawn_failed", "cancelled_before_publication"));
        self.sequence += 1;
    }
    async fn acquire(&mut self, spec: &Spec) -> io::Result<()> {
        let (pipes, stdio) = Pipes::prepare(spec).await?;
        let now = Instant::now();
        let deadline = spec
            .deadline_ms
            .map(|ms| {
                now.checked_add(Duration::from_millis(ms))
                    .ok_or_else(invalid)
            })
            .transpose()?;
        let idle_duration = spec.idle_timeout_ms.map(Duration::from_millis);
        let idle_at = idle_duration
            .map(|duration| now.checked_add(duration).ok_or_else(invalid))
            .transpose()?;
        // Store custody before any fallible query, response or await.
        self.root = Some(launch(spec, stdio)?);
        self.deadline = deadline;
        self.idle_duration = idle_duration;
        self.idle_at = idle_at;
        self.cancel_plan = spec.cancel_plan.clone();
        self.started = Some((Instant::now(), wall_ms()));
        self.containment_requested = Some(spec.containment.clone());
        self.retention_ms = spec.retention_ms;
        self.pipes = Some(pipes);
        self.pid = Some(self.root.as_ref().unwrap().pid()?);
        self.sequence += 1;
        Ok(())
    }
    fn observe(&mut self, status: ExitStatus) {
        self.status = Some(status);
        self.deadline = None;
        self.idle_at = None;
        self.root_wait_failed = false;
        record_root_time(self.started, &mut self.finished);
        if let Some(pipes) = &mut self.pipes {
            pipes.begin_drain(false);
        }
        self.sequence += 1;
    }
    // A fresh stop samples native exit first; the first committed execution
    // decision and the original absolute cleanup budget cannot be replaced.
    fn stop(&mut self, reason: &'static str) {
        if self.root.is_none() || self.cleanup.is_some() {
            return;
        }
        if self.status.is_none() {
            self.sample_root();
            if self.status.is_none() {
                self.stop_reason.get_or_insert(reason);
            }
        }
        self.begin_cleanup();
    }
    // A CANCEL is accepted once. Later CANCELs return the current state;
    // KILL, transport failure and owner loss can advance force immediately.
    fn cancel(&mut self, reason: &'static str) {
        if self.root.is_none() || self.cleanup.is_some() || self.grace.is_some() {
            return;
        }
        self.sample_root();
        if self.status.is_some() || self.root_wait_failed || self.cancel_plan.len() <= 1 {
            self.stop(reason);
            return;
        }
        self.stop_reason.get_or_insert(reason);
        self.deadline = None;
        self.idle_at = None;
        if let Some(pipes) = &mut self.pipes {
            pipes.prepare_cancel();
        }
        self.grace = Some(Grace::new(
            std::mem::take(&mut self.cancel_plan),
            Instant::now(),
            CLEANUP_LIMIT,
        ));
        self.sequence += 1;
        self.advance_grace();
    }
    fn advance_grace(&mut self) {
        self.sample_root();
        if self.status.is_none() && !self.root_wait_failed {
            while let Some((stage, ms)) = self.grace.as_mut().unwrap().next_stage(Instant::now()) {
                if stage == "kill" {
                    break;
                }
                let sent = self.root.as_ref().unwrap().grace_signal(&stage).is_ok();
                self.sequence += 1;
                if sent && ms != 0 {
                    self.grace.as_mut().unwrap().defer(Instant::now(), ms);
                    return;
                }
                // Unsupported/failed/zero-duration stages do not add a wait.
                self.sample_root();
                if self.status.is_some() || self.root_wait_failed {
                    break;
                }
            }
        }
        self.begin_cleanup();
    }
    fn activity(&mut self) {
        if self.idle_at.is_some() {
            self.idle_at = self
                .idle_duration
                .and_then(|d| Instant::now().checked_add(d));
        }
    }
    fn sample_root(&mut self) {
        if self.status.is_none() {
            match self.root.as_mut().unwrap().try_wait() {
                Ok(Some(status)) => self.observe(status),
                Ok(None) => {}
                Err(_) => self.root_wait_failed = true,
            }
        }
    }
    fn begin_cleanup(&mut self) {
        if self.root.is_none() || self.cleanup.is_some() {
            return;
        }
        self.deadline = None;
        self.idle_at = None;
        if let Some(pipes) = &mut self.pipes {
            pipes.begin_drain(self.stop_reason.is_some());
        }
        let now = Instant::now();
        let budget = self
            .grace
            .take()
            .map_or(CLEANUP_LIMIT, |g| g.remaining_force(now));
        let mut cleanup = Cleanup::new(now, budget);
        let root = self.root.as_ref().unwrap();
        // Never use a numeric group after reaping its leader. A Job retains
        // its native identity even after the root exits. One force attempt.
        if (self.status.is_none() || cfg!(windows))
            && !matches!(root.population(), Ok(Population::Empty))
            && root.terminate().is_err()
        {
            cleanup.force_failed();
        }
        self.cleanup = Some(cleanup);
        self.sequence += 1;
        self.probe_cleanup();
    }
    fn probe_cleanup(&mut self) {
        self.sample_root();
        let root = self.root.as_ref().unwrap();
        let cleanup = self.cleanup.as_mut().unwrap();
        let before = cleanup.state();
        cleanup.observe(
            Instant::now(),
            self.status.is_some(),
            root.population(),
            self.root_wait_failed,
        );
        if cleanup.state() != before {
            self.sequence += 1;
            if cleanup.state() == CleanupState::Confirmed && self.final_result.is_some() {
                self.expires = Some(Instant::now() + Duration::from_millis(self.retention_ms));
            }
        }
    }
    fn cleanup_state(&self) -> CleanupState {
        self.cleanup
            .as_ref()
            .map_or(CleanupState::Pending, Cleanup::state)
    }
    fn cleanup_value(&self) -> Value {
        match self.cleanup_state() {
            CleanupState::Pending => Value::Null,
            CleanupState::Confirmed => json!(["confirmed", actual()]),
            CleanupState::UnverifiedGroup => {
                json!(["unconfirmed", "observation_failed", {"scope":"group", "reason":"group_emptiness_unverified"}])
            }
            CleanupState::ObservationFailed => {
                json!(["unconfirmed", "observation_failed", {"scope":actual(), "reason":"native_observation_or_force_failed"}])
            }
            CleanupState::TimedOut => {
                json!(["unconfirmed", "cleanup_timeout", {"scope":actual(), "reason":"cleanup_budget_elapsed"}])
            }
        }
    }
    // Freeze one result only after native root evidence, cleanup observation,
    // and every captured stream's terminal observation. ACKs may subsequently
    // change live retention, never the frozen result. An unverified group is
    // explicitly unresolved and cannot release namespace capacity.
    fn finalize(&mut self, id: &[String; 3]) {
        if self.final_result.is_some() || self.cleanup_state() == CleanupState::Pending {
            return;
        }
        let (Some(status), Some((_, started)), Some((finished, elapsed)), Some(pipes)) = (
            self.status,
            self.started,
            self.finished,
            self.pipes.as_ref(),
        ) else {
            return;
        };
        if !pipes.drained() {
            return;
        }
        self.sequence += 1;
        self.final_result = Some(json!({"id":id[1],"incarnation":id[2],
            "root_exit":exit_value(status),"termination_reason":self.stop_reason.unwrap_or("natural"),
            "started_at_wall_ms":started,"finished_at_wall_ms":finished,"elapsed_ms":elapsed,
            "stream_summaries":pipes.streams(),"output_complete":pipes.output_complete(),
            "containment_requested":self.containment_requested,"containment_actual":actual(),
            "cleanup":self.cleanup_value(),"native_stats":null,"final_event_seq":self.sequence}));
        if self.cleanup_state() == CleanupState::Confirmed {
            self.expires = Some(Instant::now() + Duration::from_millis(self.retention_ms));
        }
    }
    fn snapshot(&self, id: &[String; 3]) -> Value {
        let phase = if self.final_result.is_some() {
            "finalized"
        } else if self.status.is_some()
            || self.failure.is_some()
            || self.cleanup.is_some()
            || self.grace.is_some()
        {
            "finalizing"
        } else if self.pid.is_some() {
            "running"
        } else if self.sealed {
            "starting"
        } else {
            "prepared"
        };
        let (accepted, written, closed) = self
            .pipes
            .as_ref()
            .map_or((0, 0, true), Pipes::input_status);
        json!({"namespace_id":id[0],"session_id":id[1],"incarnation":id[2],"phase":phase,
            "pid":self.pid,"containment_actual":self.pid.map(|_| actual()),"root_exit":self.status.map(exit_value),"final":self.final_result,
            "startup_operation":self.intent.as_ref().map(|(op,_)|op),"startup_failure":self.failure.map(|(code,_)|code),
            "cleanup":self.cleanup_value(),
            "accepted_input":accepted.to_string(),"written_input":written.to_string(),"stdin_closed":closed,"event_seq":self.sequence,
            "stop_reason":self.stop_reason,
            "attachment_epoch":"1","attached":true,"freshness":"authoritative","streams":self.pipes.as_ref().map_or(json!({}),Pipes::streams),"retained_bytes":self.pipes.as_ref().map_or(0,Pipes::retained),
            "durability_pending":false,"capabilities":profile_capabilities(self.pipes.as_ref().is_some_and(Pipes::terminal)),"pending_controls":{"cancel":null,"outcomes":[]}})
    }
}
fn exit_value(status: ExitStatus) -> Value {
    if let Some(code) = status.code() {
        return json!([
            if cfg!(windows) {
                "windows_code"
            } else {
                "code"
            },
            code as u32
        ]);
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::ExitStatusExt;
        json!(["signal", status.signal(), null, status.core_dumped()])
    }
    #[cfg(windows)]
    {
        json!(["unknown", "exit_status"])
    }
}
fn start_reply(owner: &Owner, f: &Frame, id: &[String; 3]) -> io::Result<Bytes> {
    match owner.failure {
        Some((code, detail)) => f.reply_error(code, "start", detail),
        None => reply(f, owner.snapshot(id)),
    }
}
fn cancel_frame(f: &Frame) -> bool {
    matches!(f.kind, CANCEL | KILL)
        && f.value().is_ok_and(|v| {
            v.as_object().is_some_and(|m| {
                m.keys()
                    .all(|k| matches!(k.as_str(), "op_id" | "scope" | "reason"))
            }) && v["op_id"].as_str().is_some_and(|s| fixed_hex(s, 16))
                && v["scope"] == "containment"
                && v.get("reason").is_none_or(Value::is_string)
        })
}
async fn send(
    out: &mut (impl Sink<Bytes, Error = io::Error> + Unpin),
    bytes: Bytes,
) -> io::Result<()> {
    timeout(IO_LIMIT, out.send(bytes)).await?
}
fn request_order(frame: &Frame, last: u64) -> io::Result<()> {
    if frame.epoch != 1 || frame.request <= last {
        return Err(invalid());
    }
    Ok(())
}
// One bounded lookahead before/after acquisition. Preserve any non-cancel
// request for the normal ordered path. No second START is ever dispatched here.
async fn queued(
    input: &mut (impl Stream<Item = io::Result<Bytes>> + Unpin),
    last: u64,
    held: &mut Option<Frame>,
) -> io::Result<Option<Frame>> {
    if held.is_some() {
        return Ok(None);
    }
    tokio::task::yield_now().await;
    let Some(next) = input.try_next().now_or_never() else {
        return Ok(None);
    };
    let frame = Frame::decode(next?.ok_or(io::ErrorKind::UnexpectedEof)?)?;
    request_order(&frame, last)?;
    if cancel_frame(&frame) {
        Ok(Some(frame))
    } else {
        *held = Some(frame);
        Ok(None)
    }
}

enum Next {
    Root(io::Result<ExitStatus>),
    Expired,
    Deadline,
    Grace,
    Cleanup,
    Input(io::Result<Option<Bytes>>),
    Pipe(io::Result<Progress>),
    Sent(io::Result<Option<crate::retention::Delivery>>),
}
async fn timer(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => pending().await,
    }
}
async fn next(
    owner: &mut Owner,
    input: &mut (impl Stream<Item = io::Result<Bytes>> + Unpin),
    out: &mut (impl Sink<Bytes, Error = io::Error> + Unpin),
    tx: &mut Outbox,
    accept_input: bool,
) -> Next {
    let observed = owner.status.is_some() || owner.root_wait_failed;
    let mut expiration = pin!(timer(owner.expires));
    let deadline_at = owner.deadline.into_iter().chain(owner.idle_at).min();
    let mut deadline = pin!(timer(deadline_at));
    let mut grace = pin!(timer(owner.grace.as_ref().map(Grace::at)));
    let mut cleanup = pin!(timer(owner.cleanup.as_ref().and_then(Cleanup::next_probe)));
    let root_slot = &mut owner.root;
    let pipes = &mut owner.pipes;
    let favor_pipe = owner.favor_pipe;
    let mut root = pin!(async {
        if observed {
            return pending().await;
        }
        match root_slot {
            Some(root) => root.wait().await,
            None => pending().await,
        }
    });
    let mut request = pin!(input.try_next());
    poll_fn(|cx| {
        if expiration.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Next::Expired);
        }
        if let Poll::Ready(result) = root.as_mut().poll(cx) {
            return Poll::Ready(Next::Root(result));
        }
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Next::Deadline);
        }
        if grace.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Next::Grace);
        }
        if cleanup.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Next::Cleanup);
        }
        if let Poll::Ready(result) = tx.poll(cx, out) {
            return Poll::Ready(Next::Sent(result));
        }
        if accept_input
            && !favor_pipe
            && let Poll::Ready(result) = request.as_mut().poll(cx)
        {
            return Poll::Ready(Next::Input(result));
        }
        if let Some(pipes) = pipes
            && let Poll::Ready(result) = pipes.poll(cx)
        {
            return Poll::Ready(Next::Pipe(result));
        }
        if accept_input
            && favor_pipe
            && let Poll::Ready(result) = request.as_mut().poll(cx)
        {
            return Poll::Ready(Next::Input(result));
        }
        Poll::Pending
    })
    .await
}

async fn serve(
    owner: &mut Owner,
    id: &[String; 3],
    vm: &VmWatch,
    vm_digest: &str,
) -> io::Result<()> {
    let (mut input, mut out) = crate::open()?;
    let hello = Frame::decode(
        timeout(IO_LIMIT, input.try_next())
            .await??
            .ok_or(io::ErrorKind::UnexpectedEof)?,
    )?;
    let h = Hello::parse(&hello)?;
    if [&h.namespace_id, &h.session_id, &h.incarnation] != [&id[0], &id[1], &id[2]]
        || h.vm_identity != vm_digest
        || vm.dead()?
    {
        return Err(invalid());
    }
    let mut last = hello.request;
    send(&mut out,packet(ATTACHED,last,1,json!({"attachment_epoch":"1","guardian_build":env!("CARGO_PKG_VERSION"),"capabilities":capabilities(),"state_summary":owner.snapshot(id)}))?).await?;
    let mut held = None;
    let mut control: Option<Frame> = None;
    let mut tx = Outbox::new();
    loop {
        tokio::task::consume_budget().await;
        owner.finalize(id);
        if (owner.cleanup_state() != CleanupState::Pending || owner.root.is_none())
            && let Some(c) = control.take()
        {
            tx.push(reply(&c, owner.snapshot(id))?, None)?;
        }
        let f = if let Some(f) = held.take() {
            f
        } else {
            match next(owner, &mut input, &mut out, &mut tx, control.is_none()).await {
                Next::Expired => return Ok(()),
                Next::Root(status) => {
                    match status {
                        Ok(status) => owner.observe(status),
                        Err(_) => owner.root_wait_failed = true,
                    }
                    if owner.cleanup.is_some() {
                        owner.probe_cleanup();
                    } else {
                        if owner.root_wait_failed {
                            owner.stop("unknown");
                        } else {
                            owner.begin_cleanup();
                        }
                    }
                    continue;
                }
                Next::Deadline => {
                    owner.cancel("deadline");
                    continue;
                }
                Next::Grace => {
                    owner.advance_grace();
                    continue;
                }
                Next::Cleanup => {
                    owner.probe_cleanup();
                    continue;
                }
                Next::Sent(result) => {
                    if let Some(ticket) = result? {
                        owner.pipes.as_mut().ok_or_else(invalid)?.settle(ticket)?;
                    }
                    continue;
                }
                Next::Pipe(result) => {
                    owner.favor_pipe = false;
                    owner.sequence += 1;
                    match result? {
                        Progress::Activity => owner.activity(),
                        Progress::Changed => {}
                        Progress::Quota | Progress::Failed if owner.status.is_some() => {}
                        progress => {
                            owner.stop(if matches!(progress, Progress::Quota) {
                                "output_quota"
                            } else {
                                "spool_failure"
                            });
                        }
                    }
                    continue;
                }
                Next::Input(bytes) => match bytes? {
                    Some(b) => Frame::decode(b)?,
                    None => return Ok(()),
                },
            }
        };
        owner.favor_pipe = true;
        request_order(&f, last)?;
        last = f.request;
        let terminal_confirmed =
            owner.final_result.is_some() && owner.cleanup_state() == CleanupState::Confirmed;
        let response = match f.kind {
            START => match verified_start(&f) {
                Err(_) => f.reply_error("invalid_spec", "start", "spec_or_digest")?,
                Ok(start) if owner.sealed => {
                    if owner
                        .intent
                        .as_ref()
                        .is_some_and(|(op, dg)| *op == start.op_id && *dg == start.spec_digest)
                    {
                        start_reply(owner, &f, id)?
                    } else {
                        f.reply_error("session_exists", "start", "incarnation_sealed")?
                    }
                }
                Ok(start) => {
                    assert!(owner.register(&start));
                    if !supported(&start.spec) {
                        owner.failure = Some(("unsupported_capability", "startup_profile"));
                    } else {
                        if vm.dead()? {
                            owner.abort();
                            return Ok(());
                        }
                        let mut cancel = queued(&mut input, last, &mut held).await?;
                        if cancel.is_none() {
                            if vm.dead()? {
                                owner.abort();
                                return Ok(());
                            }
                            if owner.acquire(&start.spec).await.is_err() {
                                if owner.root.is_some() {
                                    owner.stop("spawn_error");
                                }
                                owner.failure = Some(("spawn_failed", "acquisition"));
                            }
                            if vm.dead()? {
                                owner.abort();
                                return Ok(());
                            }
                            cancel = queued(&mut input, last, &mut held).await?;
                        }
                        if let Some(c) = cancel {
                            owner.abort();
                            owner.stop("cancelled");
                            tx.push(start_reply(owner, &f, id)?, None)?;
                            last = c.request;
                            control = Some(c);
                            continue;
                        }
                    }
                    start_reply(owner, &f, id)?
                }
            },
            SNAPSHOT => packet(SNAPSHOT_REPLY, last, 1, owner.snapshot(id))?,
            PING => packet(PONG, last, 1, f.value()?.clone())?,
            CANCEL | KILL if cancel_frame(&f) => {
                if owner.root.is_none() {
                    owner.abort();
                } else {
                    let reason = if f.value()?["reason"] == "owner_down" {
                        "owner_down"
                    } else {
                        "cancelled"
                    };
                    if f.kind == KILL {
                        owner.stop(reason);
                    } else {
                        owner.cancel(reason);
                    }
                    // During grace the control receipt is a snapshot, not a
                    // completion claim. Keep the request reader available so
                    // an explicit KILL can advance immediately.
                    if owner.cleanup_state() == CleanupState::Pending && owner.grace.is_none() {
                        control = Some(f);
                        continue;
                    }
                }
                owner.finalize(id);
                reply(&f, owner.snapshot(id))?
            }
            OP_STATUS => {
                let op = f.value()?["op_id"].as_str();
                if owner
                    .intent
                    .as_ref()
                    .is_some_and(|(id, _)| Some(id.as_str()) == op)
                {
                    start_reply(owner, &f, id)?
                } else if let Some(value) = op.and_then(|op| owner.pipes.as_ref()?.status(op)) {
                    reply(&f, value)?
                } else {
                    f.reply_error("operation_expired", "op_status", "unknown_operation")?
                }
            }
            RESIZE
                if owner.status.is_none() && owner.cleanup.is_none() && owner.grace.is_none() =>
            {
                match &owner.pipes {
                    Some(pipes) => pipes.resize(&f)?,
                    None => f.reply_error("unsupported_capability", "resize", "not_started")?,
                }
            }
            WRITE | CLOSE_STDIN | CREDIT | ACK => match owner.pipes.as_mut() {
                Some(pipes) => match f.kind {
                    WRITE => pipes.write(&f, owner.intent.as_ref().map(|(op, _)| op.as_str()))?,
                    CLOSE_STDIN => pipes.close(&f)?,
                    CREDIT => pipes.credit(&f, &mut tx)?,
                    _ => pipes.ack(&f, terminal_confirmed)?,
                },
                None => f.reply_error("invalid_spec", "request", "not_started")?,
            },
            _ => f.reply_error(
                "unsupported_capability",
                "request",
                "restricted_direct_candidate",
            )?,
        };
        tx.push(response, None)?;
    }
}

/// Watch the exact original VM throughout attach, acquisition and reply IO.
/// Custody lives outside the raced future, so dropping a blocked reply does
/// not drop the root before rollback is attempted.
pub async fn direct(ids: [String; 3], pid: u32, identity: &str) -> io::Result<()> {
    if !ids.iter().all(|s| fixed_hex(s, 16)) || pid == std::process::id() {
        return Err(invalid());
    }
    let vm = VmWatch::open(pid, identity)?;
    let mut owner = Owner::default();
    let vm_digest = digest(pid.to_string().as_bytes());
    let (result, reason) = match select(
        pin!(vm.wait()),
        pin!(serve(&mut owner, &ids, &vm, &vm_digest)),
    )
    .await
    {
        Either::Left((r, _)) => (r, "vm_down"),
        Either::Right((r, _)) => (r, "cancelled"),
    };
    // The controller may disappear during force or drain. Keep original
    // custody and reconcile with timed observations, never reissue force.
    owner.stop(reason);
    owner.pipes = None;
    while let Some(at) = owner.cleanup.as_ref().and_then(Cleanup::next_probe) {
        sleep_until(at).await;
        owner.probe_cleanup();
    }
    result
}
