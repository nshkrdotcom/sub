use crate::{
    outbox::{Outbox, OutboxFull},
    streams::{self, packet, reply},
};
use bytes::Bytes;
use futures_util::{
    FutureExt, Sink, Stream, StreamExt, TryStreamExt,
    future::{Either, select},
};
use serde_json::{Value, json};
use std::{
    future::{pending, poll_fn},
    io,
    ops::AsyncFnOnce,
    pin::pin,
    process::ExitStatus,
    task::Poll,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use sub_core::lifecycle::{Cleanup, CleanupState, Grace, Population};
use sub_custody::{ChildBindings, CommandInput, PreparedLaunch, Root, check_cwd, scopes};
use sub_interaction::{Pipes, Prepared, Progress, Resources};
use sub_wire::{
    spec::{Containment, Spec, Start},
    *,
};
use tokio::time::{Instant, sleep_until};

pub const CLEANUP_LIMIT: Duration = Duration::from_secs(5);
/// Map normalized layout once; custody and interaction never inspect wire.
pub async fn prepare_interaction(spec: &Spec) -> io::Result<Prepared> {
    if spec.terminal.is_some() {
        return Err(io::ErrorKind::Unsupported.into());
    }
    let layout = spec.layout();
    sub_interaction::prepare(sub_interaction::Config {
        input: layout.input,
        stdout: layout.stdout,
        stderr: match layout.stderr {
            sub_wire::spec::Route::Capture => sub_interaction::Output::Capture,
            sub_wire::spec::Route::Merge => sub_interaction::Output::Merge,
            sub_wire::spec::Route::Discard => sub_interaction::Output::Discard,
        },
        output_bytes: spec.output_bytes as usize,
        overflow: match spec.overflow.as_str() {
            "block" => sub_core::retention::Overflow::Block,
            "drop_oldest" => sub_core::retention::Overflow::DropOldest,
            _ => sub_core::retention::Overflow::Terminate,
        },
        drain_timeout: Duration::from_millis(spec.drain_timeout_ms),
    })
    .await
}
/// Resolve the host offer once. Requirements and later observations use
/// the same facts, even if the host also supports a different I/O mode.
pub fn direct_profile(spec: &Spec, mut cap: Value) -> Option<Value> {
    if spec.detach_policy.is_some() || spec.lease_ms.is_some() || cap["supported"] != true {
        return None;
    }
    if let Some(grid) = &spec.terminal {
        let backend = match cap["platform"].as_str()? {
            "linux" => "unix_pty",
            "windows" => "conpty",
            _ => return None,
        };
        // Provisional until both implementations have resource measurements.
        if cap["terminal"] != backend
            || cap["terminal_revision"] != grid.revision
            || grid.rows > 512
            || grid.cols > 512
            || u32::from(grid.rows).checked_mul(u32::from(grid.cols))? > 262_144
        {
            return None;
        }
        for key in ["pipe_binary", "independent_stderr", "stdin_half_close"] {
            cap[key] = false.into();
        }
        let limits = cap["limitations"].as_array_mut()?;
        limits.push("terminal_no_half_close".into());
        limits.push("terminal_control_byte_explicit".into());
    } else {
        cap["terminal"] = "none".into();
        cap["terminal_resize"] = false.into();
        cap.as_object_mut()?.remove("terminal_revision");
    }
    cap["containment_actual"] = spec.containment.as_str().into();
    spec.required_capabilities
        .iter()
        .all(|(key, want)| {
            cap.get(key).is_some_and(|got| {
                got == want || got.as_array().is_some_and(|items| items.contains(want))
            })
        })
        .then_some(cap)
}

pub struct AcquiredWorkload {
    pub custody: Root,
    pub interaction: Resources,
}

use sub_core::owner::{Acquisition, Control, OwnerPolicy, Phase, Stop, Termination};

fn termination(reason: Termination) -> &'static str {
    match reason {
        Termination::Cancelled => "cancelled",
        Termination::OwnerDown => "owner_down",
        Termination::VmDown => "vm_down",
        Termination::Deadline => "deadline",
        Termination::SpawnError => "spawn_error",
        Termination::OutputQuota => "output_quota",
        Termination::SpoolFailure => "spool_failure",
        Termination::Unknown => "unknown",
    }
}
pub fn cancellation(value: &Value) -> Termination {
    if value["reason"] == "owner_down" {
        Termination::OwnerDown
    } else {
        Termination::Cancelled
    }
}

fn outcome(a: Acquisition) -> &'static str {
    match a {
        Acquisition::Open | Acquisition::Admitted | Acquisition::Refused => "refused",
        Acquisition::Preparing | Acquisition::Uncertain => "uncertain",
        Acquisition::NoExecution => "no_execution",
        Acquisition::Acquired => "acquired",
    }
}

pub struct Origin(Instant);
impl Default for Origin {
    fn default() -> Self {
        Self(Instant::now())
    }
}
impl Origin {
    pub fn now(&self) -> Duration {
        self.0.elapsed()
    }
    fn at(&self, tick: Duration) -> Instant {
        self.0
            .checked_add(tick)
            .expect("validated lifecycle budget")
    }
}

pub struct Workload {
    pub lease_state: &'static str,
    pub origin: Origin,
    pub policy: OwnerPolicy,
    #[cfg(any(test, feature = "test-probes"))]
    pub flush_probe: Option<(u64, std::sync::mpsc::Sender<()>)>,
    #[cfg(test)]
    pub fail_registration: bool,
    #[cfg(test)]
    pub fail_pid: bool,
    // Identity is chosen once by the bootstrap, never by an attachment.
    pub namespace: NamespaceId,
    pub session: SessionId,
    pub incarnation: Incarnation,
    pub intent: Option<(StartOperation, SpecDigest)>,
    // Move the verified spec into the owner at admission; acquisition cannot
    // accept a second, freely supplied Spec. No extra spec clone on direct.
    pub admitted_spec: Option<Spec>,
    pub acquisition_at: Option<Instant>,
    pub acquired: Option<AcquiredWorkload>,
    pub pid: Option<u32>,
    pub status: Option<ExitStatus>,
    pub launch_error: Option<Value>,
    pub failure: Option<(&'static str, &'static str)>,
    pub cleanup: Option<Cleanup>,
    pub deadline: Option<Instant>,
    pub idle_duration: Option<Duration>,
    pub idle_at: Option<Instant>,
    pub cancel_plan: Vec<(String, u64)>,
    pub grace: Option<Grace>,
    pub root_wait_failed: bool,
    pub started: Option<(Instant, u64)>,
    pub finished: Option<(u64, u64)>,
    pub containment_requested: Option<Containment>,
    pub retention_ms: u64,
    pub final_result: Option<Value>,
    pub expires: Option<Instant>,

    pub epoch: u64,
    pub connected: bool,
    capabilities: Value,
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

impl Workload {
    pub fn new(
        [namespace, session, incarnation]: [String; 3],
        capabilities: fn() -> Value,
    ) -> io::Result<Self> {
        Ok(Self {
            lease_state: "not_applicable",
            namespace: namespace.try_into()?,
            session: session.try_into()?,
            incarnation: incarnation.try_into()?,
            policy: OwnerPolicy::default(),
            origin: Origin::default(),
            #[cfg(any(test, feature = "test-probes"))]
            flush_probe: None,
            #[cfg(test)]
            fail_registration: false,
            #[cfg(test)]
            fail_pid: false,
            intent: None,
            admitted_spec: None,
            acquisition_at: None,
            acquired: None,
            pid: None,
            status: None,
            launch_error: None,
            failure: None,
            cleanup: None,
            deadline: None,
            idle_duration: None,
            idle_at: None,
            cancel_plan: Vec::new(),
            grace: None,
            root_wait_failed: false,
            started: None,
            finished: None,
            containment_requested: None,
            retention_ms: 0,
            final_result: None,
            expires: None,

            epoch: 0,
            connected: false,
            capabilities: capabilities(),
        })
    }
    pub fn attach<I, O>(
        &mut self,
        epoch: u64,
        input: I,
        out: O,
        first_request: u64,
    ) -> io::Result<Attachment<I, O>> {
        if self.connected || epoch == 0 {
            return Err(invalid());
        }
        self.connected = true;
        self.epoch = epoch;
        Ok(Attachment {
            epoch: self.epoch,
            last: first_request,
            held: None,
            tx: Outbox::new(),
            notified: 0,
            event_pending: None,
            favor_pipe: false,
            input,
            out,
        })
    }
    // Invalidate delivery rights even if the connection future was dropped
    // or a prepared ticket never reached the queue. No queue walk is needed.
    pub fn retire_attachment(&mut self, expected_epoch: u64) -> bool {
        if !self.connected || self.epoch != expected_epoch {
            return false;
        }
        self.connected = false;
        if let Some(pipes) = self.interaction_mut() {
            pipes.retire_attachment();
        }
        true
    }
    fn check_attachment<I, O>(&self, attachment: &Attachment<I, O>) -> io::Result<()> {
        if !self.connected || attachment.epoch != self.epoch {
            return Err(invalid());
        }
        Ok(())
    }
    pub fn check_order<I, O>(
        &self,
        attachment: &Attachment<I, O>,
        frame: &Frame,
    ) -> io::Result<()> {
        self.check_attachment(attachment)?;
        if frame.epoch != self.epoch || attachment.last.checked_add(1) != Some(frame.request) {
            return Err(invalid());
        }
        Ok(())
    }
    pub fn register(&mut self, start: Start) -> bool {
        if !self.policy.admit() {
            return false;
        }
        self.intent = Some((start.op_id, start.spec_digest));
        self.admitted_spec = Some(start.spec);
        self.policy.changed();
        true
    }
    pub fn abort(&mut self) {
        self.admitted_spec = None;
        self.acquisition_at = None;
        if self.failure.is_none() {
            self.policy.abandon();
            self.failure = Some(("spawn_failed", "cancelled_before_publication"));
            self.policy.changed();
        }
    }
    fn scope(&self) -> &str {
        self.containment_requested
            .map(Containment::as_str)
            .unwrap_or(if cfg!(windows) { "strong" } else { "root" })
    }
    fn record_failure(&mut self, phase: &str, err: &io::Error) {
        let cause = match err.kind() {
            io::ErrorKind::NotFound => "not_found",
            io::ErrorKind::PermissionDenied => "permission_denied",
            io::ErrorKind::NotADirectory => "not_directory",
            io::ErrorKind::TimedOut => "timeout",
            #[cfg(target_os = "linux")]
            _ if err.raw_os_error() == Some(libc::ENOEXEC) => "invalid_executable",
            #[cfg(windows)]
            _ if err.raw_os_error() == Some(193) => "invalid_executable",
            _ => "other",
        };
        self.launch_error = Some(json!({"phase":phase,"cause":cause,"os_code":err.raw_os_error()}));
    }
    pub fn root(&self) -> Option<&Root> {
        self.acquired.as_ref().map(|a| &a.custody)
    }
    pub fn root_mut(&mut self) -> Option<&mut Root> {
        self.acquired.as_mut().map(|a| &mut a.custody)
    }
    pub fn interaction(&self) -> Option<&Resources> {
        self.acquired.as_ref().map(|a| &a.interaction)
    }
    pub fn interaction_mut(&mut self) -> Option<&mut Resources> {
        self.acquired.as_mut().map(|a| &mut a.interaction)
    }
    pub fn pipes(&self) -> Option<&Pipes> {
        self.interaction()?.managed()
    }
    pub fn pipes_mut(&mut self) -> Option<&mut Pipes> {
        self.interaction_mut()?.managed_mut()
    }
    pub async fn acquire(&mut self) -> io::Result<()> {
        self.acquire_with(prepare_interaction, || Ok(())).await
    }
    pub async fn acquire_with(
        &mut self,
        prepare: impl AsyncFnOnce(&Spec) -> io::Result<Prepared>,
        before_launch: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        if !self.policy.begin_acquisition() {
            return Err(invalid());
        }
        let spec = self.admitted_spec.take().ok_or_else(invalid)?;
        let result = self.acquire_inner(&spec, prepare, before_launch).await;
        self.acquisition_at = None;
        if result.is_err() {
            self.policy.preparation_failed();
        }
        if let Err(err) = &result
            && self.launch_error.is_none()
        {
            self.record_failure(
                if self.acquired.is_some() {
                    "custody"
                } else {
                    "preparation"
                },
                err,
            );
        }
        result
    }
    async fn acquire_inner(
        &mut self,
        spec: &Spec,
        prepare: impl AsyncFnOnce(&Spec) -> io::Result<Prepared>,
        before_launch: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        // Consume the supplied execution budget before preparation can wait.
        // The same absolute end is checked at the irreversible launch boundary.
        let now = Instant::now();
        let deadline = spec
            .deadline_ms
            .map(|ms| {
                now.checked_add(Duration::from_millis(ms))
                    .ok_or_else(invalid)
            })
            .transpose()?;
        let prepare_end = self.acquisition_at.into_iter().chain(deadline).min();
        let prepared = if let Some(at) = prepare_end {
            if Instant::now() >= at {
                return Err(io::ErrorKind::TimedOut.into());
            }
            tokio::time::timeout_at(at, prepare(spec)).await??
        } else {
            prepare(spec).await?
        };
        let now = Instant::now();
        let idle_duration = spec.idle_timeout_ms.map(Duration::from_millis);
        let idle_at = idle_duration
            .map(|duration| now.checked_add(duration).ok_or_else(invalid))
            .transpose()?;
        if let Err(err) = check_cwd(&spec.cwd) {
            self.record_failure("cwd", &err);
            return Err(err);
        }
        let launch = PreparedLaunch::new(
            CommandInput {
                executable: &spec.executable,
                args: &spec.args,
                cwd: &spec.cwd,
                env: &spec.env,
                group: spec.containment == Containment::Group,
            },
            ChildBindings {
                stdio: prepared.child,
            },
        )?;
        // Allocate launch metadata before entering the single-use permit.
        // Keep it local so pre-effect refusal cannot arm a workload deadline.
        let cancel_plan = spec.cancel_plan.clone();
        if self
            .acquisition_at
            .into_iter()
            .chain(deadline)
            .any(|at| Instant::now() >= at)
        {
            return Err(io::ErrorKind::TimedOut.into());
        }
        // Direct supplies its pinned VM check after potentially slow resource
        // preparation. There is no fixed bound inside synchronous OS create.
        before_launch()?;
        let permit = self.policy.enter_launch().ok_or_else(invalid)?;
        match launch.launch() {
            Ok(custody) => {
                self.acquired = Some(AcquiredWorkload {
                    custody,
                    interaction: prepared.resources,
                });
                permit.acquired();
                self.containment_requested = Some(spec.containment);
                self.deadline = deadline;
                self.idle_duration = idle_duration;
                self.idle_at = idle_at;
                self.cancel_plan = cancel_plan;
                self.retention_ms = spec.retention_ms;
            }
            Err(err) => {
                permit.no_execution();
                self.record_failure("launch", &err);
                return Err(err);
            }
        }
        // Exact custody and both halves are committed before fallible
        // observation, allocation, publication or suspension.
        self.started = Some((Instant::now(), wall_ms()));
        #[cfg(test)]
        if self.fail_pid {
            return Err(io::Error::other("injected PID observation failure"));
        }
        self.pid = Some(self.root().unwrap().pid()?);
        #[cfg(all(test, target_os = "linux"))]
        if self.fail_registration {
            return Err(io::Error::other("injected reactor registration failure"));
        }
        #[cfg(target_os = "linux")]
        self.root_mut().unwrap().register()?;
        self.policy.changed();
        Ok(())
    }
    fn observe(&mut self, status: ExitStatus) {
        if !self.policy.observe_exit() {
            return;
        }
        self.status = Some(status);
        self.deadline = None;
        self.idle_at = None;
        self.root_wait_failed = false;
        record_root_time(self.started, &mut self.finished);
        if let Some(pipes) = self.interaction_mut() {
            pipes.begin_drain(false);
        }
    }
    // A fresh stop samples native exit first; the first committed execution
    // decision and the original absolute cleanup budget cannot be replaced.
    pub fn stop(&mut self, reason: Termination) {
        self.request_stop(reason, false);
    }
    fn cancel(&mut self, reason: Termination) {
        self.request_stop(reason, true);
    }
    fn request_stop(&mut self, reason: Termination, graceful: bool) {
        if self.acquired.is_none() || self.cleanup.is_some() || (graceful && self.grace.is_some()) {
            return;
        }
        self.sample_root();
        let grace = graceful && !self.root_wait_failed && self.cancel_plan.len() > 1;
        match self.policy.stop(reason, grace) {
            Stop::Ignore => return,
            Stop::Force => return self.begin_cleanup(),
            Stop::StartGrace => {}
        }
        self.deadline = None;
        self.idle_at = None;
        if let Some(pipes) = self.interaction_mut() {
            pipes.prepare_cancel();
        }
        self.grace = Some(Grace::new(
            std::mem::take(&mut self.cancel_plan),
            self.origin.now(),
            CLEANUP_LIMIT,
        ));
        self.policy.changed();
        self.advance_grace();
    }
    fn advance_grace(&mut self) {
        self.sample_root();
        if self.status.is_none() && !self.root_wait_failed {
            while let Some((stage, ms)) = self.grace.as_mut().unwrap().next_stage(self.origin.now())
            {
                if stage == "kill" {
                    break;
                }
                let sent = self.root().unwrap().grace_signal(&stage).is_ok();
                self.policy.changed();
                if sent && ms != 0 {
                    self.grace.as_mut().unwrap().defer(self.origin.now(), ms);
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
            match self.root_mut().unwrap().try_wait() {
                Ok(Some(status)) => self.observe(status),
                Ok(None) => {}
                Err(_) => self.root_wait_failed = true,
            }
        }
    }
    fn begin_cleanup(&mut self) {
        if self.acquired.is_none() || self.cleanup.is_some() {
            return;
        }
        self.deadline = None;
        self.idle_at = None;
        let cancelled = self.policy.reason().is_some();
        if let Some(pipes) = self.interaction_mut() {
            pipes.begin_drain(cancelled);
        }
        let now = self.origin.now();
        let budget = self
            .grace
            .take()
            .map_or(CLEANUP_LIMIT, |g| g.remaining_force(now));
        let mut cleanup = Cleanup::new(now, budget, cfg!(windows));
        let root = self.root().unwrap();
        // Jobs and pidfd-bound groups retain identity across leader exit.
        if (self.status.is_none() || self.scope() != "root")
            && !matches!(root.population(), Ok(Population::Empty))
            && root.terminate().is_err()
        {
            cleanup.force_failed();
        }
        self.cleanup = Some(cleanup);
        self.policy.changed();
        self.probe_cleanup();
    }
    fn probe_cleanup(&mut self) {
        self.sample_root();
        let root = &self.acquired.as_ref().unwrap().custody;
        let cleanup = self.cleanup.as_mut().unwrap();
        let before = cleanup.state();
        cleanup.observe(
            self.origin.now(),
            self.status.is_some(),
            root.population().ok(),
            self.root_wait_failed,
        );
        if cleanup.state() != before {
            self.policy.changed();
            if cleanup.state() == CleanupState::Confirmed && self.final_result.is_some() {
                self.expires = Some(Instant::now() + Duration::from_millis(self.retention_ms));
            }
        }
    }
    pub fn cleanup_state(&self) -> CleanupState {
        self.cleanup
            .as_ref()
            .map_or(CleanupState::Pending, Cleanup::state)
    }
    fn cleanup_value(&self, state: CleanupState) -> Value {
        match state {
            CleanupState::Pending => Value::Null,
            CleanupState::Confirmed => json!(["confirmed", self.scope()]),
            CleanupState::ObservationFailed => {
                json!(["unconfirmed", "observation_failed", {"scope":self.scope(), "reason":"native_observation_or_force_failed"}])
            }
            CleanupState::TimedOut => {
                json!(["unconfirmed", "cleanup_timeout", {"scope":self.scope(), "reason":"cleanup_budget_elapsed"}])
            }
        }
    }
    // Freeze one result only after native root evidence, cleanup observation,
    // and every captured stream's terminal observation. ACKs may subsequently
    // change live retention, never the frozen result. Unconfirmed custody
    // cannot release namespace capacity.
    pub fn finalize(&mut self) {
        let (Some(status), Some((_, started)), Some((finished, elapsed)), Some(acquired)) = (
            self.status,
            self.started,
            self.finished,
            self.acquired.as_ref(),
        ) else {
            return;
        };
        let drained = acquired.interaction.drained();
        let Some(frozen) = self.policy.freeze(drained, self.cleanup_state()) else {
            return;
        };
        let interaction = &self.acquired.as_ref().unwrap().interaction;
        self.final_result = Some(json!({"id":self.session,"incarnation":self.incarnation,
            "root_exit":exit_value(status),"termination_reason":frozen.reason.map_or("natural",termination),
            "started_at_wall_ms":started,"finished_at_wall_ms":finished,"elapsed_ms":elapsed,
            "stream_summaries":streams::summaries(interaction),"output_complete":interaction.output_complete(),
            "containment_requested":self.containment_requested,"containment_actual":self.scope(),
            "cleanup":self.cleanup_value(frozen.cleanup),"final_event_seq":frozen.sequence}));
        if self.cleanup_state() == CleanupState::Confirmed {
            self.expires = Some(Instant::now() + Duration::from_millis(self.retention_ms));
        }
    }
    pub fn select_direct_profile(&mut self) -> bool {
        let Some(spec) = &self.admitted_spec else {
            return false;
        };
        if !scopes().contains(&spec.containment.as_str()) {
            return false;
        }
        let Some(profile) = direct_profile(spec, self.capabilities.clone()) else {
            return false;
        };
        self.capabilities = profile;
        true
    }
    pub fn profile_capabilities(&self) -> Value {
        let mut value = self.capabilities.clone();
        value["containment_actual"] = json!(self.containment_requested);
        value
    }
    pub fn snapshot(&self) -> Value {
        let phase = match self.policy.phase(self.failure.is_some()) {
            Phase::Prepared => "prepared",
            Phase::Starting => "starting",
            Phase::Running => "running",
            Phase::Finalizing => "finalizing",
            Phase::Finalized => "finalized",
        };
        let (accepted, written, closed) = self
            .interaction()
            .map_or((0, 0, true), Resources::input_status);
        json!({"lease":self.lease_state,"namespace_id":self.namespace,"session_id":self.session,"incarnation":self.incarnation,"phase":phase,
            "pid":self.pid,"containment_actual":self.pid.map(|_| self.scope()),"root_exit":self.status.map(exit_value),"final":self.final_result,
            "startup_operation":self.intent.as_ref().map(|(op,_)|op),"startup_failure":self.failure.map(|(code,_)|code),
            "cleanup":self.cleanup_value(self.cleanup_state()),
            "accepted_input":accepted.to_string(),"written_input":written.to_string(),"stdin_closed":closed,"event_seq":self.policy.sequence(),
            "stdin_close_requested":self.interaction().is_some_and(Resources::close_requested),
            "control_request":match self.policy.control() {Control::None=>"none",Control::Cancel=>"cancel",Control::Kill=>"kill"},
            "stop_reason":self.policy.reason().map(termination),
            "attachment_epoch":self.epoch.to_string(),"attached":self.connected,"freshness":"authoritative","streams":self.interaction().map_or(json!({}),streams::summaries),"retained_bytes":self.interaction().map_or(0,Resources::retained),
            "capabilities":self.profile_capabilities()})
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
pub fn start_reply(owner: &Workload, f: &Frame) -> io::Result<Bytes> {
    match owner.failure {
        Some((code, reason)) => f.respond(REPLY, f.epoch,
            json!({"status":"error","error":{"code":code,"stage":"start","retry":"never",
                "detail":{"reason":reason,"launch":owner.launch_error,"outcome":outcome(owner.policy.acquisition()),
                "operation":owner.intent.as_ref().map(|(op,_)|op)}}}),
        ),
        None => reply(f, owner.snapshot()),
    }
}
fn cancel_frame(f: &Frame) -> bool {
    matches!(f.kind, CANCEL | KILL)
        && f.value().is_ok_and(|v| {
            v.as_object()
                .is_some_and(|m| m.keys().all(|k| matches!(k.as_str(), "scope" | "reason")))
                && v["scope"] == "containment"
                && v.get("reason")
                    .is_none_or(|reason| f.kind == CANCEL && reason == "owner_down")
        })
}
// The codec, sink and all request/delivery bookkeeping have the lifetime
// of this connection. No process or accepted input operation lives here.
pub struct Attachment<I, O> {
    pub epoch: u64,
    pub last: u64,
    pub held: Option<Frame>,
    pub tx: Outbox,
    pub notified: u64,
    pub event_pending: Option<u64>,
    pub favor_pipe: bool,
    pub input: I,
    pub out: O,
}

impl<I, O> Attachment<I, O>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
{
    // One bounded lookahead before/after acquisition. Validate without
    // consuming the request number until the frame is actually dispatched.
    pub async fn queued(&mut self, owner: &Workload) -> io::Result<Option<Frame>> {
        owner.check_attachment(self)?;
        if self.held.is_some() {
            return Ok(None);
        }
        tokio::task::yield_now().await;
        let Some(next) = self.input.try_next().now_or_never() else {
            return Ok(None);
        };
        let frame = Frame::decode(next?.ok_or(io::ErrorKind::UnexpectedEof)?)?;
        owner.check_order(self, &frame)?;
        if cancel_frame(&frame) {
            self.last = frame.request;
            Ok(Some(frame))
        } else {
            self.held = Some(frame);
            Ok(None)
        }
    }
}

pub enum Next {
    Root(io::Result<ExitStatus>),
    Expired,
    Deadline,
    Grace,
    Cleanup,
    Input(io::Result<Option<Bytes>>),
    Pipe(io::Result<Progress>),
    Sent(io::Result<Option<sub_core::retention::Delivery>>),
}
pub async fn timer(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => pending().await,
    }
}
async fn next<I, O>(owner: &mut Workload, mut attachment: Option<&mut Attachment<I, O>>) -> Next
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
    O: Sink<Bytes, Error = io::Error> + Unpin,
{
    let observed = owner.status.is_some() || owner.root_wait_failed;
    let mut expiration = pin!(timer(owner.expires));
    let deadline_at = owner.deadline.into_iter().chain(owner.idle_at).min();
    let mut deadline = pin!(timer(deadline_at));
    let mut grace = pin!(timer(owner.grace.as_ref().map(|g| owner.origin.at(g.at()))));
    let mut cleanup = pin!(timer(
        owner
            .cleanup
            .as_ref()
            .and_then(Cleanup::next_probe)
            .map(|tick| owner.origin.at(tick))
    ));
    let (root_slot, interaction) = match owner.acquired.as_mut() {
        Some(acquired) => (Some(&mut acquired.custody), Some(&mut acquired.interaction)),
        None => (None, None),
    };
    let favor_pipe = attachment.as_ref().is_some_and(|a| a.favor_pipe);
    let mut root = pin!(async {
        if observed {
            return pending().await;
        }
        match root_slot {
            Some(root) => root.wait().await,
            None => pending().await,
        }
    });
    let mut interaction = interaction;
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
        if let Some(a) = &mut attachment {
            if let Poll::Ready(result) = a.tx.poll(cx, &mut a.out) {
                return Poll::Ready(Next::Sent(result));
            }
            #[cfg(any(test, feature = "test-probes"))]
            if a.tx.stalled_since.is_some()
                && owner
                    .flush_probe
                    .as_ref()
                    .is_some_and(|(request, _)| a.last >= *request)
            {
                let _ = owner.flush_probe.take().unwrap().1.send(());
            }
            if !favor_pipe && let Poll::Ready(result) = a.input.poll_next_unpin(cx) {
                return Poll::Ready(Next::Input(result.transpose()));
            }
        }
        if let Some(resources) = &mut interaction
            && let Poll::Ready(result) = resources.poll(cx)
        {
            return Poll::Ready(Next::Pipe(result));
        }
        if favor_pipe
            && let Some(a) = &mut attachment
            && let Poll::Ready(result) = a.input.poll_next_unpin(cx)
        {
            return Poll::Ready(Next::Input(result.transpose()));
        }
        Poll::Pending
    })
    .await
}

#[derive(Debug)]
pub enum DriveError {
    Peer(io::Error),
    Owner(io::Error),
}
impl From<io::Error> for DriveError {
    fn from(error: io::Error) -> Self {
        if error
            .get_ref()
            .is_some_and(|cause| cause.is::<OutboxFull>())
        {
            Self::Peer(error)
        } else {
            Self::Owner(error)
        }
    }
}
impl From<DriveError> for io::Error {
    fn from(error: DriveError) -> Self {
        match error {
            DriveError::Peer(e) | DriveError::Owner(e) => e,
        }
    }
}

pub enum Step {
    Progress,
    Command(Frame),
    Closed,
    Expired,
}

// One owner transition. With no attachment, native readiness and deadlines
// are unchanged; there is simply no parser, reply flush or event backlog.
pub async fn step<I, O>(
    owner: &mut Workload,
    mut attachment: Option<&mut Attachment<I, O>>,
) -> Result<Step, DriveError>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
    O: Sink<Bytes, Error = io::Error> + Unpin,
{
    tokio::task::consume_budget().await;
    if let Some(a) = &attachment {
        owner.check_attachment(a).map_err(DriveError::Peer)?;
    } else if owner.connected {
        return Err(invalid().into());
    }
    let was_final = owner.final_result.is_some();
    owner.finalize();
    // Return the newly frozen observation even without a connection; the
    // caller need not wait for the final-retention timer to observe it.
    if attachment.is_none() && !was_final && owner.final_result.is_some() {
        return Ok(Step::Progress);
    }
    if let Some(a) = &mut attachment {
        if owner.pid.is_some() && a.event_pending.is_none() && owner.policy.sequence() > a.notified
        {
            a.notified = owner.policy.sequence();
            a.tx.push(
                packet(
                    EVENT,
                    0,
                    owner.epoch,
                    json!({"event_seq":a.notified,
                        "tag":if owner.final_result.is_some() {"finalized"} else {"snapshot"},
                        "snapshot":owner.snapshot(),"data":null}),
                )?,
                None,
            )?;
            a.event_pending = Some(a.notified);
        }
        if let Some(f) = a.held.take() {
            return Ok(Step::Command(f));
        }
    }
    let ready = next(owner, attachment.as_deref_mut()).await;
    apply_next(owner, attachment, ready)
}

// Error origin is preserved where an observation enters the owner, rather
// than inferred from io::ErrorKind by the independent adapter.
pub fn apply_next<I, O>(
    owner: &mut Workload,
    mut attachment: Option<&mut Attachment<I, O>>,
    ready: Next,
) -> Result<Step, DriveError> {
    match ready {
        Next::Expired => return Ok(Step::Expired),
        Next::Root(status) => {
            match status {
                Ok(status) => owner.observe(status),
                Err(_) => owner.root_wait_failed = true,
            }
            if owner.cleanup.is_some() {
                owner.probe_cleanup();
            } else if owner.root_wait_failed {
                owner.stop(Termination::Unknown);
            } else {
                owner.begin_cleanup();
            }
        }
        Next::Deadline => owner.cancel(Termination::Deadline),
        Next::Grace => owner.advance_grace(),
        Next::Cleanup => owner.probe_cleanup(),
        Next::Sent(result) => {
            let a = attachment.as_ref().ok_or_else(invalid)?;
            owner.check_attachment(a).map_err(DriveError::Peer)?;
            if let Some(ticket) = result.map_err(DriveError::Peer)? {
                owner.pipes_mut().ok_or_else(invalid)?.settle(ticket)?;
            }
        }
        Next::Pipe(result) => {
            if let Some(a) = &mut attachment {
                a.favor_pipe = false;
            }
            owner.policy.changed();
            match result.map_err(DriveError::Owner)? {
                Progress::Activity => owner.activity(),
                Progress::Changed => {}
                Progress::Quota | Progress::Failed if owner.status.is_some() => {}
                progress => owner.stop(if matches!(progress, Progress::Quota) {
                    Termination::OutputQuota
                } else {
                    Termination::SpoolFailure
                }),
            }
        }
        Next::Input(bytes) => {
            return match bytes.map_err(DriveError::Peer)? {
                Some(b) => Ok(Step::Command(Frame::decode(b).map_err(DriveError::Peer)?)),
                None => Ok(Step::Closed),
            };
        }
    }
    // Publish at the next turn (also when no connection exists), after
    // all root, cleanup and drain facts have been observed.
    Ok(Step::Progress)
}

// Admit a command only through the owner's current epoch. A fresh START
// leaves the actual verified intent in the owner for acquisition.
pub fn dispatch<I, O>(
    owner: &mut Workload,
    attachment: &mut Attachment<I, O>,
    f: &Frame,
) -> Result<Option<Start>, DriveError> {
    owner.check_order(attachment, f).map_err(DriveError::Peer)?;
    attachment.last = f.request;
    attachment.favor_pipe = true;
    let terminal_confirmed =
        owner.final_result.is_some() && owner.cleanup_state() == CleanupState::Confirmed;
    let response = match f.kind {
        START => match verified_start(f) {
            Err(_) => f.reply_error("invalid_spec", "start", "spec_or_digest")?,
            Ok(start) if owner.policy.sealed() => {
                if owner
                    .intent
                    .as_ref()
                    .is_some_and(|(op, dg)| *op == start.op_id && *dg == start.spec_digest)
                {
                    start_reply(owner, f)?
                } else {
                    f.reply_error("session_exists", "start", "incarnation_sealed")?
                }
            }
            Ok(start) => return Ok(Some(start)),
        },
        SNAPSHOT => f.respond(SNAPSHOT_REPLY, owner.epoch, owner.snapshot())?,
        PING => f.respond(PONG, owner.epoch, f.value()?.clone())?,
        INTERRUPT => {
            if f.value()? != &json!({"scope":"containment"}) {
                f.reply_error("invalid_spec", "interrupt", "scope")?
            } else if cfg!(windows) {
                f.reply_error("unsupported_capability", "interrupt", "no_console")?
            } else if owner.cleanup.is_some() || owner.grace.is_some() || owner.status.is_some() {
                f.reply_error("not_found", "interrupt", "not_running")?
            } else if let Some(root) = owner.root() {
                match root.grace_signal("interrupt") {
                    Ok(()) => reply(f, json!({"sent":true}))?,
                    Err(_) => f.reply_error("signal_failed", "interrupt", "signal_refused")?,
                }
            } else {
                f.reply_error("not_found", "interrupt", "not_started")?
            }
        }
        CANCEL | KILL => {
            if !cancel_frame(f) {
                f.reply_error("invalid_spec", "control", "state_request")?
            } else {
                if owner.policy.request(if f.kind == KILL {
                    Control::Kill
                } else {
                    Control::Cancel
                }) {
                    if owner.acquired.is_none() {
                        owner.abort();
                    } else {
                        let reason = cancellation(f.value()?);
                        if f.kind == KILL {
                            owner.stop(reason);
                        } else {
                            owner.cancel(reason);
                        }
                    }
                }
                // Acceptance, not completion. Neither repeat nor downgrade
                // invokes cancellation or extends the original grace budget.
                owner.finalize();
                reply(f, owner.snapshot())?
            }
        }
        EVENT_ACK => {
            let seq = f.value()?["event_seq"].as_u64();
            if seq.is_some() && seq == attachment.event_pending {
                attachment.event_pending = None;
                reply(f, json!({"event_seq":seq}))?
            } else {
                f.reply_error("invalid_spec", "request", "event_ack")?
            }
        }
        OP_STATUS => {
            let op = f.value()?["op_id"].as_str();
            if owner
                .intent
                .as_ref()
                .is_some_and(|(id, _)| Some(id.as_str()) == op)
            {
                start_reply(owner, f)?
            } else if let Some(value) = op.and_then(|op| streams::status(owner.pipes()?, op)) {
                reply(f, value)?
            } else {
                f.reply_error("operation_expired", "op_status", "unknown_operation")?
            }
        }
        WRITE | CLOSE_STDIN | CREDIT | ACK => {
            let Some(acquired) = owner.acquired.as_mut() else {
                attachment.tx.push(
                    f.reply_error("invalid_spec", "request", "not_started")?,
                    None,
                )?;
                return Ok(None);
            };
            if f.kind == CLOSE_STDIN {
                let before = acquired.interaction.close_requested();
                let response = streams::close(&mut acquired.interaction, f)?;
                if acquired.interaction.close_requested() != before {
                    owner.policy.changed();
                }
                response
            } else if let Some(pipes) = acquired.interaction.managed_mut() {
                match f.kind {
                    WRITE => {
                        streams::write(pipes, f, owner.intent.as_ref().map(|(op, _)| op.as_str()))?
                    }
                    CREDIT => {
                        streams::credit(pipes, f, &mut attachment.tx)?;
                        return Ok(None);
                    }
                    _ => {
                        let (response, advanced) = streams::ack(pipes, f, terminal_confirmed)?;
                        if advanced {
                            owner.policy.changed();
                        }
                        response
                    }
                }
            } else if f.kind == WRITE {
                streams::closed_write(f, owner.intent.as_ref().map(|(op, _)| op.as_str()))?
            } else {
                f.reply_error(
                    "invalid_spec",
                    if f.kind == CREDIT { "read" } else { "ack" },
                    if f.kind == CREDIT {
                        "channel_or_cursor"
                    } else {
                        "undelivered_cursor"
                    },
                )?
            }
        }
        _ => f.reply_error("unsupported_capability", "request", "unsupported_request")?,
    };
    attachment.tx.push(response, None)?;
    Ok(None)
}

// Both adapters retain custody outside connection futures and reconcile an
// owner-fatal exit with the existing force/observation path. No retry of force.
pub async fn finish_owner(owner: &mut Workload, reason: Termination) {
    owner.retire_attachment(owner.epoch);
    owner.stop(reason);
    if let Some(resources) = owner.interaction_mut() {
        // Withdrawing managed resources cannot manufacture Disabled or EOF.
        let _ = resources.withdraw();
    }
    while let Some(at) = owner
        .cleanup
        .as_ref()
        .and_then(Cleanup::next_probe)
        .map(|tick| owner.origin.at(tick))
    {
        if owner.status.is_none() && !owner.root_wait_failed {
            let root = owner.root_mut().unwrap();
            let observed = match select(pin!(root.wait()), pin!(sleep_until(at))).await {
                Either::Left((result, _)) => Some(result),
                Either::Right(_) => None,
            };
            match observed {
                Some(Ok(status)) => owner.observe(status),
                Some(Err(_)) => owner.root_wait_failed = true,
                None => {}
            }
        } else {
            sleep_until(at).await;
        }
        owner.probe_cleanup();
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn pid_survives_reactor_registration_failure() -> io::Result<()> {
        if std::env::var_os("SUB_REACTOR_CHILD").is_some() {
            // The owner retains the input pipe until explicit cleanup. Child
            // survival must not depend on the scheduler beating a timer.
            std::io::Read::read_exact(&mut std::io::stdin(), &mut [0])?;
            return Ok(());
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let mut owner = Workload::new(
                    ["01".repeat(16), "02".repeat(16), "03".repeat(16)],
                    || json!({"platform":"linux","transport":"port"}),
                )?;
                let spec = json!({"executable":std::env::current_exe()?,
                "args":["--exact","workload::tests::pid_survives_reactor_registration_failure"],
                "cwd":std::env::current_dir()?,"env":[["SUB_REACTOR_CHILD","1"]],
                "containment":"root","stdin":"pipe","stdout":"capture","stderr":"discard",
                "deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":100,
                "required_capabilities":[],"overflow":"block","output_bytes":4096,
                "retention_ms":1000,"cancel_plan":[["kill",0]]});
                let start: Start = serde_json::from_value(json!({"op_id":format!("{:032x}", 4),
                "spec_digest":"05".repeat(32),"spec":spec}))?;
                assert!(owner.register(start));
                owner.fail_registration = true;
                assert!(owner.acquire().await.is_err());
                let original = owner.root().unwrap().pid()?;
                assert_eq!(owner.pid, Some(original));
                owner.failure = Some(("spawn_failed", "acquisition"));
                let request = Frame::decode(crate::streams::packet_raw(START, 2, 1, b"{}")?)?;
                let response = Frame::decode(start_reply(&owner, &request)?)?;
                assert_eq!(response.value()?["error"]["detail"]["outcome"], "acquired");
                let expected: Value =
                    serde_json::from_str(include_str!("../../tests/contracts/start_failure.json"))?;
                assert_eq!(response.value()?, &expected);
                assert_eq!(owner.snapshot()["pid"], original);
                assert!(owner.snapshot()["streams"]["stdout"].is_object());
                let mut attachment = owner.attach(
                    1,
                    futures_util::stream::pending(),
                    sub_wire::writer(tokio::io::sink()),
                    1,
                )?;
                owner.stop(Termination::SpawnError);
                tokio::time::timeout(Duration::from_secs(6), async {
                    while owner.final_result.is_none() {
                        step(&mut owner, Some(&mut attachment))
                            .await
                            .map_err(io::Error::from)?;
                    }
                    Ok::<_, io::Error>(())
                })
                .await??;
                assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
                assert!(owner.status.is_some());
                assert_eq!(owner.pid, Some(original));
                let final_snapshot = owner.snapshot();
                assert_eq!(final_snapshot["phase"], "finalized");
                assert!(final_snapshot["final"]["stream_summaries"]["stdout"].is_object());
                Ok(())
            })
    }
}
