//! One native owner. Direct VM watch and independent preparation are adapters.
#[cfg(target_os = "linux")]
use crate::linux::{Root, VmWatch, vm_watch_available};
#[cfg(windows)]
use crate::windows::{Root, VmWatch, vm_watch_available};
use crate::{
    bootstrap::{DEFAULT_SCOPE, NEGATIVE_TTL, Reservation, SealOutcome},
    lifecycle::{Cleanup, CleanupState, Grace, Population},
    spec::{Containment, Spec, Start},
    streaming::{Outbox, OutboxFull, Pipes, Progress, packet, reply},
    wire::*,
};
use bytes::Bytes;
use futures_util::{
    FutureExt, Sink, SinkExt, Stream, StreamExt, TryStreamExt,
    future::{Either, select},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    future::{pending, poll_fn},
    io,
    ops::AsyncFnOnce,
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
const ACQUISITION_LIMIT: Duration = Duration::from_secs(5);
const SETTLEMENT_RETRY: Duration = Duration::from_millis(25);

#[derive(Clone, Copy)]
enum Settlement {
    NeverStarted,
    Settled,
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn scopes() -> &'static [&'static str] {
    #[cfg(windows)]
    {
        &["strong"]
    }
    #[cfg(target_os = "linux")]
    if crate::linux::group_available() {
        &["root", "group"]
    } else {
        &["root"]
    }
}

pub fn capabilities() -> Value {
    json!({"platform":std::env::consts::OS,"arch":std::env::consts::ARCH,
        "protocol":[1,0],"transport":"port","supported":true,
        "vm_death_watch":vm_watch_available(),
        "containment_available":scopes(),
        "pipe_binary":true,"independent_stderr":true,"stdin_half_close":true,
        "terminal":"none","terminal_resize":false,"recoverable":false,
        "interrupt_modes":if cfg!(windows) { vec![] } else { vec!["sigint"] },"terminate_modes":if cfg!(windows) { vec![] } else { vec!["sigterm"] },"resource_limits":[],"credentials":["current"],
        "limitations":if cfg!(windows) { vec!["direct_pipes_only"] } else { vec!["direct_pipes_only","root_only_descendants_unowned","process_group_escape"] }})
}

fn supported(spec: &Spec) -> bool {
    let mut cap = capabilities();
    cap["containment_actual"] = json!(spec.containment);
    let containment = scopes().contains(&spec.containment.as_str());
    containment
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
    if digest(raw.spec.get().as_bytes()) != start.spec_digest.as_str() {
        return Err(invalid());
    }
    Ok(start)
}

fn check_cwd(cwd: &str) -> io::Result<()> {
    if !std::fs::metadata(cwd)?.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    #[cfg(target_os = "linux")]
    rustix::fs::access(cwd, rustix::fs::Access::EXEC_OK)?;
    Ok(())
}

fn launch(spec: &Spec, stdio: [File; 3]) -> io::Result<Root> {
    #[cfg(windows)]
    let mut command = windows_spawn::Command::new(&spec.executable);
    #[cfg(target_os = "linux")]
    let mut command = std::process::Command::new(&spec.executable);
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
        Root::spawn(command, stdio, spec.containment == Containment::Group)
    }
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
fn cancellation(value: &Value) -> Termination {
    if value["reason"] == "owner_down" {
        Termination::OwnerDown
    } else {
        Termination::Cancelled
    }
}

fn outcome(a: Acquisition) -> &'static str {
    match a {
        Acquisition::Refused => "refused",
        Acquisition::Uncertain => "uncertain",
        Acquisition::NoExecution => "no_execution",
        Acquisition::Acquired => "acquired",
    }
}

struct Origin(Instant);
impl Default for Origin {
    fn default() -> Self {
        Self(Instant::now())
    }
}
impl Origin {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
    fn at(&self, tick: Duration) -> Instant {
        self.0
            .checked_add(tick)
            .expect("validated lifecycle budget")
    }
}

struct Owner {
    origin: Origin,
    policy: OwnerPolicy,
    #[cfg(test)]
    fenced_flush: Option<Duration>,
    #[cfg(test)]
    flush_probe: Option<(u64, std::sync::mpsc::Sender<()>)>,
    // Identity is chosen once by the bootstrap, never by an attachment.
    namespace: NamespaceId,
    session: SessionId,
    incarnation: Incarnation,
    intent: Option<(StartOperation, SpecDigest)>,
    // Move the verified spec into the owner at admission; acquisition cannot
    // accept a second, freely supplied Spec. No extra spec clone on direct.
    admitted_spec: Option<Spec>,
    acquisition_at: Option<Instant>,
    root: Option<Root>,
    pipes: Option<Pipes>,
    pid: Option<u32>,
    status: Option<ExitStatus>,
    launch_error: Option<Value>,
    failure: Option<(&'static str, &'static str)>,
    cleanup: Option<Cleanup>,
    deadline: Option<Instant>,
    idle_duration: Option<Duration>,
    idle_at: Option<Instant>,
    cancel_plan: Vec<(String, u64)>,
    grace: Option<Grace>,
    root_wait_failed: bool,
    started: Option<(Instant, u64)>,
    finished: Option<(u64, u64)>,
    containment_requested: Option<Containment>,
    retention_ms: u64,
    final_result: Option<Value>,
    expires: Option<Instant>,
    // The immutable final/negative receipt has its own deadline. Pending
    // metadata work does not own the retention clock or the attachment.
    settlement: Option<(Settlement, Instant)>,
    // Drop last, after root, pipes and retained data. Direct has no lock
    // or allocation here.
    reservation: Option<Box<Reservation>>,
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
    fn direct([namespace, session, incarnation]: [String; 3]) -> io::Result<Self> {
        Ok(Self {
            namespace: namespace.try_into()?,
            session: session.try_into()?,
            incarnation: incarnation.try_into()?,
            policy: OwnerPolicy::default(),
            origin: Origin::default(),
            #[cfg(test)]
            fenced_flush: None,
            #[cfg(test)]
            flush_probe: None,
            intent: None,
            admitted_spec: None,
            acquisition_at: None,
            root: None,
            pipes: None,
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
            settlement: None,
            reservation: None,
        })
    }
    fn independent(reservation: Reservation) -> io::Result<Self> {
        let ids = reservation.anchor().ids.clone();
        Ok(Self {
            reservation: Some(Box::new(reservation)),
            ..Self::direct(ids)?
        })
    }
    fn claim_at(&self) -> Option<Instant> {
        if self.policy.sealed() {
            None
        } else {
            self.reservation.as_ref().and_then(|r| r.claim_at())
        }
    }
    // Expiry and START admission share one owner and its immutable clock.
    fn expire_claim(&mut self) -> io::Result<()> {
        let at = self.claim_at().ok_or_else(invalid)?;
        let anchor = self.reservation.as_ref().ok_or_else(invalid)?.anchor();
        self.intent = Some((
            anchor.operation.clone().try_into()?,
            anchor.digest.clone().try_into()?,
        ));
        self.policy.seal();
        self.failure = Some(("spawn_failed", "claim_expired"));
        self.policy.changed();
        self.expires = Some(at + NEGATIVE_TTL);
        self.begin_settlement(Settlement::NeverStarted)
    }
    fn begin_settlement(&mut self, kind: Settlement) -> io::Result<()> {
        // Every call has positive eligibility evidence. Attempt once even
        // with zero retention; never wait for a contended guard.
        if self.settlement.is_some() {
            return Err(invalid());
        }
        self.settlement = Some((kind, Instant::now()));
        self.try_settlement()
    }
    fn try_settlement(&mut self) -> io::Result<()> {
        let (kind, _) = self.settlement.ok_or_else(invalid)?;
        let reservation = self.reservation.as_mut().ok_or_else(invalid)?;
        let published = match kind {
            Settlement::NeverStarted => reservation.never_started()?,
            Settlement::Settled => reservation.settled()?,
        };
        self.settlement = if published {
            None
        } else {
            Some((kind, Instant::now() + SETTLEMENT_RETRY))
        };
        Ok(())
    }
    // An observed failure before process creation is a negative receipt.
    // After entering native launch, an absent handle is NOT proof of no effect.
    // Keep the sealed reservation on ambiguous failure. Reconcile any root
    // we actually acquired through the original owner cleanup machinery.
    fn independent_acquisition_failed(&mut self) -> io::Result<()> {
        self.admitted_spec = None;
        self.acquisition_at = None;
        if self.reservation.is_some() {
            self.failure = Some((
                "spawn_failed",
                if !self.policy.acquisition().negative() {
                    "acquisition"
                } else {
                    "no_root_acquired"
                },
            ));
            if self.root.is_none() {
                self.expires = Some(Instant::now() + NEGATIVE_TTL);
            } else {
                self.stop(Termination::SpawnError);
            }
            if self.policy.acquisition().negative() {
                self.begin_settlement(Settlement::NeverStarted)?;
            }
        }
        Ok(())
    }
    fn attach<I, O>(
        &mut self,
        input: I,
        out: O,
        first_request: u64,
    ) -> io::Result<Attachment<I, O>> {
        self.policy.attach().ok_or_else(invalid)?;
        Ok(Attachment {
            epoch: self.policy.epoch(),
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
    fn retire_attachment(&mut self, expected_epoch: u64) -> bool {
        if !self.policy.retire(expected_epoch) {
            return false;
        }
        if let Some(pipes) = &mut self.pipes {
            pipes.retire_attachment();
        }
        true
    }
    fn check_attachment<I, O>(&self, attachment: &Attachment<I, O>) -> io::Result<()> {
        if !self.policy.attached() || attachment.epoch != self.policy.epoch() {
            return Err(invalid());
        }
        Ok(())
    }
    fn check_order<I, O>(&self, attachment: &Attachment<I, O>, frame: &Frame) -> io::Result<()> {
        self.check_attachment(attachment)?;
        if frame.epoch != self.policy.epoch() || frame.request <= attachment.last {
            return Err(invalid());
        }
        Ok(())
    }
    fn admits(&self, start: &Start) -> bool {
        self.reservation.as_ref().is_none_or(|reservation| {
            let anchor = reservation.anchor();
            anchor.operation == start.op_id.as_str()
                && anchor.digest == start.spec_digest.as_str()
                && anchor.bytes == start.spec.output_bytes
                && start.spec.overflow == "block"
                && start.spec.deadline_ms.is_some_and(|ms| ms <= 86_400_000)
                && start.spec.retention_ms <= 60_000
                && start.spec.required_capabilities.is_empty()
                && supported(&start.spec)
        })
    }
    fn register(&mut self, start: Start) -> io::Result<bool> {
        if self.policy.sealed() {
            return Ok(false);
        }
        if !self.admits(&start) {
            return Err(invalid());
        }
        if let Some(reservation) = &mut self.reservation {
            // Seal before acquisition. If a future is abandoned after seal,
            // the same reactor has an absolute reconciliation wake source.
            match reservation.seal(start.spec.containment.as_str())? {
                SealOutcome::Sealed => {}
                SealOutcome::Busy => return Ok(false),
                SealOutcome::ClaimExpired => {
                    self.expire_claim()?;
                    return Ok(false);
                }
            }
            self.acquisition_at = Some(Instant::now() + ACQUISITION_LIMIT);
        }
        self.policy.seal();
        self.intent = Some((start.op_id, start.spec_digest));
        self.admitted_spec = Some(start.spec);
        self.policy.changed();
        Ok(true)
    }
    fn expire_acquisition(&mut self) -> io::Result<()> {
        let entered = self
            .reservation
            .as_ref()
            .ok_or_else(invalid)?
            .acquisition_entered();
        if entered
            && self.policy.acquisition() == Acquisition::Refused
            && !self.policy.enter_launch()
        {
            return Err(invalid());
        }
        self.independent_acquisition_failed()
    }
    fn abort(&mut self) -> io::Result<()> {
        self.admitted_spec = None;
        self.acquisition_at = None;
        if let Some(reservation) = &mut self.reservation {
            // No cancellation can turn an ambiguous failed launch into
            // a negative receipt. Acquisition is owned, never retried.
            if self.root.is_none() && self.failure.is_none() {
                let no_effect = !reservation.acquisition_entered();
                self.expires = Some(Instant::now() + NEGATIVE_TTL);
                if no_effect {
                    self.begin_settlement(Settlement::NeverStarted)?;
                }
            }
            if self.failure.is_some() {
                return Ok(());
            }
        }
        self.policy.seal();
        self.failure = Some(("spawn_failed", "cancelled_before_publication"));
        self.policy.changed();
        Ok(())
    }
    fn scope(&self) -> &str {
        self.containment_requested
            .map(Containment::as_str)
            .unwrap_or(DEFAULT_SCOPE)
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
    async fn acquire(&mut self) -> io::Result<()> {
        self.acquire_with(Pipes::prepare).await
    }
    async fn acquire_with(
        &mut self,
        prepare: impl AsyncFnOnce(&Spec) -> io::Result<(Pipes, [File; 3])>,
    ) -> io::Result<()> {
        // This is the only path from admitted spec to native launch. Direct
        // still races its outer VM witness; independent acquisition is never
        // raced against the attachment. The seal has a separate fallback timer.
        let spec = self.admitted_spec.take().ok_or_else(invalid)?;
        if let Some(reservation) = &mut self.reservation {
            if !self.policy.sealed()
                || self.intent.is_none()
                || self.root.is_some()
                || self.failure.is_some()
            {
                return Err(invalid());
            }
            reservation.enter_acquisition()?;
        }
        let result = self.acquire_inner(&spec, prepare).await;
        self.acquisition_at = None;
        if let Err(err) = &result
            && self.launch_error.is_none()
        {
            self.record_failure(
                if self.root.is_some() {
                    "custody"
                } else {
                    "preparation"
                },
                err,
            );
        }
        if result.is_err() && self.reservation.is_some() {
            // A recorded acquisition failure is a normal START outcome; a
            // failed reservation transition is fatal, not a peer disconnect.
            return self.independent_acquisition_failed();
        }
        result
    }
    async fn acquire_inner(
        &mut self,
        spec: &Spec,
        prepare: impl AsyncFnOnce(&Spec) -> io::Result<(Pipes, [File; 3])>,
    ) -> io::Result<()> {
        let (pipes, stdio) = if let Some(at) = self.acquisition_at {
            if Instant::now() >= at {
                return Err(io::ErrorKind::TimedOut.into());
            }
            tokio::time::timeout_at(at, prepare(spec)).await??
        } else {
            prepare(spec).await?
        };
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
        // Validate cwd separately. Never return argv, paths or OS message text.
        if let Err(err) = check_cwd(&spec.cwd) {
            self.record_failure("cwd", &err);
            return Err(err);
        }
        #[cfg(target_os = "linux")]
        if spec.containment == Containment::Group {
            crate::linux::prepare_group()?;
        }
        // Filesystem validation may have consumed the rest of the
        // acquisition budget. Check again before crossing the launch boundary.
        if self.acquisition_at.is_some_and(|at| Instant::now() >= at) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        // Store custody before any fallible query, response or await.
        if !self.policy.enter_launch() {
            return Err(invalid());
        }
        // Both platform adapters return errors only before exec/create
        // succeeds. Windows spawn_with commits infallibly after CreateProcessW.
        // Linux registration is separate and always runs under owned custody.
        let root = launch(spec, stdio).inspect_err(|e| {
            self.policy.complete_launch(false);
            self.record_failure("launch", e);
        })?;
        self.root = Some(root);
        self.policy.complete_launch(true);
        self.containment_requested = Some(spec.containment);
        self.deadline = deadline;
        self.idle_duration = idle_duration;
        self.idle_at = idle_at;
        self.cancel_plan = spec.cancel_plan.clone();
        self.started = Some((Instant::now(), wall_ms()));
        self.retention_ms = spec.retention_ms;
        self.pipes = Some(pipes);
        #[cfg(target_os = "linux")]
        self.root.as_mut().unwrap().register()?;
        self.pid = Some(self.root.as_ref().unwrap().pid()?);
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
        if let Some(pipes) = &mut self.pipes {
            pipes.begin_drain(false);
        }
    }
    // A fresh stop samples native exit first; the first committed execution
    // decision and the original absolute cleanup budget cannot be replaced.
    fn stop(&mut self, reason: Termination) {
        self.request_stop(reason, false);
    }
    fn cancel(&mut self, reason: Termination) {
        self.request_stop(reason, true);
    }
    fn request_stop(&mut self, reason: Termination, graceful: bool) {
        if self.root.is_none() || self.cleanup.is_some() || (graceful && self.grace.is_some()) {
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
        if let Some(pipes) = &mut self.pipes {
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
                let sent = self.root.as_ref().unwrap().grace_signal(&stage).is_ok();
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
            pipes.begin_drain(self.policy.reason().is_some());
        }
        let now = self.origin.now();
        let budget = self
            .grace
            .take()
            .map_or(CLEANUP_LIMIT, |g| g.remaining_force(now));
        let mut cleanup = Cleanup::new(now, budget, cfg!(windows));
        let root = self.root.as_ref().unwrap();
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
        let root = self.root.as_ref().unwrap();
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
    fn cleanup_state(&self) -> CleanupState {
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
    fn finalize(&mut self) {
        let (Some(status), Some((_, started)), Some((finished, elapsed)), Some(pipes)) = (
            self.status,
            self.started,
            self.finished,
            self.pipes.as_ref(),
        ) else {
            return;
        };
        let Some(frozen) = self.policy.freeze(pipes.drained(), self.cleanup_state()) else {
            return;
        };
        self.final_result = Some(json!({"id":self.session,"incarnation":self.incarnation,
            "root_exit":exit_value(status),"termination_reason":frozen.reason.map_or("natural",termination),
            "started_at_wall_ms":started,"finished_at_wall_ms":finished,"elapsed_ms":elapsed,
            "stream_summaries":pipes.streams(),"output_complete":pipes.output_complete(),
            "containment_requested":self.containment_requested,"containment_actual":self.scope(),
            "cleanup":self.cleanup_value(frozen.cleanup),"final_event_seq":frozen.sequence}));
        if self.cleanup_state() == CleanupState::Confirmed {
            self.expires = Some(Instant::now() + Duration::from_millis(self.retention_ms));
        }
    }
    fn profile_capabilities(&self) -> Value {
        let mut value = capabilities();
        value["containment_actual"] = json!(self.containment_requested);
        if self.reservation.is_some() {
            // Private engineering profile; public probe remains direct-only.
            value["transport"] = json!(if cfg!(windows) {
                "local_pipe"
            } else {
                "local_socket"
            });
            value["supported"] = json!(true);
            value["vm_death_watch"] = json!(false);
            value["limitations"] =
                json!(["private_local_independent", "trusted_principal", "ram_only"]);
        }
        value
    }
    fn snapshot(&self) -> Value {
        let phase = match self.policy.phase(self.failure.is_some()) {
            Phase::Prepared => "prepared",
            Phase::Starting => "starting",
            Phase::Running => "running",
            Phase::Finalizing => "finalizing",
            Phase::Finalized => "finalized",
        };
        let (accepted, written, closed) = self
            .pipes
            .as_ref()
            .map_or((0, 0, true), Pipes::input_status);
        json!({"namespace_id":self.namespace,"session_id":self.session,"incarnation":self.incarnation,"phase":phase,
            "pid":self.pid,"containment_actual":self.pid.map(|_| self.scope()),"root_exit":self.status.map(exit_value),"final":self.final_result,
            "startup_operation":self.intent.as_ref().map(|(op,_)|op),"startup_failure":self.failure.map(|(code,_)|code),
            "cleanup":self.cleanup_value(self.cleanup_state()),
            "accepted_input":accepted.to_string(),"written_input":written.to_string(),"stdin_closed":closed,"event_seq":self.policy.sequence(),
            "stdin_close_requested":self.pipes.as_ref().is_some_and(Pipes::close_requested),
            "control_request":match self.policy.control() {Control::None=>"none",Control::Cancel=>"cancel",Control::Kill=>"kill"},
            "stop_reason":self.policy.reason().map(termination),
            "attachment_epoch":self.policy.epoch().to_string(),"attached":self.policy.attached(),"freshness":"authoritative","streams":self.pipes.as_ref().map_or(json!({}),Pipes::streams),"retained_bytes":self.pipes.as_ref().map_or(0,Pipes::retained),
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
fn start_reply(owner: &Owner, f: &Frame) -> io::Result<Bytes> {
    match owner.failure {
        Some((code, reason)) => packet(
            REPLY,
            f.request,
            f.epoch,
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
async fn send(
    out: &mut (impl Sink<Bytes, Error = io::Error> + Unpin),
    bytes: Bytes,
) -> io::Result<()> {
    timeout(IO_LIMIT, out.send(bytes)).await?
}
// The codec, sink and all request/delivery bookkeeping have the lifetime
// of this connection. No process or accepted input operation lives here.
struct Attachment<I, O> {
    epoch: u64,
    last: u64,
    held: Option<Frame>,
    tx: Outbox,
    notified: u64,
    event_pending: Option<u64>,
    favor_pipe: bool,
    input: I,
    out: O,
}

impl<I, O> Attachment<I, O>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
{
    // One bounded lookahead before/after acquisition. Validate without
    // consuming the request number until the frame is actually dispatched.
    async fn queued(&mut self, owner: &Owner) -> io::Result<Option<Frame>> {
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

enum Next {
    Root(io::Result<ExitStatus>),
    Expired,
    ClaimExpired,
    AcquisitionExpired,
    Settlement,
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
async fn next<I, O>(owner: &mut Owner, mut attachment: Option<&mut Attachment<I, O>>) -> Next
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
    O: Sink<Bytes, Error = io::Error> + Unpin,
{
    let observed = owner.status.is_some() || owner.root_wait_failed;
    let claim_at = owner.claim_at();
    let acquisition_at = owner.acquisition_at;
    let mut expiration = pin!(timer(claim_at.or(acquisition_at).or(owner.expires)));
    let mut settlement = pin!(timer(owner.settlement.map(|(_, at)| at)));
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
    let root_slot = &mut owner.root;
    let pipes = &mut owner.pipes;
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
    poll_fn(|cx| {
        if expiration.as_mut().poll(cx).is_ready() {
            return Poll::Ready(if claim_at.is_some() {
                Next::ClaimExpired
            } else if acquisition_at.is_some() {
                Next::AcquisitionExpired
            } else {
                Next::Expired
            });
        }
        if settlement.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Next::Settlement);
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
            #[cfg(test)]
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
        if let Some(pipes) = pipes
            && let Poll::Ready(result) = pipes.poll(cx)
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
enum DriveError {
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

enum Step {
    Progress,
    Command(Frame),
    Closed,
    Expired,
}

// One owner transition. With no attachment, native readiness and deadlines
// are unchanged; there is simply no parser, reply flush or event backlog.
async fn step<I, O>(
    owner: &mut Owner,
    mut attachment: Option<&mut Attachment<I, O>>,
) -> Result<Step, DriveError>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
    O: Sink<Bytes, Error = io::Error> + Unpin,
{
    tokio::task::consume_budget().await;
    if let Some(a) = &attachment {
        owner.check_attachment(a).map_err(DriveError::Peer)?;
    } else if owner.policy.attached() {
        return Err(invalid().into());
    }
    let was_final = owner.final_result.is_some();
    owner.finalize();
    // Cold metadata settlement only. A timeout or failed observation never
    // releases capacity. Keep unresolved debt in the descriptor, not a
    // resident helper forever. Direct's retention behavior is unchanged.
    let cleanup_state = owner.cleanup_state();
    if let Some(reservation) = &owner.reservation
        && cleanup_state != CleanupState::Pending
    {
        if cleanup_state == CleanupState::Confirmed && owner.final_result.is_some() {
            if reservation.is_sealed() && owner.settlement.is_none() {
                owner.begin_settlement(Settlement::Settled)?;
            }
        } else if owner.expires.is_none() && owner.pipes.as_ref().is_none_or(Pipes::drained) {
            owner.expires = Some(Instant::now() + NEGATIVE_TTL);
        }
    }
    // A pending transition is not a reason to keep the owner beyond its
    // deadline, even when a peer has a held command or an event to deliver.
    if owner.reservation.is_some() && owner.expires.is_some_and(|at| Instant::now() >= at) {
        return Ok(Step::Expired);
    }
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
                    owner.policy.epoch(),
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
fn apply_next<I, O>(
    owner: &mut Owner,
    mut attachment: Option<&mut Attachment<I, O>>,
    ready: Next,
) -> Result<Step, DriveError> {
    match ready {
        Next::Expired => return Ok(Step::Expired),
        Next::ClaimExpired => owner.expire_claim()?,
        Next::AcquisitionExpired => owner.expire_acquisition()?,
        Next::Settlement => {
            if owner.expires.is_some_and(|at| Instant::now() >= at) {
                return Ok(Step::Expired);
            }
            owner.try_settlement()?;
        }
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
                owner.pipes.as_mut().ok_or_else(invalid)?.settle(ticket)?;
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
fn dispatch<I, O>(
    owner: &mut Owner,
    attachment: &mut Attachment<I, O>,
    f: &Frame,
) -> Result<Option<()>, DriveError> {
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
            Ok(start) if !owner.admits(&start) => {
                f.reply_error("invalid_spec", "start", "admission_binding")?
            }
            Ok(start) => {
                if owner.register(start)? {
                    return Ok(Some(()));
                }
                if owner.policy.sealed() {
                    start_reply(owner, f)?
                } else {
                    // No seal, no accepted operation, no workload effect.
                    // A matching retry is allowed only under the same claim.
                    packet(
                        REPLY,
                        f.request,
                        owner.policy.epoch(),
                        json!({"status":"error","error":{"code":"busy","stage":"start",
                            "retry":"safe","detail":{"reason":"admission_busy_unaccepted"}}}),
                    )?
                }
            }
        },
        SNAPSHOT => packet(
            SNAPSHOT_REPLY,
            f.request,
            owner.policy.epoch(),
            owner.snapshot(),
        )?,
        PING => packet(PONG, f.request, owner.policy.epoch(), f.value()?.clone())?,
        INTERRUPT => {
            if f.value()? != &json!({"scope":"containment"}) {
                f.reply_error("invalid_spec", "interrupt", "scope")?
            } else if cfg!(windows) {
                f.reply_error("unsupported_capability", "interrupt", "no_console")?
            } else if owner.cleanup.is_some() || owner.grace.is_some() || owner.status.is_some() {
                f.reply_error("not_found", "interrupt", "not_running")?
            } else if let Some(root) = &owner.root {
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
                    if owner.root.is_none() {
                        owner.abort()?;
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
            } else if let Some(value) = op.and_then(|op| owner.pipes.as_ref()?.status(op)) {
                reply(f, value)?
            } else {
                f.reply_error("operation_expired", "op_status", "unknown_operation")?
            }
        }
        WRITE | CLOSE_STDIN | CREDIT | ACK => match owner.pipes.as_mut() {
            Some(pipes) => match f.kind {
                WRITE => pipes.write(f, owner.intent.as_ref().map(|(op, _)| op.as_str()))?,
                CLOSE_STDIN => {
                    let before = pipes.close_requested();
                    let response = pipes.close(f)?;
                    if pipes.close_requested() != before {
                        owner.policy.changed();
                    }
                    response
                }
                CREDIT => pipes.credit(f, &mut attachment.tx)?,
                _ => {
                    owner.policy.changed();
                    pipes.ack(f, terminal_confirmed)?
                }
            },
            None => f.reply_error("invalid_spec", "request", "not_started")?,
        },
        _ => f.reply_error("unsupported_capability", "request", "direct_pipes_only")?,
    };
    attachment.tx.push(response, None)?;
    Ok(None)
}

// Direct acquisition keeps the exact original VM witness, including checks
// on both sides of lookahead and after acquisition. The enclosing direct()
// also races the whole connection against VM death, with custody outside it.
async fn acquire_direct<I, O>(
    owner: &mut Owner,
    vm: &VmWatch,
    attachment: &mut Attachment<I, O>,
    f: &Frame,
) -> io::Result<bool>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
{
    if !owner.admitted_spec.as_ref().is_some_and(supported) {
        owner.admitted_spec = None;
        owner.failure = Some(("unsupported_capability", "startup_profile"));
        attachment.tx.push(start_reply(owner, f)?, None)?;
        return Ok(true);
    }
    if vm.dead()? {
        owner.abort()?;
        return Ok(false);
    }
    let mut cancel = attachment.queued(owner).await?;
    if cancel.is_none() {
        if vm.dead()? {
            owner.abort()?;
            return Ok(false);
        }
        if owner.acquire().await.is_err() {
            if owner.root.is_some() {
                owner.stop(Termination::SpawnError);
            }
            owner.failure = Some((
                "spawn_failed",
                if owner.policy.acquisition().negative() {
                    "no_root_acquired"
                } else {
                    "acquisition"
                },
            ));
        }
        if vm.dead()? {
            owner.abort()?;
            return Ok(false);
        }
        cancel = attachment.queued(owner).await?;
    }
    if let Some(c) = cancel {
        owner.abort()?;
        owner.stop(cancellation(c.value()?));
        // START lookahead has already consumed the correlated control frame.
        // Preserve acquisition rollback, and publish the same acceptance fact
        // as ordinary dispatch before returning its receipt.
        owner.policy.request(if c.kind == KILL {
            Control::Kill
        } else {
            Control::Cancel
        });
        attachment.tx.push(start_reply(owner, f)?, None)?;
        attachment.tx.push(reply(&c, owner.snapshot())?, None)?;
    } else {
        attachment.tx.push(start_reply(owner, f)?, None)?;
    }
    Ok(true)
}

async fn serve(owner: &mut Owner, vm: &VmWatch, vm_digest: &str) -> io::Result<()> {
    let (mut input, out) = crate::open()?;
    let hello = Frame::decode(
        timeout(IO_LIMIT, input.try_next())
            .await??
            .ok_or(io::ErrorKind::UnexpectedEof)?,
    )?;
    let h = Hello::parse(&hello)?;
    if h.namespace_id != owner.namespace
        || h.session_id != owner.session
        || h.incarnation != owner.incarnation
        || h.vm_identity != vm_digest
        || vm.dead()?
    {
        return Err(invalid());
    }
    let mut attachment = owner.attach(input, out, hello.request)?;
    send(&mut attachment.out,packet(ATTACHED,hello.request,owner.policy.epoch(),json!({"attachment_epoch":owner.policy.epoch().to_string(),"guardian_build":env!("CARGO_PKG_VERSION"),"capabilities":capabilities(),"state_summary":owner.snapshot()}))?).await?;
    loop {
        match step(owner, Some(&mut attachment)).await? {
            Step::Progress => {}
            Step::Closed | Step::Expired => return Ok(()),
            Step::Command(f) => {
                if dispatch(owner, &mut attachment, &f)?.is_some()
                    && !acquire_direct(owner, vm, &mut attachment, &f).await?
                {
                    return Ok(());
                }
            }
        }
    }
}

/// Watch the exact original VM throughout attach, acquisition and reply IO.
/// Custody lives outside the raced future, so dropping a blocked reply does
/// not drop the root before rollback is attempted.
pub async fn direct(ids: [String; 3], pid: u32, identity: &str) -> io::Result<()> {
    if pid == std::process::id() {
        return Err(invalid());
    }
    let vm = VmWatch::open(pid, identity)?;
    let mut owner = Owner::direct(ids)?;
    let vm_digest = digest(pid.to_string().as_bytes());
    let (result, reason) =
        match select(pin!(vm.wait()), pin!(serve(&mut owner, &vm, &vm_digest))).await {
            Either::Left((r, _)) => (r, Termination::VmDown),
            Either::Right((r, _)) => (r, Termination::Cancelled),
        };
    // The controller may disappear during force or drain. Keep original
    // custody and reconcile with timed observations, never reissue force.
    finish_owner(&mut owner, reason).await;
    result
}

// Both adapters retain custody outside connection futures and reconcile an
// owner-fatal exit with the existing force/observation path. No retry of force.
async fn finish_owner(owner: &mut Owner, reason: Termination) {
    owner.retire_attachment(owner.policy.epoch());
    owner.stop(reason);
    owner.pipes = None;
    while let Some(at) = owner
        .cleanup
        .as_ref()
        .and_then(Cleanup::next_probe)
        .map(|tick| owner.origin.at(tick))
    {
        if owner.status.is_none() && !owner.root_wait_failed {
            let root = owner.root.as_mut().unwrap();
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

// The owner outlives every peer. A single persistent handshake future is
// polled alongside the existing owner step; slow peers never get a worker
// or an owner-wide await. Acquisition is intentionally outside that race.
pub(crate) async fn prepared(mut reservation: Reservation) -> io::Result<()> {
    let (mut listener, authority) = reservation.listen()?;
    // The launcher may have died. Losing it cannot revoke independent custody.
    let _ = std::io::Write::write_all(&mut io::stdout(), b"1\n");
    let mut owner = Owner::independent(reservation)?;
    let result = independent(&mut owner, &mut listener, &authority).await;
    // Drop rendezvous before releasing lifetime exclusion. Unknown custody
    // or failed metadata publication remains charged in the reservation.
    drop(listener);
    finish_owner(&mut owner, Termination::SpawnError).await;
    result?;
    if owner.settlement.is_some() {
        eprintln!("owner retention expired with metadata settlement pending; debt retained");
    }
    if !owner
        .reservation
        .as_ref()
        .ok_or_else(invalid)?
        .retire_credentials()?
    {
        eprintln!("namespace busy at credential retirement; record and credential retained");
    }
    Ok(())
}

async fn independent(
    owner: &mut Owner,
    listener: &mut crate::local::Listener,
    authority: &crate::local::Authority,
) -> io::Result<()> {
    let mut current = None;
    loop {
        let (input, out, takeover) = {
            let mut incoming = pin!(listener.authenticated(authority));
            loop {
                let turn =
                    match select(incoming.as_mut(), pin!(step(owner, current.as_mut()))).await {
                        Either::Left((result, _)) => Either::Left(result),
                        Either::Right((result, _)) => Either::Right(result),
                    };
                match turn {
                    Either::Left(result) => break result?,
                    Either::Right(result) => {
                        let outcome = match result {
                            Ok(Step::Command(f)) => {
                                let a = current.as_mut().ok_or_else(invalid)?;
                                match dispatch(owner, a, &f) {
                                    Ok(Some(())) => {
                                        // Accepted acquisition belongs to the owner. A
                                        // peer loss here affects its receipt, not launch.
                                        owner.acquire().await?;
                                        a.tx.push(start_reply(owner, &f)?, None)
                                            .map(|()| Step::Progress)
                                            .map_err(DriveError::from)
                                    }
                                    Ok(None) => Ok(Step::Progress),
                                    Err(error) => Err(error),
                                }
                            }
                            other => other,
                        };
                        match outcome {
                            Ok(Step::Progress) => {}
                            Ok(Step::Expired) => return Ok(()),
                            Ok(Step::Closed) | Err(DriveError::Peer(_)) => {
                                if let Some(old) = current.take() {
                                    owner.retire_attachment(old.epoch);
                                }
                            }
                            Err(DriveError::Owner(error)) => return Err(error),
                            Ok(Step::Command(_)) => return Err(invalid()),
                        }
                    }
                }
            }
        };
        // An authenticated peer needs explicit takeover permission to displace
        // a live writer. Check epoch exhaustion before revoking anyone.
        if owner.policy.epoch() == u64::MAX || (owner.policy.attached() && !takeover) {
            continue;
        }
        if let Some(old) = current.take() {
            #[cfg(test)]
            if old.epoch == 1 {
                owner.fenced_flush = old.tx.stalled_since.map(|start| start.elapsed());
            }
            owner.retire_attachment(old.epoch);
        }
        let mut a = owner.attach(input, out, 2)?;
        a.tx.push(
            packet(
                ATTACHED,
                2,
                owner.policy.epoch(),
                json!({
                    "attachment_epoch":owner.policy.epoch().to_string(),
                    "guardian_build":env!("CARGO_PKG_VERSION"),
                    "capabilities":owner.profile_capabilities(), "state_summary":owner.snapshot()
                }),
            )?,
            None,
        )?;
        // The old authority is gone even if this ATTACHED never flushes.
        current = Some(a);
    }
}

#[cfg(test)]
mod tests;
