//! Direct startup authority. Streaming, grace plans and final settlement belong
//! to subsequent gates; unsupported profiles are rejected before acquisition.
#[cfg(target_os = "linux")]
use crate::linux::{Root, VmWatch, vm_watch_available};
#[cfg(windows)]
use crate::windows::{Root, VmWatch, vm_watch_available};
use crate::{
    lifecycle::Population,
    spec::{Spec, Start},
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
    fs::File, future::pending, io, path::Path, pin::pin, process::ExitStatus, time::Duration,
};
use tokio::time::{Instant, sleep, timeout};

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
        "protocol":[1,0],"transport":"port","supported":false,"startup_only":true,
        "vm_death_watch":vm_watch_available(),
        "containment_available":if cfg!(windows) { vec!["group","strong"] } else { vec!["group"] },
        "pipe_binary":false,"independent_stderr":false,"stdin_half_close":false,
        "terminal":"none","terminal_resize":false,"recoverable":false,
        "interrupt_modes":[],"terminate_modes":[],"resource_limits":[],"credentials":["current"],
        "limitations":["startup_only","no_streaming_or_final_result"]})
}

fn actual() -> &'static str {
    if cfg!(windows) { "strong" } else { "group" }
}
fn supported(spec: &Spec) -> bool {
    let mut cap = capabilities();
    cap["containment_actual"] = json!(actual());
    let containment = spec.containment == "group" || cfg!(windows) && spec.containment == "strong";
    containment
        && Path::new(&spec.executable).is_absolute()
        && spec.stdin == "closed"
        && spec.stdout == "discard"
        && spec.stderr == "discard"
        && spec.terminal.is_none()
        && spec.cgroup_dir.is_none()
        && spec.credentials == json!("current")
        && spec.limits.is_empty()
        && spec.deadline_ms.is_none()
        && spec.idle_timeout_ms.is_none()
        && spec.on_root_exit == "terminate_containment"
        && spec.cancel_plan.len() == 1
        && spec
            .cancel_plan
            .first()
            .is_some_and(|(stage, ms)| stage == "kill" && *ms == 0)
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

fn launch(spec: &Spec) -> io::Result<Root> {
    let null = if cfg!(windows) { "NUL" } else { "/dev/null" };
    let stdio = [
        File::open(null)?,
        File::options().write(true).open(null)?,
        File::options().write(true).open(null)?,
    ];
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
        Root::group(command, stdio)
    }
}

#[derive(Default)]
struct Owner {
    // Once sealed, no later request can acquire another root, including failure.
    sealed: bool,
    intent: Option<(String, String)>,
    root: Option<Root>,
    pid: Option<u32>,
    status: Option<ExitStatus>,
    failure: Option<(&'static str, &'static str)>,
    cleanup: Option<&'static str>,
    cleanup_deadline: Option<Instant>,
    force_requested: bool,
    force_failed: bool,
    sequence: u64,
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
    fn acquire(&mut self, spec: &Spec) -> io::Result<()> {
        // Store custody before any fallible query, response or await.
        self.root = Some(launch(spec)?);
        self.pid = Some(self.root.as_ref().unwrap().pid()?);
        self.sequence += 1;
        Ok(())
    }
    async fn wait_root(&mut self) -> io::Result<ExitStatus> {
        if self.status.is_some() {
            return pending().await;
        }
        match &mut self.root {
            Some(root) => root.wait().await,
            None => pending().await,
        }
    }
    fn observe(&mut self, status: ExitStatus) {
        self.status = Some(status);
        self.sequence += 1;
    }
    async fn stop(&mut self) -> io::Result<()> {
        let Some(root) = &mut self.root else {
            return Ok(());
        };
        // On Linux, never signal a numeric group after its leader has been reaped.
        // Windows retains its Job identity independently of the root exit.
        let end = *self
            .cleanup_deadline
            .get_or_insert_with(|| Instant::now() + CLEANUP_LIMIT);
        if self.force_failed {
            return Err(io::Error::other("cleanup_unconfirmed"));
        }
        if self.status.is_some() && root.population()? == Population::Empty {
            self.cleanup = Some("confirmed");
            self.sequence += 1;
            return Ok(());
        }
        if !self.force_requested && (self.status.is_none() || cfg!(windows)) {
            self.force_requested = true;
            if let Err(error) = root.terminate() {
                if self.status.is_none() {
                    self.status = root.try_wait()?;
                }
                if self.status.is_none() || cfg!(windows) {
                    self.force_failed = true;
                    return Err(error);
                }
            }
        }
        if self.status.is_none() {
            self.status = Some(tokio::time::timeout_at(end, root.wait()).await??);
        }
        loop {
            match root.population()? {
                Population::Empty => {
                    self.cleanup = Some("confirmed");
                    break;
                }
                Population::Unverified => {
                    self.cleanup = Some("unverified");
                    break;
                }
                Population::Populated if Instant::now() >= end => {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                Population::Populated => sleep(Duration::from_millis(10)).await,
            }
        }
        self.sequence += 1;
        Ok(())
    }
    fn snapshot(&self, id: &[String; 3]) -> Value {
        let phase = if self.status.is_some() || self.failure.is_some() {
            "finalizing"
        } else if self.pid.is_some() {
            "running"
        } else if self.sealed {
            "starting"
        } else {
            "prepared"
        };
        json!({"namespace_id":id[0],"session_id":id[1],"incarnation":id[2],"phase":phase,
            "pid":self.pid,"containment_actual":self.pid.map(|_| actual()),"root_exit":self.status.map(exit_value),"final":null,
            "startup_operation":self.intent.as_ref().map(|(op,_)|op),"startup_failure":self.failure.map(|(code,_)|code),
            "cleanup":self.cleanup.map(|v|if v=="confirmed" {json!(["confirmed",actual()])} else {json!(["unconfirmed","observation_failed",{"scope":"group","reason":"group_emptiness_unverified"}])}),
            "accepted_input":"0","written_input":"0","stdin_closed":true,"event_seq":self.sequence,
            "attachment_epoch":"1","attached":true,"freshness":"authoritative","streams":{},"retained_bytes":0,
            "durability_pending":false,"capabilities":capabilities(),"pending_controls":{"cancel":null,"outcomes":[]}})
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
fn packet(kind: u8, req: u64, epoch: u64, value: Value) -> io::Result<Bytes> {
    Frame::encode(
        kind,
        req,
        epoch,
        &serde_json::to_vec(&value).map_err(io::Error::other)?,
    )
}
fn reply(f: &Frame, value: Value) -> io::Result<Bytes> {
    packet(
        REPLY,
        f.request,
        f.epoch,
        json!({"status":"ok","result":value}),
    )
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
    loop {
        let f = if let Some(f) = held.take() {
            f
        } else {
            let next = match select(pin!(owner.wait_root()), pin!(input.try_next())).await {
                Either::Left((status, _)) => Either::Left(status),
                Either::Right((bytes, _)) => Either::Right(bytes),
            };
            match next {
                Either::Left(status) => {
                    owner.observe(status?);
                    owner.stop().await?;
                    continue;
                }
                Either::Right(bytes) => match bytes? {
                    Some(b) => Frame::decode(b)?,
                    None => return Ok(()),
                },
            }
        };
        request_order(&f, last)?;
        last = f.request;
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
                            if owner.acquire(&start.spec).is_err() {
                                if owner.root.is_some() {
                                    owner.stop().await?;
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
                            owner.stop().await?;
                            send(&mut out, start_reply(owner, &f, id)?).await?;
                            last = c.request;
                            send(&mut out, reply(&c, owner.snapshot(id))?).await?;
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
                } else if owner.cleanup.is_none() {
                    owner.stop().await?;
                }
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
                } else {
                    f.reply_error("operation_expired", "op_status", "unknown_operation")?
                }
            }
            _ => f.reply_error("unsupported_capability", "request", "startup_only")?,
        };
        send(&mut out, response).await?;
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
    let result = match select(
        pin!(vm.wait()),
        pin!(serve(&mut owner, &ids, &vm, &vm_digest)),
    )
    .await
    {
        Either::Left((r, _)) => r,
        Either::Right((r, _)) => r,
    };
    // If a bounded rollback fails, report uncertainty rather than success.
    // The next gate must retain live custody and reconcile beyond this bound.
    // Continue an interrupted rollback with its original deadline; never
    // silently retry a failed force or extend the budget.
    if owner.root.is_some() && owner.cleanup.is_none() && owner.stop().await.is_err() {
        return Err(io::Error::other("cleanup_unconfirmed"));
    }
    result
}
