#[cfg(target_os = "linux")]
pub use crate::linux::vm_identity;
#[cfg(target_os = "linux")]
use crate::linux::{VmWatch, vm_watch_available};
#[cfg(windows)]
pub use crate::windows::vm_identity;
#[cfg(windows)]
use crate::windows::{VmWatch, vm_watch_available};
use crate::{spec::Spec, streaming::reply, wire::*, workload::*};
use bytes::Bytes;
use futures_util::{
    Sink, SinkExt, Stream, TryStreamExt,
    future::{Either, select},
};
use serde_json::{Value, json};
use std::{io, pin::pin, time::Duration};
use sub_core::owner::{Control, Termination};
use tokio::time::timeout;

const IO_LIMIT: Duration = Duration::from_secs(10);
pub fn capabilities() -> Value {
    json!({"platform":std::env::consts::OS,"arch":std::env::consts::ARCH,
        "protocol":[2,0],"transport":"port","supported":true,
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
        && spec.detach_policy.is_none()
        && spec.lease_ms.is_none()
        && spec.required_capabilities.iter().all(|(key, want)| {
            cap.get(key).is_some_and(|got| {
                got == want || got.as_array().is_some_and(|items| items.contains(want))
            })
        })
}

async fn send(
    out: &mut (impl Sink<Bytes, Error = io::Error> + Unpin),
    bytes: Bytes,
) -> io::Result<()> {
    timeout(IO_LIMIT, out.send(bytes)).await?
}
// Direct acquisition keeps the exact original VM witness, including checks
// on both sides of lookahead and after acquisition. The enclosing direct()
// also races the whole connection against VM death, with custody outside it.
async fn acquire_direct<I, O>(
    owner: &mut Workload,
    vm: &VmWatch,
    attachment: &mut Attachment<I, O>,
    f: &Frame,
) -> io::Result<bool>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
{
    if !owner.admitted_spec.as_ref().is_some_and(supported) {
        owner.policy.abandon();
        owner.admitted_spec = None;
        owner.failure = Some(("unsupported_capability", "startup_profile"));
        attachment.tx.push(start_reply(owner, f)?, None)?;
        return Ok(true);
    }
    if vm.dead()? {
        owner.abort();
        return Ok(false);
    }
    let mut cancel = attachment.queued(owner).await?;
    if cancel.is_none() {
        if vm.dead()? {
            owner.abort();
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
            owner.abort();
            return Ok(false);
        }
        cancel = attachment.queued(owner).await?;
    }
    if let Some(c) = cancel {
        owner.abort();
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

async fn serve(owner: &mut Workload, vm: &VmWatch, vm_digest: &str) -> io::Result<()> {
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
    let mut attachment = owner.attach(1, input, out, hello.request)?;
    send(&mut attachment.out,hello.respond(ATTACHED, 1,json!({"attachment_epoch":1.to_string(),"guardian_build":env!("CARGO_PKG_VERSION"),"capabilities":capabilities(),"state_summary":owner.snapshot()}))?).await?;
    loop {
        match step(owner, Some(&mut attachment)).await? {
            Step::Progress => {}
            Step::Closed | Step::Expired => return Ok(()),
            Step::Command(f) => {
                if let Some(start) = dispatch(owner, &mut attachment, &f)? {
                    if owner.register(start) {
                        if !acquire_direct(owner, vm, &mut attachment, &f).await? {
                            return Ok(());
                        }
                    } else {
                        // A valid START always has exactly one bounded reply.
                        // Registration refusal cannot silently consume its ID.
                        attachment.tx.push(
                            f.reply_error("session_exists", "start", "registration_refused")?,
                            None,
                        )?;
                    }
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
    let mut owner = Workload::new(ids, capabilities)?;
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
