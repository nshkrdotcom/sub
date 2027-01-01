use crate::session::*;
use crate::wire::Hello;
use bytes::Bytes;
use futures_util::{
    Sink, SinkExt, Stream, TryStreamExt,
    future::{Either, select},
};
use serde_json::{Value, json};
use std::{io, pin::pin, time::Duration};
use sub_core::owner::{Control, Termination};
#[cfg(target_os = "linux")]
pub use sub_custody::linux::vm_identity;
#[cfg(target_os = "linux")]
use sub_custody::linux::{VmWatch, vm_watch_available};
use sub_custody::scopes;
#[cfg(windows)]
pub use sub_custody::windows::vm_identity;
#[cfg(windows)]
use sub_custody::windows::{VmWatch, vm_watch_available};
use sub_wire::interaction::reply;
use sub_wire::*;
use tokio::time::timeout;

const IO_LIMIT: Duration = Duration::from_secs(10);
pub fn capabilities() -> Value {
    json!({"platform":std::env::consts::OS,"arch":std::env::consts::ARCH,
        "protocol":[3,0],"transport":"port","supported":true,"bootstrap_max_bytes":4096,
        "mode":"local_direct","control_transport":"port",
        "data_transport":if !cfg!(feature="managed") {"none"} else if cfg!(windows) {"local_pipe"} else {"local_socket"},
        "separate_data_lane":cfg!(feature="managed"),"lifetime_kind":"original_vm_and_control",
        "limits":{"control_packet_bytes":262144,"data_packet_bytes":65688,"metadata_bytes":4096,
            "control_request_slots":3,"data_request_slots":1,"control_outbox_bytes":524288,
            "data_outbox_bytes":524288,"protected_bytes":16384,"protected_frames":4},
        "vm_death_watch":vm_watch_available(),
        "containment_available":scopes(),
        "pipe_binary":cfg!(feature="managed"),"independent_stderr":cfg!(feature="managed"),"stdin_half_close":cfg!(feature="managed"),
        "native_product":"subd","native_version":env!("CARGO_PKG_VERSION"),"native_variant":if cfg!(feature="managed") {"full"} else {"lean"},
        "terminal":"none","terminal_resize":false,"recoverable":false,
        "interrupt_modes":if cfg!(windows) { vec![] } else { vec!["sigint"] },"terminate_modes":if cfg!(windows) { vec![] } else { vec!["sigterm"] },"resource_limits":[],"credentials":["current"],
        "limitations":if cfg!(windows) { vec!["direct_pipes_only"] } else { vec!["direct_pipes_only","root_only_descendants_unowned","process_group_escape"] }})
}

async fn send(
    out: &mut (impl Sink<Bytes, Error = io::Error> + Unpin),
    bytes: Bytes,
) -> io::Result<()> {
    timeout(IO_LIMIT, out.send(bytes)).await?
}
fn live_vm(vm: &VmWatch) -> io::Result<()> {
    if vm.dead()? {
        Err(io::ErrorKind::Interrupted.into())
    } else {
        Ok(())
    }
}
// Direct acquisition keeps the exact original VM witness, including checks
// on both sides of lookahead and after acquisition. The enclosing direct()
// also races the whole connection against VM death, with custody outside it.
async fn acquire_direct<I, O>(
    owner: &mut Session,
    vm: &VmWatch,
    attachment: &mut Attachment<I, O>,
    f: &Frame,
) -> io::Result<bool>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
{
    if !owner.select_direct_profile() {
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
        if owner
            .acquire_with(prepare_interaction, || live_vm(vm))
            .await
            .is_err()
        {
            if owner.acquired.is_some() {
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
        publish_start(owner, attachment, f)?;
    }
    Ok(true)
}

async fn serve(owner: &mut Session, vm: &VmWatch, vm_digest: &str) -> io::Result<()> {
    let (mut input, out) = sub_guardian::open()?;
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
            Step::Acquire(f) => {
                attachment.pending_start = None;
                if !acquire_direct(owner, vm, &mut attachment, &f).await? {
                    return Ok(());
                }
            }
            Step::Command(f) => {
                if let Some(start) = dispatch(owner, &mut attachment, &f)? {
                    if owner.register(start) {
                        if !owner.select_direct_profile() {
                            if !acquire_direct(owner, vm, &mut attachment, &f).await? {
                                return Ok(());
                            }
                        } else {
                            match owner.begin_data(&mut attachment, &f) {
                                Ok(true) => {}
                                Ok(false) => {
                                    if !acquire_direct(owner, vm, &mut attachment, &f).await? {
                                        return Ok(());
                                    }
                                }
                                Err(_) => {
                                    owner.abort();
                                    owner.failure = Some(("spawn_failed", "data_endpoint"));
                                    attachment.tx.push(start_reply(owner, &f)?, None)?;
                                }
                            }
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
    let mut owner = Session::new(ids, capabilities)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Read,
        process::{Command, Stdio},
    };
    use sub_core::{lifecycle::CleanupState, owner::Acquisition};

    #[test]
    fn controller_loss_at_launch_boundary() -> io::Result<()> {
        const CASE: &str = "startup::tests::controller_loss_at_launch_boundary";
        if std::env::var_os("SUB_PRECREATE_CONTROLLER").is_some() {
            return io::stdin().read_exact(&mut [0]);
        }
        if std::env::var_os("SUB_PRECREATE_TARGET").is_some() {
            loop {
                std::thread::park();
            }
        }

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let _context = runtime.enter();
        for after_check in [false, true] {
            let mut controller = Command::new(std::env::current_exe()?)
                .args(["--exact", CASE])
                .env("SUB_PRECREATE_CONTROLLER", "1")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?;
            let vm = VmWatch::open(controller.id(), &vm_identity(controller.id())?)?;
            let mut owner = Session::new(
                ["01".repeat(16), "02".repeat(16), "03".repeat(16)],
                capabilities,
            )?;
            let mut env = vec![("SUB_PRECREATE_TARGET".to_owned(), "1".to_owned())];
            if let Ok(root) = std::env::var("SystemRoot") {
                env.push(("SystemRoot".into(), root));
            }
            let start = serde_json::from_value(
                json!({"op_id":"04".repeat(16),"spec_digest":"05".repeat(32),
                "spec":{"executable":std::env::current_exe()?,"args":["--exact",CASE],"cwd":std::env::current_dir()?,"env":env,
                "containment":if cfg!(windows) {"strong"} else {"root"},"stdin":"closed","stdout":"discard","stderr":"discard",
                "bootstrap":null,"deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":1000,"overflow":"block","output_bytes":0,
                "retention_ms":1000,"cancel_plan":[["kill",0]]}}),
            )?;
            assert!(owner.register(start));
            // Order death on either side of the final check, without racing OS creation.
            let result = runtime.block_on(owner.acquire_with(prepare_interaction, || {
                if after_check {
                    live_vm(&vm)?;
                }
                controller.kill()?;
                controller.wait()?;
                if after_check { Ok(()) } else { live_vm(&vm) }
            }));
            if after_check {
                result?;
                assert!(vm.dead()?);
                assert_eq!(owner.policy.acquisition(), Acquisition::Acquired);
                let pid = owner.root().unwrap().pid()?;
                owner.abort();
                runtime.block_on(finish_owner(&mut owner, Termination::VmDown));
                assert_eq!(owner.pid, Some(pid));
                assert!(!owner.status.unwrap().success());
                assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
            } else {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
                assert_eq!(owner.policy.acquisition(), Acquisition::Refused);
                assert!(owner.acquired.is_none());
            }
        }
        Ok(())
    }
}
