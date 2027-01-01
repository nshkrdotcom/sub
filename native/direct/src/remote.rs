//! Standalone Remote Direct product shell. The agent is only the authenticated
//! relay and exact native parent witness. It cannot renew on a client's behalf
//! in the conforming implementation; native CHALLENGE/PING owns the finite grant.
use crate::session::*;
use bytes::Bytes;
use futures_util::{
    Sink, SinkExt, Stream, TryStreamExt,
    future::{Either, select},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{io, pin::pin, time::Duration};
use sub_core::{
    direct_lease::Lease,
    owner::{Control, Termination},
};
#[cfg(target_os = "linux")]
use sub_custody::linux::VmWatch;
#[cfg(windows)]
use sub_custody::windows::VmWatch;
use sub_wire::*;
use tokio::time::{Instant, timeout_at};

pub fn capabilities() -> Value {
    let mut value = crate::startup::capabilities();
    value["mode"] = "remote_direct".into();
    value["transport"] = "agent_tls".into();
    value["control_transport"] = "agent_tls".into();
    value["data_transport"] = if cfg!(feature = "managed") {
        "agent_tls"
    } else {
        "none"
    }
    .into();
    value["lifetime_kind"] = "original_remote_controller_lease".into();
    value["vm_death_watch"] = false.into();
    value["remote_lease_ms"] = 5000_u64.into();
    value["remote_challenge_cadence_ms"] = 1000_u64.into();
    value["remote_lease_bounds_ms"] = json!([1000, 60_000]);
    value["limitations"]
        .as_array_mut()
        .expect("product capabilities")
        .extend([
            json!("bounded_partition_expiry"),
            json!("trusted_agent_relay"),
        ]);
    value
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    host_id: String,
    namespace_id: NamespaceId,
    session_id: SessionId,
    incarnation: Incarnation,
    agent_identity: String,
    minor: u8,
}

fn elapsed(origin: Instant) -> io::Result<u64> {
    origin
        .elapsed()
        .as_millis()
        .try_into()
        .map_err(|_| invalid())
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn nonce(text: &str) -> io::Result<[u8; 32]> {
    if !fixed_hex(text, 32) {
        return Err(invalid());
    }
    let mut result = [0; 32];
    for (index, byte) in result.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).map_err(|_| invalid())?;
    }
    Ok(result)
}
fn live(agent: &VmWatch, lease: &Lease, origin: Instant) -> io::Result<()> {
    if agent.dead()? || !lease.live(elapsed(origin)?) {
        Err(io::ErrorKind::Interrupted.into())
    } else {
        Ok(())
    }
}
fn expire(owner: &mut Session, lease: &mut Lease) {
    lease.stop();
    owner.lease_state = "expired";
    owner.abort();
    owner.stop(Termination::OwnerDown);
}

fn challenge<I, O>(
    owner: &Session,
    attachment: &mut Attachment<I, O>,
    lease: &mut Lease,
    origin: Instant,
) -> io::Result<()> {
    let now = elapsed(origin)?;
    if let Some(pending) = lease.pending() {
        return if now < pending.response_end {
            Ok(())
        } else {
            Err(io::ErrorKind::TimedOut.into())
        };
    }
    if lease.next_at().is_some_and(|at| now < at) {
        return Ok(());
    }
    let issued = lease
        .issue(now, sub_custody::random()?)
        .map_err(|_| invalid())?;
    let payload = json!({"challenge_seq":issued.sequence,"nonce":hex(&issued.nonce),
        "response_remaining_ms":issued.response_end - now});
    attachment.tx.protected(sub_guardian::control::packet(
        CHALLENGE,
        0,
        owner.epoch,
        owner.subject(),
        payload,
    )?)
}

fn echo<I, O>(
    owner: &mut Session,
    attachment: &mut Attachment<I, O>,
    frame: &Frame,
    lease: &mut Lease,
    origin: Instant,
) -> io::Result<()> {
    owner.check_order(attachment, frame)?;
    attachment.last = frame.request;
    let value = frame.value()?;
    let result = (|| {
        if !value.as_object().is_some_and(|map| {
            map.len() == 2 && map.contains_key("challenge_seq") && map.contains_key("nonce")
        }) {
            return Err(invalid());
        }
        let sequence = value["challenge_seq"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(invalid)?;
        let challenge_nonce = nonce(value["nonce"].as_str().ok_or_else(invalid)?)?;
        lease
            .echo(sequence, challenge_nonce, elapsed(origin)?)
            .map_err(|_| invalid())
    })();
    let response = match result {
        Ok(receipt) => {
            owner.lease_state = "active";
            frame.respond(
                PONG,
                owner.epoch,
                json!({"challenge_seq":receipt.sequence,
                "lease_remaining_ms":receipt.remaining_ms}),
            )?
        }
        Err(_) => {
            frame.reply_error("stale_attachment", "lease", "challenge_mismatch_or_expired")?
        }
    };
    attachment.tx.protected(response)
}

async fn acquire<I, O>(
    owner: &mut Session,
    agent: &VmWatch,
    attachment: &mut Attachment<I, O>,
    frame: &Frame,
    lease: &mut Lease,
    origin: Instant,
) -> io::Result<bool>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
{
    if !owner.select_direct_profile() {
        owner.policy.abandon();
        owner.admitted_spec = None;
        owner.failure = Some(("unsupported_capability", "startup_profile"));
        attachment.tx.push(start_reply(owner, frame)?, None)?;
        return Ok(true);
    }
    if live(agent, lease, origin).is_err() {
        expire(owner, lease);
        return Ok(false);
    }
    let mut cancel = attachment.queued(owner).await?;
    if cancel.is_none() {
        if owner
            .acquire_with(prepare_interaction, || live(agent, lease, origin))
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
        // Native create may be one indivisible OS call. The returned Root is
        // already committed by acquire_with before this strict post-create cut.
        if live(agent, lease, origin).is_err() {
            expire(owner, lease);
            return Ok(false);
        }
        cancel = attachment.queued(owner).await?;
    }
    if let Some(cancel) = cancel {
        owner.abort();
        owner.stop(cancellation(cancel.value()?));
        owner.policy.request(if cancel.kind == KILL {
            Control::Kill
        } else {
            Control::Cancel
        });
        attachment.tx.push(start_reply(owner, frame)?, None)?;
        attachment
            .tx
            .protected(sub_wire::interaction::reply(&cancel, owner.snapshot())?)?;
    } else {
        publish_start(owner, attachment, frame)?;
    }
    Ok(true)
}

async fn serve<I, O>(
    owner: &mut Session,
    agent: &VmWatch,
    agent_identity: &str,
    mut input: I,
    output: O,
    lease_ms: u64,
    startup_ms: u64,
    origin: Instant,
) -> io::Result<()>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
    O: Sink<Bytes, Error = io::Error> + Unpin,
{
    let startup_end = origin + Duration::from_millis(startup_ms);
    let frame = Frame::decode(
        timeout_at(startup_end, input.try_next())
            .await??
            .ok_or(io::ErrorKind::UnexpectedEof)?,
    )?;
    let hello: Hello = serde_json::from_value(frame.value()?.clone()).map_err(|_| invalid())?;
    if frame.kind != HELLO
        || frame.request != 1
        || frame.epoch != 0
        || hello.minor != 0
        || frame.subject != owner.subject()
        || hello.host_id != owner.host()
        || hello.namespace_id != owner.namespace
        || hello.session_id != owner.session
        || hello.incarnation != owner.incarnation
        || hello.agent_identity != agent_identity
        || agent.dead()?
    {
        return Err(invalid());
    }
    let mut attachment = owner.attach(1, input, output, frame.request)?;
    let attached = frame.respond(
        ATTACHED,
        1,
        json!({"attachment_epoch":"1","guardian_build":env!("CARGO_PKG_VERSION"),
        "capabilities":owner.capabilities(),"state_summary":owner.snapshot()}),
    )?;
    timeout_at(startup_end, attachment.out.send(attached)).await??;
    let mut lease = Lease::new(lease_ms, startup_ms).map_err(|_| invalid())?;
    let mut waiting: Option<Frame> = None;
    loop {
        let now = elapsed(origin)?;
        let expired = lease
            .pending()
            .is_some_and(|pending| now >= pending.response_end)
            || lease.end().is_some_and(|end| now >= end)
            || (lease.end().is_none() && now >= startup_ms);
        if expired || agent.dead()? {
            expire(owner, &mut lease);
            return Ok(());
        }
        if challenge(owner, &mut attachment, &mut lease, origin).is_err() {
            expire(owner, &mut lease);
            return Ok(());
        }
        if owner.policy.acquisition().negative() {
            waiting = None;
        }
        if waiting.is_some() && lease.live(now) {
            let ready = waiting.take().unwrap();
            attachment.pending_start = None;
            if !acquire(owner, agent, &mut attachment, &ready, &mut lease, origin).await? {
                return Ok(());
            }
        }
        let wake = lease
            .pending()
            .map(|challenge| challenge.response_end)
            .or(lease.next_at())
            .ok_or_else(invalid)?;
        let progress = match select(
            pin!(tokio::time::sleep_until(
                origin + Duration::from_millis(wake)
            )),
            pin!(step(owner, Some(&mut attachment))),
        )
        .await
        {
            Either::Left(_) => continue,
            Either::Right((progress, _)) => progress?,
        };
        match progress {
            Step::Progress => {}
            Step::Closed | Step::Expired => return Ok(()),
            Step::Acquire(frame) => {
                waiting = Some(frame);
            }
            Step::Command(frame) if frame.kind == PING => {
                echo(owner, &mut attachment, &frame, &mut lease, origin)?
            }
            Step::Command(frame) => {
                if let Some(start) = dispatch(owner, &mut attachment, &frame)? {
                    if !owner.register(start) {
                        attachment.tx.push(
                            frame.reply_error("session_exists", "start", "registration_refused")?,
                            None,
                        )?;
                        continue;
                    }
                    owner.acquisition_at = Some(startup_end);
                    if !owner.select_direct_profile() {
                        attachment.pending_start = None;
                        if !acquire(owner, agent, &mut attachment, &frame, &mut lease, origin)
                            .await?
                        {
                            return Ok(());
                        }
                    } else {
                        match owner.begin_data(&mut attachment, &frame) {
                            Ok(true) => {}
                            Ok(false) => {
                                let correlation = frame.respond(START, frame.epoch, json!({}))?;
                                attachment.pending_start =
                                    Some(Frame::decode(correlation.clone())?);
                                waiting = Some(Frame::decode(correlation)?);
                            }
                            Err(_) => {
                                owner.abort();
                                owner.failure = Some(("spawn_failed", "data_endpoint"));
                                attachment.tx.push(start_reply(owner, &frame)?, None)?;
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Entry point used only by the independently verified agent-owned subd child.
/// Agent death races the complete serving future. Root remains outside that
/// future and is reconciled by the same native cleanup owner after any cut.
pub async fn owner(
    ids: [String; 3],
    host: String,
    agent_pid: u32,
    agent_identity: &str,
    lease_ms: u64,
    startup_ms: u64,
) -> io::Result<()> {
    if agent_pid == std::process::id()
        || !(1000..=60_000).contains(&lease_ms)
        || !(1..=60_000).contains(&startup_ms)
    {
        return Err(invalid());
    }
    let origin = Instant::now();
    let agent = VmWatch::open(agent_pid, agent_identity)?;
    let mut owner = Session::new(ids, capabilities)?;
    owner.set_host(host)?;
    owner.advertise_remote_lease(lease_ms)?;
    let (input, output) = sub_guardian::open()?;
    let (result, reason) = match select(
        pin!(agent.wait()),
        pin!(serve(
            &mut owner,
            &agent,
            agent_identity,
            input,
            output,
            lease_ms,
            startup_ms,
            origin
        )),
    )
    .await
    {
        Either::Left((result, _)) => (result, Termination::OwnerDown),
        Either::Right((result, _)) => (result, Termination::Cancelled),
    };
    finish_owner(&mut owner, reason).await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::poll_fn,
        pin::Pin,
        task::{Context, Poll},
    };
    #[derive(Default)]
    struct Capture(Vec<Bytes>);
    impl Sink<Bytes> for Capture {
        type Error = io::Error;
        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(mut self: Pin<&mut Self>, bytes: Bytes) -> io::Result<()> {
            self.0.push(bytes);
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    fn session(ttl: u64) -> io::Result<Session> {
        let mut owner = Session::new(
            ["01".repeat(16), "02".repeat(16), "03".repeat(16)],
            capabilities,
        )?;
        owner.set_host("remote.test".into())?;
        owner.advertise_remote_lease(ttl)?;
        Ok(owner)
    }
    fn ping(
        owner: &Session,
        request: u64,
        sequence: u64,
        challenge_nonce: [u8; 32],
    ) -> io::Result<Frame> {
        Frame::decode(Frame::encode_context(
            PING,
            request,
            owner.epoch,
            owner.subject(),
            &encode_json(&json!({"challenge_seq":sequence,"nonce":hex(&challenge_nonce)}))?,
            &[1; 48],
        )?)
    }

    #[test]
    fn protected_first_proof_and_duplicate_receipt_bypass_pending_start_and_unacked_event()
    -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(async {
                for ttl in [1000, 5000, 60_000] {
                    let mut owner = session(ttl)?;
                    assert_eq!(owner.capabilities()["remote_lease_ms"], ttl);
                    assert_eq!(
                        owner.capabilities()["remote_challenge_cadence_ms"],
                        1000_u64.min(ttl / 3)
                    );
                    assert_eq!(owner.capabilities()["vm_death_watch"], false);
                    let mut attachment = owner.attach(
                        1,
                        futures_util::stream::pending::<io::Result<Bytes>>(),
                        Capture::default(),
                        1,
                    )?;
                    let start =
                        Frame::encode_context(START, 1, 1, owner.subject(), b"{}", &[1; 48])?;
                    attachment.pending_start = Some(Frame::decode(start)?);
                    attachment.event_pending = Some(77);
                    attachment.tx.push(
                        sub_guardian::control::packet(
                            EVENT,
                            0,
                            1,
                            owner.subject(),
                            json!({"event_seq":77}),
                        )?,
                        None,
                    )?;
                    let origin = Instant::now();
                    let mut lease = Lease::new(ttl, 100_000).map_err(|_| invalid())?;
                    assert!(!lease.live(elapsed(origin)?));
                    challenge(&owner, &mut attachment, &mut lease, origin)?;
                    let proof = lease.pending().ok_or_else(invalid)?;
                    poll_fn(|cx| attachment.tx.poll(cx, &mut attachment.out)).await?;
                    let first = Frame::decode(attachment.out.0.remove(0))?;
                    assert_eq!((first.kind, first.request), (CHALLENGE, 0));
                    assert_eq!(first.value()?["challenge_seq"], 1);
                    assert_eq!(attachment.event_pending, Some(77));
                    assert!(attachment.pending_start.is_some());
                    let first_echo = ping(&owner, 2, 1, proof.nonce)?;
                    echo(&mut owner, &mut attachment, &first_echo, &mut lease, origin)?;
                    let established = lease.end().ok_or_else(invalid)?;
                    assert!(lease.live(elapsed(origin)?));
                    poll_fn(|cx| attachment.tx.poll(cx, &mut attachment.out)).await?;
                    let response = Frame::decode(attachment.out.0.remove(0))?;
                    assert_eq!((response.kind, response.request), (PONG, 2));
                    let duplicate = ping(&owner, 3, 1, proof.nonce)?;
                    echo(&mut owner, &mut attachment, &duplicate, &mut lease, origin)?;
                    assert_eq!(lease.end(), Some(established));
                    assert_eq!(attachment.event_pending, Some(77));
                    assert!(attachment.pending_start.is_some());
                    // Ordinary EVENT remains queued throughout the proof and its
                    // duplicate; neither receipt replaces the original START.
                    poll_fn(|cx| attachment.tx.poll(cx, &mut attachment.out)).await?;
                    assert_eq!(Frame::decode(attachment.out.0.remove(0))?.kind, PONG);
                    poll_fn(|cx| attachment.tx.poll(cx, &mut attachment.out)).await?;
                    assert_eq!(Frame::decode(attachment.out.0.remove(0))?.kind, EVENT);
                }
                Ok(())
            })
    }

    #[test]
    fn proof_parser_rejects_extra_fields_wrong_nonce_and_wrong_subject_without_authority()
    -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(async {
                let mut owner = session(5000)?;
                let mut attachment = owner.attach(
                    1,
                    futures_util::stream::pending::<io::Result<Bytes>>(),
                    Capture::default(),
                    1,
                )?;
                let origin = Instant::now();
                let mut lease = Lease::new(5000, 10_000).map_err(|_| invalid())?;
                challenge(&owner, &mut attachment, &mut lease, origin)?;
                let proof = lease.pending().unwrap();
                let mut wrong_nonce = proof.nonce;
                wrong_nonce[0] ^= 1;
                let wrong = ping(&owner, 2, 1, wrong_nonce)?;
                echo(&mut owner, &mut attachment, &wrong, &mut lease, origin)?;
                assert!(!lease.live(elapsed(origin)?));
                assert_eq!(lease.pending(), Some(proof));
                let extra = Frame::decode(Frame::encode_context(
                    PING,
                    3,
                    1,
                    owner.subject(),
                    &encode_json(
                        &json!({"challenge_seq":1,"nonce":hex(&proof.nonce),"extra":true}),
                    )?,
                    &[1; 48],
                )?)?;
                echo(&mut owner, &mut attachment, &extra, &mut lease, origin)?;
                assert!(!lease.live(elapsed(origin)?));
                assert_eq!(lease.pending(), Some(proof));
                let mut subject = owner.subject();
                subject.incarnation = [4; 16];
                let wrong_subject = Frame::decode(Frame::encode_context(
                    PING,
                    4,
                    1,
                    subject,
                    &encode_json(&json!({"challenge_seq":1,"nonce":hex(&proof.nonce)}))?,
                    &[1; 48],
                )?)?;
                assert!(
                    echo(
                        &mut owner,
                        &mut attachment,
                        &wrong_subject,
                        &mut lease,
                        origin
                    )
                    .is_err()
                );
                assert_eq!(attachment.last, 3);
                assert!(!lease.live(elapsed(origin)?));
                Ok(())
            })
    }
}
