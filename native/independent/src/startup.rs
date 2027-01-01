use crate::bootstrap::{NEGATIVE_TTL, Reservation, SealOutcome};
use crate::session::*;
use bytes::Bytes;
use futures_util::{
    Sink, SinkExt, Stream,
    future::{Either, select},
};
use serde_json::{Value, json};
use std::{
    io,
    ops::{AsyncFnOnce, Deref, DerefMut},
    pin::pin,
    time::Duration,
};
use sub_core::{
    lifecycle::CleanupState,
    owner::{Acquisition, Termination},
};
#[cfg(target_os = "linux")]
pub use sub_custody::linux::vm_identity;
use sub_custody::scopes;
#[cfg(windows)]
pub use sub_custody::windows::vm_identity;
use sub_wire::{
    spec::{Spec, Start},
    *,
};
use tokio::time::Instant;

const ACQUISITION_LIMIT: Duration = Duration::from_secs(5);
const SETTLEMENT_RETRY: Duration = Duration::from_millis(25);

#[derive(Clone, Copy)]
enum Settlement {
    NeverStarted,
    Settled,
}

pub fn capabilities() -> Value {
    independent_capabilities(false)
}

fn independent_capabilities(remote: bool) -> Value {
    let transport = if remote {
        "agent_tls"
    } else if cfg!(windows) {
        "local_pipe"
    } else {
        "local_socket"
    };
    json!({"platform":std::env::consts::OS,"arch":std::env::consts::ARCH,
        "protocol":[3,0],"transport":transport,"supported":true,"bootstrap_max_bytes":4096,
        "mode":if remote {"remote_independent"} else {"local_independent"},"control_transport":transport,
        "data_transport":if cfg!(feature="managed") {transport} else {"none"},
        "separate_data_lane":cfg!(feature="managed"),"lifetime_kind":"independent_retention_or_lease",
        "limits":{"control_packet_bytes":262144,"data_packet_bytes":65688,"metadata_bytes":4096,
            "control_request_slots":3,"data_request_slots":1,"control_outbox_bytes":524288,
            "data_outbox_bytes":524288,"protected_bytes":16384,"protected_frames":4},
        "vm_death_watch":false,
        "containment_available":scopes(),
        "pipe_binary":cfg!(feature="managed"),"independent_stderr":cfg!(feature="managed"),"stdin_half_close":cfg!(feature="managed"),
        "native_product":"subd_ind","native_version":env!("CARGO_PKG_VERSION"),"native_variant":if cfg!(feature="managed") {"full"} else {"lean"},
        "terminal":"none","terminal_resize":false,"recoverable":true,
        "interrupt_modes":if cfg!(windows) { vec![] } else { vec!["sigint"] },"terminate_modes":if cfg!(windows) { vec![] } else { vec!["sigterm"] },"resource_limits":[],"credentials":["current"],
 "limitations":[if remote {"trusted_agent_relay"} else {"private_local_independent"},"trusted_principal","ram_only"]})
}

fn independent_policy(spec: &Spec, mut offered: Value) -> bool {
    offered["containment_actual"] = spec.containment.as_str().into();
    (cfg!(feature = "managed")
        || (spec.stdin == sub_wire::spec::Stdin::Closed
            && spec.stdout == sub_wire::spec::Stdout::Discard
            && spec.stderr == sub_wire::spec::Route::Discard))
        && spec.terminal.is_none()
        && spec.deadline_ms.is_none_or(|ms| ms <= 86_400_000)
        && spec.retention_ms <= 60_000
        && spec.required_capabilities.iter().all(|(key, want)| {
            offered.get(key).is_some_and(|got| {
                got == want || got.as_array().is_some_and(|items| items.contains(want))
            })
        })
}

type Published = (Box<Reservation>, io::Result<bool>);
type Publication = tokio::task::JoinHandle<Published>;

struct Owner {
    work: Session,
    claim_id: Option<String>,
    lease_at: Option<Instant>,
    lease_expired: bool,
    renewal: Option<(u64, Value)>,
    #[cfg(test)]
    fenced_flush: Option<Duration>,
    publishing: Option<Publication>,
    settlement_reply: Option<Bytes>,
    settlement: Option<(Settlement, Instant)>,
    // Drop the lifetime guard last, after all handles and retained data.
    reservation: Option<Box<Reservation>>,
}
impl Deref for Owner {
    type Target = Session;
    fn deref(&self) -> &Session {
        &self.work
    }
}
impl DerefMut for Owner {
    fn deref_mut(&mut self) -> &mut Session {
        &mut self.work
    }
}
impl Owner {
    fn new(ids: [String; 3], principal: &str) -> io::Result<Self> {
        // Only local reservations use the reserved "local" principal. The
        // controller of an agent reservation sees TLS on both managed lanes.
        let capabilities: fn() -> Value = if principal == "local" {
            capabilities
        } else {
            || independent_capabilities(true)
        };
        Ok(Self {
            work: Session::new(ids, capabilities)?,
            claim_id: None,
            lease_at: None,
            lease_expired: false,
            renewal: None,
            publishing: None,
            settlement_reply: None,
            settlement: None,
            reservation: None,
            #[cfg(test)]
            fenced_flush: None,
        })
    }
    fn independent(reservation: Reservation) -> io::Result<Self> {
        let ids = reservation.anchor().ids.clone();
        let host = reservation.anchor().host.clone();
        let directory = reservation.data_directory().to_path_buf();
        let mut owner = Self::new(ids, &reservation.anchor().principal)?;
        owner.reservation = Some(Box::new(reservation));
        owner.work.set_host(host)?;
        owner.work.set_runtime_root(directory)?;
        Ok(owner)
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
        self.expire_at(self.claim_at().ok_or_else(invalid)?)
    }
    fn expire_at(&mut self, at: Instant) -> io::Result<()> {
        let anchor = self.reservation.as_ref().ok_or_else(invalid)?.anchor();
        self.intent = Some((
            anchor.operation.clone().try_into()?,
            anchor.digest.clone().try_into()?,
        ));
        self.policy.abandon();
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
        self.queue_settlement()
    }
    // One job owns the lifetime guard. Keep the handle in Owner across
    // cancellation of the step future by a new authenticated attachment.
    fn queue_settlement(&mut self) -> io::Result<()> {
        let mut reservation = self.reservation.take().ok_or_else(invalid)?;
        let (kind, _) = self.settlement.ok_or_else(invalid)?;
        self.publishing = Some(tokio::task::spawn_blocking(move || {
            let result = match kind {
                Settlement::NeverStarted => reservation.never_started(),
                Settlement::Settled => reservation.settled(),
            };
            (reservation, result)
        }));
        Ok(())
    }
    async fn publication(&mut self) -> io::Result<()> {
        let Some(job) = &mut self.publishing else {
            return Ok(());
        };
        let joined = job.await;
        self.finish_publication(joined)
    }
    fn finish_publication(
        &mut self,
        joined: Result<Published, tokio::task::JoinError>,
    ) -> io::Result<()> {
        self.publishing = None;
        let (reservation, result) = joined.map_err(io::Error::other)?;
        self.reservation = Some(reservation);
        let (kind, _) = self.settlement.ok_or_else(invalid)?;
        self.settlement = if result? {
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
        self.policy.abandon();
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
            if self.acquired.is_none() {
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
        let epoch = self.epoch.checked_add(1).ok_or_else(invalid)?;
        self.work.attach(epoch, input, out, first_request)
    }
    fn admits(&self, start: &Start) -> bool {
        self.reservation.as_ref().is_none_or(|reservation| {
            let anchor = reservation.anchor();
            anchor.operation == start.op_id.as_str()
                && anchor.digest == start.spec_digest.as_str()
                && anchor.bytes == start.spec.output_bytes
                && start.spec.lease_ms == anchor.lease_ms
                && start.spec.detach_policy.as_deref()
                    == Some(if anchor.lease_ms.is_some() {
                        "terminate_on_lease_expiry"
                    } else {
                        "retain"
                    })
                && independent_policy(&start.spec, self.profile_capabilities())
                && scopes().contains(&start.spec.containment.as_str())
        })
    }
    async fn register(&mut self, start: Start) -> io::Result<bool> {
        if self.publishing.is_some() || self.policy.sealed() {
            return Ok(false);
        }
        if !self.admits(&start) {
            return Err(invalid());
        }
        if let Some(mut reservation) = self.reservation.take() {
            let scope = start.spec.containment;
            let claim = reservation.claim_at().ok_or_else(invalid)?;
            let (reservation, result) = tokio::task::spawn_blocking(move || {
                let result = reservation.seal(scope.as_str());
                (reservation, result)
            })
            .await
            .map_err(io::Error::other)?;
            self.reservation = Some(reservation);
            match result? {
                SealOutcome::Sealed if Instant::now() >= claim => {
                    // The sync crossed the claim deadline. No root was acquired.
                    self.expire_at(claim)?;
                    return Ok(false);
                }
                SealOutcome::Sealed => {}
                SealOutcome::Busy => return Ok(false),
                SealOutcome::ClaimExpired => {
                    self.expire_claim()?;
                    return Ok(false);
                }
            }
            self.acquisition_at = Some(Instant::now() + ACQUISITION_LIMIT);
        }
        let ttl = start.spec.lease_ms;
        let registered = self.work.register(start);
        if registered {
            if ttl.is_some() {
                self.work.lease_state = "active";
            }
            self.lease_at = ttl.map(|ms| Instant::now() + Duration::from_millis(ms));
        }
        Ok(registered)
    }
    fn expire_lease(&mut self, now: Instant) {
        if self.lease_at.is_some_and(|t| t <= now) {
            self.lease_at = None;
            self.lease_expired = true;
            self.work.lease_state = "expired";
            if self.final_result.is_none() {
                self.stop(Termination::OwnerDown);
            }
        }
    }

    fn renew(&mut self, f: &Frame, now: Instant) -> io::Result<Bytes> {
        let rejected = || f.reply_error("stale_attachment", "renew", "lease_or_sequence");
        let Some(ms) = self.reservation.as_ref().and_then(|r| r.anchor().lease_ms) else {
            return rejected();
        };
        if self.lease_at.is_none()
            || self.final_result.is_some()
            || self.cleanup.is_some()
            || self.grace.is_some()
        {
            return rejected();
        }
        let v = f.value()?;
        let Some(seq) = v["renewal_seq"]
            .as_str()
            .and_then(|s| s.parse::<u64>().ok())
        else {
            return rejected();
        };
        if seq == u64::MAX
            || v != &json!({"renew":true,"renewal_seq":seq.to_string(),"session_id":self.session.as_str()})
        {
            return rejected();
        }
        if let Some((last, value)) = &self.renewal
            && *last == seq
        {
            return f.respond(PONG, self.epoch, value.clone());
        }
        if self.renewal.as_ref().map_or(0, |r| r.0).checked_add(1) != Some(seq) {
            return rejected();
        }
        let result =
            json!({"renewal_seq":seq.to_string(),"lease_state":"active","remaining_ms":ms});
        self.lease_at = Some(now + Duration::from_millis(ms));
        self.renewal = Some((seq, result.clone()));
        f.respond(PONG, self.epoch, result)
    }

    async fn acquire(&mut self) -> io::Result<()> {
        self.acquire_with(prepare_interaction).await
    }
    async fn acquire_with(
        &mut self,
        prepare: impl AsyncFnOnce(&Spec) -> io::Result<Prepared>,
    ) -> io::Result<()> {
        if self.policy.acquisition() != Acquisition::Admitted
            || self.reservation.as_ref().is_some_and(|r| !r.is_sealed())
        {
            return Err(invalid());
        }
        let result = self.work.acquire_with(prepare, || Ok(())).await;
        if result.is_err() && self.reservation.is_some() {
            // A recorded acquisition failure is a normal START outcome; a
            // failed reservation transition is fatal, not a peer disconnect.
            self.independent_acquisition_failed()?;
            return Ok(());
        }
        result
    }
}
async fn dispatch<I, O>(
    owner: &mut Owner,
    attachment: &mut Attachment<I, O>,
    f: &Frame,
) -> Result<Option<()>, DriveError> {
    let now = Instant::now();
    owner.expire_lease(now);
    // A final snapshot can precede its durable phase transition. Fence
    // just the operator's correlated reply, without blocking the owner.
    if f.kind == PING
        && owner.settlement.is_some()
        && f.value()? == &json!({"await_settlement":true})
    {
        owner.check_order(attachment, f).map_err(DriveError::Peer)?;
        if owner.settlement_reply.is_some() {
            return Err(DriveError::Peer(invalid()));
        }
        attachment.last = f.request;
        owner.settlement_reply = Some(f.respond(PONG, owner.epoch, f.value()?.clone())?);
        return Ok(None);
    }
    let renew = f.kind == PING && f.value()?.get("renew").is_some();
    if renew
        || (owner.lease_expired && matches!(f.kind, WRITE | START | INTERRUPT | CLOSE_STDIN))
        || (f.kind == START
            && (owner.publishing.is_some() || (owner.epoch > 1 && owner.reservation.is_some())))
    {
        owner.check_order(attachment, f).map_err(DriveError::Peer)?;
        attachment.last = f.request;
        let reply = if renew {
            owner.renew(f, now)?
        } else {
            f.reply_error("stale_attachment", "request", "authority_expired")?
        };
        if renew {
            attachment.tx.protected(reply)?;
        } else {
            attachment.tx.push(reply, None)?;
        }
        return Ok(None);
    }
    let unstarted = owner.acquired.is_none() && owner.failure.is_none();
    if let Some(start) = crate::session::dispatch(&mut owner.work, attachment, f)? {
        let response = if !owner.admits(&start) {
            f.reply_error("invalid_spec", "start", "admission_binding")?
        } else if owner.register(start).await? {
            return Ok(Some(()));
        } else if owner.policy.sealed() {
            start_reply(owner, f)?
        } else {
            // No seal, no accepted operation, no workload effect.
            // A matching retry is allowed only under the same claim.
            f.respond(
                REPLY,
                owner.epoch,
                json!({"status":"error","error":{"code":"busy","stage":"start",
                            "retry":"safe","detail":{"reason":"admission_busy_unaccepted"}}}),
            )?
        };
        attachment.tx.push(response, None)?;
    } else if unstarted && owner.failure.is_some() && owner.reservation.is_some() {
        owner.expires = Some(Instant::now() + NEGATIVE_TTL);
        if owner.policy.acquisition().negative() {
            owner.begin_settlement(Settlement::NeverStarted)?;
        }
    }
    Ok(None)
}
async fn step<I, O>(
    owner: &mut Owner,
    attachment: Option<&mut Attachment<I, O>>,
) -> Result<Step, DriveError>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
    O: Sink<Bytes, Error = io::Error> + Unpin,
{
    let was_final = owner.final_result.is_some();
    owner.finalize();
    let cleanup_state = owner.cleanup_state();
    if let Some(reservation) = &owner.reservation
        && cleanup_state != CleanupState::Pending
    {
        if cleanup_state == CleanupState::Confirmed && owner.final_result.is_some() {
            if reservation.is_sealed() && owner.settlement.is_none() {
                owner.begin_settlement(Settlement::Settled)?;
            }
        } else if owner.expires.is_none() && owner.interaction_facts.drained {
            owner.expires = Some(Instant::now() + NEGATIVE_TTL);
        }
    }
    // A pending transition is not a reason to keep the owner beyond its
    // deadline, even when a peer has a held command or an event to deliver.
    if owner.expires.is_some_and(|at| Instant::now() >= at) {
        return Ok(Step::Expired);
    }
    if attachment.is_none() && !was_final && owner.final_result.is_some() {
        return Ok(Step::Progress);
    }

    // Never detach the lifetime guard when the peer race cancels this turn.
    if let Some(job) = owner.publishing.as_mut() {
        let joined =
            match select(job, pin!(crate::session::step(&mut owner.work, attachment))).await {
                Either::Left((joined, _)) => joined,
                Either::Right((result, _)) => return result,
            };
        owner.finish_publication(joined)?;
        return Ok(Step::Progress);
    }
    if owner.settlement.is_none()
        && let Some(reply) = owner.settlement_reply.take()
        && let Some(peer) = attachment
    {
        peer.tx.protected(reply)?;
        return Ok(Step::Progress);
    }
    let claim = owner.claim_at();
    let acquisition = owner.acquisition_at;
    let settlement = owner.settlement.map(|(_, at)| at);
    let deadline = [claim, acquisition, settlement, owner.lease_at]
        .into_iter()
        .flatten()
        .min();
    if let Some(at) = deadline {
        if Instant::now() < at {
            match select(
                pin!(timer(deadline)),
                pin!(crate::session::step(&mut owner.work, attachment)),
            )
            .await
            {
                Either::Left(_) => {}
                Either::Right((result, _)) => return result,
            }
        }
        // Apply the due transition before reporting progress. A new peer
        // cannot slip between timer readiness and the admission fence.
        if deadline == owner.lease_at {
            owner.expire_lease(Instant::now());
        } else if deadline == claim {
            owner.expire_claim()?
        } else if deadline == acquisition {
            owner.independent_acquisition_failed()?
        } else {
            owner.queue_settlement()?
        }
        Ok(Step::Progress)
    } else {
        crate::session::step(&mut owner.work, attachment).await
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
    listener.begin_retirement();
    finish_owner(&mut owner, Termination::SpawnError).await;
    listener.retire().await?;
    drop(listener);
    match (result, owner.publication().await) {
        (Err(primary), Err(cleanup)) => {
            return Err(io::Error::new(
                primary.kind(),
                format!("{primary}; publication failed: {cleanup}"),
            ));
        }
        (Err(e), _) | (_, Err(e)) => return Err(e),
        _ => {}
    }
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
    let mut inspection = None;
    loop {
        let (input, mut out, claim) = {
            let previous = inspection.take();
            let mut incoming = pin!(async {
                if let Some(send) = previous {
                    let _ = tokio::time::timeout(Duration::from_secs(1), send).await;
                }
                listener.authenticated(authority).await
            });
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
                                match dispatch(owner, a, &f).await {
                                    Ok(Some(())) => {
                                        // Accepted acquisition belongs to the owner. A
                                        // peer loss here affects its receipt, not launch.
                                        match owner.work.begin_data(a, &f) {
                                            Ok(true) => Ok(Step::Progress),
                                            Ok(false) => {
                                                owner.acquire().await?;
                                                publish_start(owner, a, &f)
                                                    .map(|()| Step::Progress)
                                                    .map_err(DriveError::from)
                                            }
                                            Err(_) => {
                                                owner.abort();
                                                owner.independent_acquisition_failed()?;
                                                publish_start(owner, a, &f)
                                                    .map(|()| Step::Progress)
                                                    .map_err(DriveError::from)
                                            }
                                        }
                                    }
                                    Ok(None) => Ok(Step::Progress),
                                    Err(error) => Err(error),
                                }
                            }
                            Ok(Step::Acquire(f)) => {
                                let a = current.as_mut().ok_or_else(invalid)?;
                                a.pending_start = None;
                                if let Some(stop) = a.queued(owner).await? {
                                    owner.abort();
                                    owner.policy.request(if stop.kind == KILL {
                                        sub_core::owner::Control::Kill
                                    } else {
                                        sub_core::owner::Control::Cancel
                                    });
                                    owner.independent_acquisition_failed()?;
                                    a.tx.push(start_reply(owner, &f)?, None)?;
                                    a.tx.protected(sub_wire::interaction::reply(
                                        &stop,
                                        owner.snapshot(),
                                    )?)?;
                                } else {
                                    owner.acquire().await?;
                                    publish_start(owner, a, &f)?;
                                }
                                Ok(Step::Progress)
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
                            Ok(Step::Command(_) | Step::Acquire(_)) => return Err(invalid()),
                        }
                    }
                }
            }
        };
        // An authenticated peer needs explicit takeover permission to displace
        // a live writer. Check epoch exhaustion before revoking anyone.
        owner.expire_lease(Instant::now());
        if claim.mode == "inspect" {
            let packet=authority.inspection(&claim,json!({"attachment_epoch":(owner.epoch>0).then(||owner.epoch.to_string()),"attach_id":owner.claim_id,"state_summary":owner.snapshot(),"lease_expired":owner.lease_expired}))?;
            inspection = Some(async move {
                let _input = input;
                out.send(packet).await
            });
            continue;
        }
        if owner.epoch == u64::MAX || !claim.accepts(owner.epoch, owner.claim_id.as_deref()) {
            continue;
        }
        if let Some(old) = current.take() {
            #[cfg(test)]
            if old.epoch == 1 {
                owner.fenced_flush = old.tx.stalled_since.map(|start| start.elapsed());
            }
            owner.retire_attachment(old.epoch);
        }
        owner.settlement_reply = None;
        owner.claim_id = claim.attach_id;
        owner.renewal = None;
        let mut a = owner.attach(input, out, 2)?;
        a.tx.push(
            claim.auth.respond(
                ATTACHED,
                owner.epoch,
                json!({
                    "attachment_epoch":owner.epoch.to_string(),"attach_id":owner.claim_id,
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

#[cfg(all(test, feature = "managed"))]
mod tests;
