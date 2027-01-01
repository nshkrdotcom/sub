//! Product composition: the custody owner and optional managed engine have
//! separate ownership. The product connects typed facts/effects and receipts.
#[cfg(feature = "managed")]
use crate::data_lane::{DataLane, Progress as DataProgress};
use bytes::Bytes;
use futures_util::future::{Either, select};
use futures_util::{Sink, Stream};
use serde_json::{Value, json};
use std::pin::pin;
use std::task::Poll;
use std::{
    fs::File,
    io,
    ops::{AsyncFnOnce, Deref, DerefMut},
};
use sub_core::{
    interaction::{InteractionFacts, ResourceFacts},
    owner::Termination,
};
use sub_custody::PreparedChildIo;
use sub_custody::bootstrap::{BootstrapWriter, Delivery as BootstrapDelivery};
use sub_guardian::workload::{self as custody, CustodyOwner};
pub use sub_guardian::workload::{
    Attachment, CLEANUP_LIMIT, DriveError, Step, cancellation, timer,
};
#[cfg(feature = "managed")]
use sub_interaction::{Pipes, Progress, Resources};
#[cfg(feature = "managed")]
use sub_wire::interaction::Request;
use sub_wire::{
    interaction::{self as wire},
    spec::{Spec, Start},
    *,
};

#[cfg(all(windows, feature = "managed"))]
mod platform;

pub struct Prepared {
    pub child: [File; 3],
    #[cfg(feature = "managed")]
    pub engine: Option<Resources>,
}
pub async fn prepare_interaction(spec: &Spec) -> io::Result<Prepared> {
    if spec.terminal.is_some() {
        return Err(io::ErrorKind::Unsupported.into());
    }
    let selected = spec.stdin == spec::Stdin::Pipe
        || spec.stdout == spec::Stdout::Capture
        || spec.stderr == spec::Route::Capture;
    if !selected {
        if spec.output_bytes != 0 {
            return Err(invalid());
        }
        return Ok(Prepared {
            child: PreparedChildIo::null()?.stdio,
            #[cfg(feature = "managed")]
            engine: None,
        });
    }
    #[cfg(not(feature = "managed"))]
    {
        Err(io::ErrorKind::Unsupported.into())
    }
    #[cfg(feature = "managed")]
    {
        let config = sub_interaction::Config {
            input: spec.stdin == spec::Stdin::Pipe,
            stdout: spec.stdout == spec::Stdout::Capture,
            stderr: match spec.stderr {
                spec::Route::Capture => sub_interaction::Output::Capture,
                spec::Route::Merge => sub_interaction::Output::Merge,
                spec::Route::Discard => sub_interaction::Output::Discard,
            },
            output_bytes: usize::try_from(spec.output_bytes).map_err(|_| invalid())?,
            overflow: match spec.overflow.as_str() {
                "block" => sub_core::retention::Overflow::Block,
                "drop_oldest" => sub_core::retention::Overflow::DropOldest,
                "terminate" => sub_core::retention::Overflow::Terminate,
                _ => return Err(invalid()),
            },
            drain_timeout: std::time::Duration::from_millis(spec.drain_timeout_ms),
        };
        #[cfg(target_os = "linux")]
        let prepared = sub_interaction::prepare(config).await?;
        #[cfg(windows)]
        let prepared = platform::prepare(config)?;
        Ok(Prepared {
            child: prepared.child,
            engine: Some(prepared.resources),
        })
    }
}

pub struct Session {
    custody: CustodyOwner,
    bootstrap: Option<BootstrapWriter>,
    pending_launch: Option<Frame>,
    host: String,
    runtime_root: Option<std::path::PathBuf>,
    #[cfg(feature = "managed")]
    data: Option<DataLane>,
    #[cfg(feature = "managed")]
    engine: Option<Resources>,
}
impl Deref for Session {
    type Target = CustodyOwner;
    fn deref(&self) -> &CustodyOwner {
        &self.custody
    }
}
impl DerefMut for Session {
    fn deref_mut(&mut self) -> &mut CustodyOwner {
        &mut self.custody
    }
}
impl Session {
    pub fn new(ids: [String; 3], capabilities: fn() -> Value) -> io::Result<Self> {
        Ok(Self {
            custody: CustodyOwner::new(ids, capabilities)?,
            bootstrap: None,
            pending_launch: None,
            host: "local".into(),
            runtime_root: None,
            #[cfg(feature = "managed")]
            data: None,
            #[cfg(feature = "managed")]
            engine: None,
        })
    }
    pub fn set_runtime_root(&mut self, path: std::path::PathBuf) -> io::Result<()> {
        if self.policy.sealed() || self.runtime_root.is_some() || !path.is_absolute() {
            return Err(invalid());
        }
        self.runtime_root = Some(path);
        Ok(())
    }
    pub fn host(&self) -> &str {
        &self.host
    }
    pub fn set_host(&mut self, host: String) -> io::Result<()> {
        if self.policy.sealed() || host.is_empty() || host.len() > 255 {
            return Err(invalid());
        }
        self.host = host;
        Ok(())
    }
    pub fn begin_data<I, O>(
        &mut self,
        attachment: &mut Attachment<I, O>,
        frame: &Frame,
    ) -> io::Result<bool> {
        let selected = self.admitted_spec.as_ref().is_some_and(|spec| {
            spec.stdin == spec::Stdin::Pipe
                || spec.stdout == spec::Stdout::Capture
                || spec.stderr == spec::Route::Capture
        });
        if !selected {
            return Ok(false);
        }
        #[cfg(not(feature = "managed"))]
        {
            let _ = (attachment, frame);
            Err(io::ErrorKind::Unsupported.into())
        }
        #[cfg(feature = "managed")]
        {
            if self.pending_launch.is_some() || attachment.pending_start.is_some() {
                return Err(invalid());
            }
            let end = self
                .acquisition_at
                .unwrap_or(tokio::time::Instant::now() + std::time::Duration::from_secs(10));
            self.acquisition_at = Some(end);
            if self.data.is_none() {
                let root = self
                    .runtime_root
                    .clone()
                    .or_else(|| std::env::var_os("SUB_RUNTIME_DIR").map(std::path::PathBuf::from));
                self.data = Some(DataLane::new(self.subject(), &self.host, root.as_deref())?);
            }
            let epoch = self.epoch;
            let offer = self.data.as_mut().unwrap().offer(epoch, end)?;
            attachment
                .tx
                .push(frame.respond(DATA_OFFER, self.epoch, offer)?, None)?;
            let correlation = frame.respond(START, frame.epoch, json!({}))?;
            self.pending_launch = Some(Frame::decode(correlation.clone())?);
            attachment.pending_start = Some(Frame::decode(correlation)?);
            Ok(true)
        }
    }
    pub fn select_direct_profile(&mut self) -> bool {
        if !cfg!(feature = "managed")
            && self.admitted_spec.as_ref().is_some_and(|spec| {
                spec.stdin == spec::Stdin::Pipe
                    || spec.stdout == spec::Stdout::Capture
                    || spec.stderr == spec::Route::Capture
            })
        {
            return false;
        }
        self.custody.select_direct_profile()
    }
    #[cfg(feature = "managed")]
    pub fn interaction(&self) -> Option<&Resources> {
        self.engine.as_ref()
    }
    #[cfg(feature = "managed")]
    pub fn interaction_mut(&mut self) -> Option<&mut Resources> {
        self.engine.as_mut()
    }
    #[cfg(feature = "managed")]
    pub fn pipes(&self) -> Option<&Pipes> {
        self.engine.as_ref().and_then(Resources::managed)
    }
    #[cfg(feature = "managed")]
    pub fn pipes_mut(&mut self) -> Option<&mut Pipes> {
        self.engine.as_mut().and_then(Resources::managed_mut)
    }
    fn synchronize(&mut self) -> io::Result<()> {
        let resources = ResourceFacts::default();
        #[cfg(feature = "managed")]
        let resources = {
            let mut resources = resources;
            if let Some(engine) = &self.engine {
                let (readers, writers, scratch, drain) = engine.resource_counts();
                resources.engines = 1;
                resources.retention_engines = usize::from(engine.managed().is_some());
                resources.readers = readers;
                resources.writers = writers;
                resources.scratch_bytes = scratch;
                resources.drain_timers = usize::from(drain);
            }
            if let Some(data) = &self.data {
                let (live, retiring, candidates) = data.resource_counts();
                resources.data_listeners = 1;
                resources.data_live = live;
                resources.data_retiring = retiring;
                resources.data_candidates = candidates;
            }
            resources
        };
        self.custody.interaction_resources = resources;
        if self.custody.bootstrap_stop
            && let Some(writer) = &mut self.bootstrap
        {
            writer.cancel();
        }
        if let (Some(writer), Some(info)) = (&self.bootstrap, &mut self.custody.bootstrap_info) {
            info.2 = writer.written();
            info.3 = writer.outcome();
        }
        let effects = std::mem::take(&mut self.custody.interaction_effects);
        #[cfg(feature = "managed")]
        if let Some(engine) = &mut self.engine {
            if effects.cancel_input {
                engine.prepare_cancel();
            }
            if let Some(cancelled) = effects.drain {
                engine.begin_drain(cancelled);
            }
            self.custody.interaction_facts = engine.facts();
            return Ok(());
        }
        let _ = effects;
        if self.custody.interaction_facts.selected {
            return Ok(());
        }
        let close_requested = self.custody.interaction_facts.close_requested;
        self.custody.interaction_facts = InteractionFacts {
            close_requested,
            ..InteractionFacts::default()
        };
        Ok(())
    }
    pub async fn acquire(&mut self) -> io::Result<()> {
        self.acquire_with(prepare_interaction, || Ok(())).await
    }
    pub async fn acquire_with(
        &mut self,
        prepare: impl AsyncFnOnce(&Spec) -> io::Result<Prepared>,
        before_launch: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        #[cfg(feature = "managed")]
        let engine = &mut self.engine;
        let result = self
            .custody
            .acquire_with(
                async |spec| {
                    let prepared = prepare(spec).await?;
                    #[cfg(feature = "managed")]
                    {
                        *engine = prepared.engine;
                    }
                    Ok(PreparedChildIo {
                        stdio: prepared.child,
                        bootstrap: None,
                    })
                },
                before_launch,
                &mut self.bootstrap,
            )
            .await;
        #[cfg(feature = "managed")]
        if self.custody.acquired.is_none() {
            self.engine = None;
        }
        self.synchronize()?;
        result
    }
    pub fn retire_attachment(&mut self, epoch: u64) -> bool {
        let retired = self.custody.retire_attachment(epoch);
        #[cfg(feature = "managed")]
        if retired && let Some(data) = &mut self.data {
            data.retire_epoch(epoch);
        }
        #[cfg(feature = "managed")]
        if retired && let Some(engine) = &mut self.engine {
            engine.retire_attachment();
        }
        retired
    }
    pub fn stop(&mut self, reason: Termination) {
        self.custody.stop(reason);
        if self.custody.bootstrap_stop
            && let Some(writer) = &mut self.bootstrap
        {
            writer.cancel();
            if let Some(info) = &mut self.custody.bootstrap_info {
                info.2 = writer.written();
                info.3 = writer.outcome();
            }
        }
        // No receipts are introduced by stop; this effect application cannot
        // fail. The fallible physical-delivery path is owned by step below.
        let effects = std::mem::take(&mut self.custody.interaction_effects);
        #[cfg(feature = "managed")]
        if let Some(engine) = &mut self.engine {
            if effects.cancel_input {
                engine.prepare_cancel();
            }
            if let Some(cancelled) = effects.drain {
                engine.begin_drain(cancelled);
            }
            self.custody.interaction_facts = engine.facts();
        }
        let _ = effects;
    }
    pub fn finalize(&mut self) {
        #[cfg(feature = "managed")]
        if let Some(engine) = &self.engine {
            self.custody.interaction_facts = engine.facts();
        }
        self.custody.finalize();
    }
}

pub fn start_reply(owner: &Session, frame: &Frame) -> io::Result<Bytes> {
    custody::start_reply(owner, frame)
}
pub fn publish_start<I, O>(
    owner: &Session,
    attachment: &mut Attachment<I, O>,
    frame: &Frame,
) -> io::Result<()> {
    custody::publish_start(owner, attachment, frame)
}
enum ProductProgress {
    Bootstrap(BootstrapDelivery),
    #[cfg(feature = "managed")]
    Data(io::Result<DataProgress>),
    #[cfg(feature = "managed")]
    Interaction(io::Result<Progress>),
}
pub async fn step<I, O>(
    owner: &mut Session,
    attachment: Option<&mut Attachment<I, O>>,
) -> Result<Step, DriveError>
where
    I: Stream<Item = io::Result<Bytes>> + Unpin,
    O: Sink<Bytes, Error = io::Error> + Unpin,
{
    owner.synchronize()?;
    if owner.policy.acquisition().negative() {
        owner.pending_launch = None;
        #[cfg(feature = "managed")]
        if let Some(data) = &mut owner.data {
            data.retire_epoch(owner.custody.epoch);
        }
    }
    #[cfg(feature = "managed")]
    if owner.pending_launch.is_some() && owner.data.as_ref().is_some_and(DataLane::ready) {
        return Ok(Step::Acquire(owner.pending_launch.take().unwrap()));
    }
    let turn = {
        let bootstrap = &mut owner.bootstrap;
        #[cfg(feature = "managed")]
        let engine = &mut owner.engine;
        #[cfg(feature = "managed")]
        let data = &mut owner.data;
        let effect = std::future::poll_fn(|cx| {
            if let Some(writer) = bootstrap.as_mut()
                && writer.outcome() == BootstrapDelivery::Pending
                && let Poll::Ready(outcome) = writer.poll(cx)
            {
                return Poll::Ready(ProductProgress::Bootstrap(outcome));
            }
            if let Some(writer) = bootstrap.as_mut()
                && writer.retiring()
                && writer.poll_retired(cx).is_ready()
            {
                return Poll::Ready(ProductProgress::Bootstrap(writer.outcome()));
            }
            #[cfg(feature = "managed")]
            if let Some(data) = data.as_mut()
                && let Poll::Ready(progress) = data.poll(cx)
            {
                return Poll::Ready(ProductProgress::Data(progress));
            }
            #[cfg(feature = "managed")]
            if let Some(engine) = engine.as_mut()
                && let Poll::Ready(progress) = engine.poll(cx)
            {
                return Poll::Ready(ProductProgress::Interaction(progress));
            }
            Poll::Pending
        });
        match select(
            pin!(custody::step(&mut owner.custody, attachment)),
            pin!(effect),
        )
        .await
        {
            Either::Left((value, _)) => Either::Left(value),
            Either::Right((value, _)) => Either::Right(value),
        }
    };
    let result = match turn {
        Either::Left(value) => value,
        Either::Right(ProductProgress::Bootstrap(outcome)) => {
            owner.policy.changed();
            if matches!(outcome, BootstrapDelivery::Failed(_)) {
                owner.failure = Some(("bootstrap_failed", "acquired"));
                owner.stop(Termination::SpawnError);
            }
            Ok(Step::Progress)
        }
        #[cfg(feature = "managed")]
        Either::Right(ProductProgress::Data(progress)) => {
            match progress? {
                DataProgress::Ready => owner.policy.changed(),
                DataProgress::Command(frame) => dispatch_data(owner, &frame)?,
                DataProgress::Delivered(ticket) => owner
                    .engine
                    .as_mut()
                    .and_then(Resources::managed_mut)
                    .ok_or_else(invalid)?
                    .settle(ticket)?,
                DataProgress::Lost => {
                    if let Some(engine) = &mut owner.engine {
                        engine.retire_attachment();
                    }
                    if owner.pending_launch.take().is_some() {
                        owner.abort();
                        owner.failure = Some(("spawn_failed", "data_handshake"));
                    }
                    owner.policy.changed();
                }
                DataProgress::Changed => {}
            }
            Ok(Step::Progress)
        }
        #[cfg(feature = "managed")]
        Either::Right(ProductProgress::Interaction(progress)) => apply_interaction(owner, progress),
    };
    owner.synchronize()?;
    result
}
#[cfg(feature = "managed")]
pub fn apply_interaction(
    owner: &mut Session,
    progress: io::Result<Progress>,
) -> Result<Step, DriveError> {
    owner.policy.changed();
    match progress.map_err(DriveError::Owner)? {
        Progress::Activity => owner.activity(),
        Progress::Changed => {}
        Progress::Quota if owner.status.is_none() => owner.stop(Termination::OutputQuota),
        Progress::Quota => {}
        Progress::Failed => {
            if let Some(engine) = &mut owner.engine {
                engine.withdraw()?;
            }
        }
    }
    owner.synchronize()?;
    Ok(Step::Progress)
}

pub fn dispatch<I, O>(
    owner: &mut Session,
    attachment: &mut Attachment<I, O>,
    frame: &Frame,
) -> Result<Option<Start>, DriveError> {
    if matches!(frame.kind, BIND_DATA | UNBIND_DATA) {
        owner
            .check_order(attachment, frame)
            .map_err(DriveError::Peer)?;
        attachment.last = frame.request;
        let response;
        #[cfg(feature = "managed")]
        {
            response = if frame.kind == UNBIND_DATA {
                match owner.data.as_mut() {
                    Some(data) => match data.unbind(frame) {
                        Ok(retired) => {
                            if retired {
                                if let Some(engine) = &mut owner.engine {
                                    engine.retire_attachment();
                                }
                            }
                            wire::reply(frame, json!({"retired":retired}))?
                        }
                        Err(_) => frame.reply_error("invalid_spec", "unbind_data", "binding")?,
                    },
                    None => {
                        frame.reply_error("invalid_spec", "unbind_data", "no_managed_channel")?
                    }
                }
            } else if attachment.pending_start.is_some() {
                frame.reply_error("busy", "bind_data", "original_start_pending")?
            } else if let Some(data) = &mut owner.data {
                let value = frame.value()?;
                match value["remaining_ms"]
                    .as_u64()
                    .filter(|n| (1..=10_000).contains(n))
                {
                    Some(ms) if value.as_object().is_some_and(|map| map.len() == 1) => {
                        match data.offer(
                            owner.custody.epoch,
                            tokio::time::Instant::now() + std::time::Duration::from_millis(ms),
                        ) {
                            Ok(offer) => {
                                if let Some(engine) = &mut owner.engine {
                                    engine.retire_attachment();
                                }
                                frame.respond(DATA_OFFER, frame.epoch, offer)?
                            }
                            Err(error) if error.kind() == io::ErrorKind::WouldBlock => frame
                                .reply_error("busy", "bind_data", "physical_retirement_pending")?,
                            Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                                frame.reply_error("timeout", "bind_data", "original_deadline")?
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                    _ => frame.reply_error("invalid_spec", "bind_data", "deadline")?,
                }
            } else {
                frame.reply_error("unsupported_capability", "bind_data", "no_managed_channel")?
            };
        }
        #[cfg(not(feature = "managed"))]
        {
            response = frame.reply_error("unsupported_capability", "bind_data", "lean_product")?;
        }
        if frame.kind == UNBIND_DATA {
            attachment.tx.protected(response)?;
        } else {
            attachment.tx.push(response, None)?;
        }
        return Ok(None);
    }
    let result = custody::dispatch(&mut owner.custody, attachment, frame);
    owner.synchronize()?;
    result
}

#[cfg(feature = "managed")]
fn dispatch_data(owner: &mut Session, frame: &Frame) -> Result<(), DriveError> {
    let start_operation = owner
        .intent
        .as_ref()
        .and_then(|(id, _)| u128::from_str_radix(id.as_str(), 16).ok());
    if owner.lease_state == "expired" && matches!(frame.kind, WRITE | CLOSE_STDIN) {
        owner.data.as_mut().ok_or_else(invalid)?.respond(
            frame.reply_error("stale_attachment", "data", "lease_expired")?,
            None,
        )?;
        return Ok(());
    }
    if owner.acquired.is_none() {
        owner
            .data
            .as_mut()
            .ok_or_else(invalid)?
            .respond(frame.reply_error("busy", "startup", "not_started")?, None)?;
        return Ok(());
    }
    let request = wire::decode(frame).map_err(DriveError::Peer)?;
    let response = match request {
        Request::Close => {
            #[cfg(feature = "managed")]
            if let Some(engine) = &mut owner.engine {
                engine.close();
            }
            owner.interaction_facts.close_requested = true;
            owner.synchronize()?;
            owner.policy.changed();
            wire::reply(
                frame,
                json!({"stdin_close_requested":true,"stdin_closed":owner.interaction_facts.stdin_closed,
                "accepted_input":owner.interaction_facts.accepted_input.to_string()}),
            )?
        }
        #[cfg(feature = "managed")]
        request if owner.engine.is_some() => {
            let terminal = owner.final_result.is_some()
                && owner.cleanup_state() == sub_core::lifecycle::CleanupState::Confirmed;
            let conflict = match &request {
                Request::Write { operation, .. } => {
                    start_operation == Some(u128::from_be_bytes(operation.0))
                }
                _ => false,
            };
            let pipes = owner
                .engine
                .as_mut()
                .and_then(Resources::managed_mut)
                .ok_or_else(invalid)?;
            match request {
                Request::Write {
                    operation,
                    offset,
                    bytes,
                } => {
                    if conflict {
                        frame.reply_error("invalid_spec", "write", "operation_conflict")?
                    } else {
                        wire::write_reply(frame, pipes.write(operation, offset, bytes))?
                    }
                }
                Request::Status(operation) => match pipes.status(operation) {
                    Some(receipt) => wire::reply(frame, wire::receipt(receipt))?,
                    None => {
                        frame.reply_error("operation_expired", "op_status", "unknown_operation")?
                    }
                },
                Request::Credit {
                    channel,
                    offset,
                    bytes,
                } => {
                    match pipes.prepare_delivery(channel, offset, bytes) {
                        Ok(Some(prepared)) => owner.data.as_mut().ok_or_else(invalid)?.respond(
                            wire::delivery(frame, prepared.ticket, prepared.bytes)?,
                            Some(prepared.ticket),
                        )?,
                        Ok(None) | Err(sub_core::retention::Error::Busy) => owner
                            .data
                            .as_mut()
                            .ok_or_else(invalid)?
                            .respond(wire::busy(frame, "read")?, None)?,
                        Err(
                            sub_core::retention::Error::Invalid
                            | sub_core::retention::Error::Absent,
                        ) => owner.data.as_mut().ok_or_else(invalid)?.respond(
                            frame.reply_error("invalid_spec", "read", "channel_or_cursor")?,
                            None,
                        )?,
                        Err(error) => {
                            return Err(io::Error::other(format!("retention: {error:?}")).into());
                        }
                    }
                    return Ok(());
                }
                Request::Ack { channel, through } => match pipes.acknowledge(channel, through) {
                    Ok(advanced) => {
                        let mut value =
                            json!({"channel":wire::name(channel),"ack":through.to_string()});
                        if terminal {
                            value["terminal_retained_bytes"] = json!(pipes.retained());
                        }
                        if advanced {
                            owner.policy.changed();
                        }
                        wire::reply(frame, value)?
                    }
                    Err(_) => frame.reply_error("invalid_spec", "ack", "undelivered_cursor")?,
                },
                Request::Close => return Err(invalid().into()),
            }
        }
        Request::Write { operation, .. }
            if start_operation == Some(u128::from_be_bytes(operation.0)) =>
        {
            frame.reply_error("invalid_spec", "write", "operation_conflict")?
        }
        Request::Write { .. } => frame.reply_error("stdin_closed", "write", "closed")?,
        Request::Status(_) => {
            frame.reply_error("operation_expired", "op_status", "unknown_operation")?
        }
        _ => frame.reply_error("invalid_spec", "request", "no_managed_channel")?,
    };
    owner
        .data
        .as_mut()
        .ok_or_else(invalid)?
        .respond(response, None)?;
    owner.synchronize()?;
    Ok(())
}

pub async fn finish_owner(owner: &mut Session, reason: Termination) {
    let epoch = owner.epoch;
    owner.retire_attachment(epoch);
    owner.stop(reason);
    #[cfg(feature = "managed")]
    if let Some(engine) = &mut owner.engine {
        let _ = engine.withdraw();
        owner.custody.interaction_facts = engine.facts();
    }
    #[cfg(feature = "managed")]
    if let Some(data) = &mut owner.data {
        data.begin_retirement();
    }
    custody::finish_owner(&mut owner.custody, reason).await;
    // Scope cleanup and transport disposal are separate receipts. Exact
    // original buffers/handles remain owned if cancellation never completes;
    // returning from cleanup cannot manufacture a reusable transport slot.
    std::future::poll_fn(|cx| {
        let mut pending = false;
        if let Some(bootstrap) = &mut owner.bootstrap
            && bootstrap.retiring()
        {
            if !matches!(bootstrap.poll_retired(cx), Poll::Ready(Ok(()))) {
                pending = true;
            }
        }
        #[cfg(feature = "managed")]
        if let Some(data) = &mut owner.data {
            if !matches!(data.poll_retired(cx), Poll::Ready(Ok(()))) {
                pending = true;
            }
        }
        #[cfg(feature = "managed")]
        if let Some(engine) = &mut owner.engine
            && !engine.drained()
        {
            if matches!(engine.poll(cx), Poll::Ready(Ok(_))) {
                cx.waker().wake_by_ref();
            }
            pending |= !engine.drained();
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    owner.bootstrap = None;
    #[cfg(feature = "managed")]
    {
        owner.data = None;
        if let Some(engine) = &owner.engine {
            owner.custody.interaction_facts = engine.facts();
        }
        owner.engine = None;
    }
    let _ = owner.synchronize();
}

#[cfg(all(test, feature = "managed"))]
#[path = "acquisition_tests.rs"]
mod acquisition_tests;

#[cfg(test)]
#[path = "../../tests/bootstrap_product.rs"]
mod bootstrap_foundation;

#[cfg(all(test, feature = "managed", target_os = "linux"))]
mod tests {
    use super::*;
    use std::time::Duration;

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
                let mut owner = Session::new(
                    ["01".repeat(16), "02".repeat(16), "03".repeat(16)],
                    || json!({"platform":"linux","transport":"port"}),
                )?;
                let spec = json!({"executable":std::env::current_exe()?,
                "args":["--exact","session::tests::pid_survives_reactor_registration_failure"],
                "cwd":std::env::current_dir()?,"env":[["SUB_REACTOR_CHILD","1"]],
                "containment":"root","stdin":"pipe","stdout":"capture","stderr":"discard",
                "bootstrap":null,"deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":100,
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
                let request = Frame::decode(sub_guardian::control::packet_raw(
                    START,
                    2,
                    1,
                    owner.subject(),
                    b"{}",
                )?)?;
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
                assert_eq!(
                    owner.cleanup_state(),
                    sub_core::lifecycle::CleanupState::Confirmed
                );
                assert!(owner.status.is_some());
                assert_eq!(owner.pid, Some(original));
                let final_snapshot = owner.snapshot();
                assert_eq!(final_snapshot["phase"], "finalized");
                assert!(final_snapshot["final"]["stream_summaries"]["stdout"].is_object());
                Ok(())
            })
    }
}

#[cfg(test)]
mod composition_tests {
    use super::*;
    use std::time::Duration;
    use sub_core::{lifecycle::CleanupState, owner::Acquisition};

    #[test]
    fn fixture() -> io::Result<()> {
        if std::env::var_os("SUB_NULL_COMPOSITION_CHILD").is_some() {
            assert_eq!(std::io::Read::read(&mut std::io::stdin(), &mut [0])?, 0);
        }
        Ok(())
    }

    fn intent(managed: bool) -> io::Result<Start> {
        let mut env = vec![("SUB_NULL_COMPOSITION_CHILD".to_owned(), "1".to_owned())];
        if let Ok(value) = std::env::var("SystemRoot") {
            env.push(("SystemRoot".into(), value));
        }
        serde_json::from_value(json!({"op_id":"04".repeat(16),"spec_digest":"05".repeat(32),
            "spec":{"bootstrap":null,"executable":std::env::current_exe()?,
            "args":["--exact","session::composition_tests::fixture","--nocapture"],"cwd":std::env::current_dir()?,
            "env":env,"containment":if cfg!(windows) {"strong"} else {"root"},"stdin":"closed",
            "stdout":if managed {"capture"} else {"discard"},"stderr":"discard","deadline_ms":10000,
            "idle_timeout_ms":null,"drain_timeout_ms":1000,"overflow":"block","output_bytes":if managed {4096} else {0},
            "retention_ms":1000,"cancel_plan":[["kill",0]],"required_capabilities":[]}})).map_err(io::Error::other)
    }

    #[test]
    fn disabled_composition_acquires_real_root_with_zero_managed_state() -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let mut owner =
                    Session::new(["01".repeat(16), "02".repeat(16), "03".repeat(16)], || {
                        json!({})
                    })?;
                assert!(owner.register(intent(false)?));
                owner.acquire().await?;
                assert_eq!(owner.policy.acquisition(), Acquisition::Acquired);
                assert!(!owner.interaction_facts.selected);
                assert_eq!(owner.interaction_facts.retained_bytes, 0);
                #[cfg(feature = "managed")]
                assert!(owner.engine.is_none());
                let mut attachment = owner.attach(
                    1,
                    futures_util::stream::pending(),
                    sub_wire::writer(tokio::io::sink()),
                    1,
                )?;
                tokio::time::timeout(Duration::from_secs(12), async {
                    while owner.final_result.is_none() {
                        step(&mut owner, Some(&mut attachment))
                            .await
                            .map_err(io::Error::from)?;
                    }
                    Ok::<_, io::Error>(())
                })
                .await??;
                assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
                assert!(owner.status.unwrap().success());
                assert_eq!(
                    owner.final_result.as_ref().unwrap()["stream_summaries"],
                    json!({})
                );
                Ok(())
            })
    }

    #[cfg(not(feature = "managed"))]
    #[test]
    fn lean_refuses_selected_managed_resources_before_create() -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let mut owner =
                    Session::new(["11".repeat(16), "12".repeat(16), "13".repeat(16)], || {
                        json!({})
                    })?;
                assert!(owner.register(intent(true)?));
                assert_eq!(
                    owner.acquire().await.unwrap_err().kind(),
                    io::ErrorKind::Unsupported
                );
                assert!(owner.acquired.is_none());
                assert_eq!(owner.policy.acquisition(), Acquisition::Refused);
                Ok(())
            })
    }
}
