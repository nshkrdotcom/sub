//! One product-owned physical managed-data lane. Control never awaits this
//! reader, handshake or writer. Every candidate keeps its original deadline.
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    future::Future,
    io,
    path::Path,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use sub_core::{
    data_binding::{Binding, Token},
    retention::Delivery,
};
use sub_custody::local_channel::{Listener, Peer};
use sub_wire::{
    local::{Carrier, framed},
    outbox::Outbox,
    *,
};
use tokio::time::{Instant, Sleep};

pub enum Progress {
    Ready,
    Command(Frame),
    Delivered(Delivery),
    Changed,
    Lost,
}
struct Active {
    token: Token,
    io: Carrier<Peer>,
    tx: Outbox,
    last: u64,
    ready_flush: bool,
    ordinary: bool,
}
struct Candidate {
    expected: Token,
    io: Carrier<Peer>,
    timer: Pin<Box<Sleep>>,
    hello: Option<Frame>,
    retiring: bool,
}
pub struct DataLane {
    origin: Instant,
    host: String,
    subject: Subject,
    listener: Listener,
    state: Binding,
    active: Option<Active>,
    retiring: Option<Active>,
    candidate: Option<Candidate>,
    offer_timer: Option<Pin<Box<Sleep>>>,
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn binding_id(value: &Value) -> io::Result<[u8; 32]> {
    let text = value.as_str().ok_or_else(invalid)?;
    if !fixed_hex(text, 32) {
        return Err(invalid());
    }
    let mut result = [0; 32];
    for (index, byte) in result.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).map_err(|_| invalid())?;
    }
    if result == [0; 32] {
        return Err(invalid());
    }
    Ok(result)
}
impl DataLane {
    pub fn new(subject: Subject, host: &str, runtime_root: Option<&Path>) -> io::Result<Self> {
        if subject.role != CONTROL_ROLE || host.is_empty() || host.len() > 255 {
            return Err(invalid());
        }
        Ok(Self {
            origin: Instant::now(),
            host: host.to_owned(),
            subject,
            listener: crate::data_listener(&hex(&subject.incarnation), runtime_root)?,
            state: Binding::default(),
            active: None,
            retiring: None,
            candidate: None,
            offer_timer: None,
        })
    }
    pub fn begin_retirement(&mut self) {
        self.offer_timer = None;
        self.listener.begin_retirement();
        for lane in [&mut self.active, &mut self.retiring] {
            if let Some(lane) = lane {
                lane.io.get_mut().begin_retirement();
            }
        }
        if let Some(candidate) = &mut self.candidate {
            candidate.retiring = true;
            candidate.io.get_mut().begin_retirement();
        }
    }
    pub fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut pending = false;
        for lane in [&mut self.active, &mut self.retiring] {
            if let Some(original) = lane {
                match original.io.get_mut().poll_retired(cx) {
                    Poll::Ready(Ok(())) => *lane = None,
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => pending = true,
                }
            }
        }
        if let Some(candidate) = &mut self.candidate {
            match candidate.io.get_mut().poll_retired(cx) {
                Poll::Ready(Ok(())) => self.candidate = None,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => pending = true,
            }
        }
        match self.listener.poll_retired(cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Pending => pending = true,
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
    pub fn resource_counts(&self) -> (usize, usize, usize) {
        (
            usize::from(self.active.is_some()),
            usize::from(self.retiring.is_some()),
            usize::from(self.candidate.is_some()),
        )
    }
    fn tick(&self, at: Instant) -> u64 {
        at.saturating_duration_since(self.origin)
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }
    pub fn ready(&self) -> bool {
        self.state.ready()
    }
    fn identity(&self, token: Token) -> Value {
        json!({"host_id":self.host,"namespace_id":hex(&self.subject.namespace),"session_id":hex(&self.subject.session),
            "incarnation":hex(&self.subject.incarnation),"control_attachment_epoch":token.epoch,
            "data_generation":token.generation,"data_binding_id":hex(&token.id),"role":"data","protocol":[3,0]})
    }
    pub fn offer(&mut self, epoch: u64, original_end: Instant) -> io::Result<Value> {
        let now = Instant::now();
        let end = original_end.min(now + Duration::from_secs(10));
        let now_tick = self.tick(now);
        let end_tick = self.tick(end);
        let offered = self
            .state
            .offer(epoch, sub_custody::random()?, now_tick, end_tick)
            .map_err(|error| match error {
                sub_core::data_binding::Error::Retiring => {
                    io::Error::from(io::ErrorKind::WouldBlock)
                }
                sub_core::data_binding::Error::Expired => io::Error::from(io::ErrorKind::TimedOut),
                _ => invalid(),
            })?;
        if let Some(mut old) = self.active.take() {
            old.io.get_mut().begin_retirement();
            if self.retiring.replace(old).is_some() {
                return Err(invalid());
            }
        }
        if let Some(candidate) = &mut self.candidate {
            candidate.retiring = true;
            candidate.io.get_mut().begin_retirement();
        }
        self.offer_timer = Some(Box::pin(tokio::time::sleep_until(end)));
        let mut value = self.identity(offered.token);
        value["endpoint"] = json!(self.listener.endpoint());
        value["remaining_ms"] = json!(offered.end - self.tick(now));
        Ok(value)
    }
    pub fn unbind(&mut self, frame: &Frame) -> io::Result<bool> {
        let value = frame.value()?;
        let generation = value["data_generation"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(invalid)?;
        let id = binding_id(&value["data_binding_id"])?;
        if value.as_object().is_none_or(|map| map.len() != 2) {
            return Err(invalid());
        }
        Ok(self.retire(Token {
            epoch: frame.epoch,
            generation,
            id,
        }))
    }
    fn retire(&mut self, expected: Token) -> bool {
        if !self.state.retire(expected) {
            return false;
        }
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.token == expected)
        {
            let mut old = self.active.take().unwrap();
            old.io.get_mut().begin_retirement();
            // Binding admits a current generation only after its predecessor
            // is physically disposed, so this slot cannot already be occupied.
            assert!(self.retiring.is_none());
            self.retiring = Some(old);
        }
        if let Some(candidate) = &mut self.candidate
            && candidate.expected == expected
        {
            candidate.retiring = true;
            candidate.io.get_mut().begin_retirement();
        }
        true
    }
    pub fn retire_epoch(&mut self, epoch: u64) {
        if let Some(token) = self.state.current().filter(|token| token.epoch == epoch) {
            self.retire(token);
        }
        if let Some(offer) = self
            .state
            .pending()
            .filter(|offer| offer.token.epoch == epoch)
        {
            self.retire(offer.token);
        }
    }
    pub fn respond(&mut self, bytes: Bytes, ticket: Option<Delivery>) -> io::Result<()> {
        let active = self
            .active
            .as_mut()
            .filter(|active| active.ordinary)
            .ok_or_else(invalid)?;
        active.tx.push(bytes, ticket)
    }
    fn lose_active(&mut self) -> Progress {
        if let Some(token) = self.state.current() {
            self.retire(token);
        }
        Progress::Lost
    }
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Progress>> {
        if let Some(old) = &mut self.retiring
            && matches!(old.io.get_mut().poll_retired(cx), Poll::Ready(Ok(())))
        {
            let old = self.retiring.take().unwrap();
            if !self.state.disposed(old.token) {
                return Poll::Ready(Err(invalid()));
            }
            drop(old);
            return Poll::Ready(Ok(Progress::Changed));
        }
        if self.state.pending().is_some()
            && self
                .offer_timer
                .as_mut()
                .is_some_and(|timer| timer.as_mut().poll(cx).is_ready())
        {
            let pending = self.state.pending().unwrap();
            self.retire(pending.token);
            self.offer_timer = None;
            return Poll::Ready(Ok(Progress::Lost));
        }
        if let Some(active) = &mut self.active {
            match active.tx.poll(cx, &mut active.io) {
                Poll::Ready(Ok(ticket)) => {
                    if active.ready_flush {
                        active.ready_flush = false;
                        active.io.codec_mut().set_maximum(MAX_DATA);
                        self.state
                            .flushed_ready(active.token)
                            .map_err(|_| invalid())?;
                        return Poll::Ready(Ok(Progress::Ready));
                    }
                    active.ordinary = false;
                    return Poll::Ready(Ok(ticket.map_or(Progress::Changed, Progress::Delivered)));
                }
                Poll::Ready(Err(_)) => return Poll::Ready(Ok(self.lose_active())),
                Poll::Pending => {}
            }
            if self.state.ready() && !active.ordinary {
                match active.io.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(bytes))) => {
                        let frame = match Frame::decode(bytes) {
                            Ok(frame) => frame,
                            Err(_) => return Poll::Ready(Ok(self.lose_active())),
                        };
                        if frame.subject != self.subject.data(active.token.generation)?
                            || frame.epoch != active.token.epoch
                            || active.last.checked_add(1) != Some(frame.request)
                            || matches!(frame.kind, HELLO | ATTACHED)
                        {
                            return Poll::Ready(Ok(self.lose_active()));
                        }
                        active.last = frame.request;
                        active.ordinary = true;
                        return Poll::Ready(Ok(Progress::Command(frame)));
                    }
                    Poll::Ready(_) => return Poll::Ready(Ok(self.lose_active())),
                    Poll::Pending => {}
                }
            }
        }
        if let Some(candidate) = &mut self.candidate {
            if candidate.retiring {
                if matches!(candidate.io.get_mut().poll_retired(cx), Poll::Ready(Ok(()))) {
                    self.candidate = None;
                    return Poll::Ready(Ok(Progress::Changed));
                }
                return Poll::Pending;
            }
            if candidate.timer.as_mut().poll(cx).is_ready() {
                candidate.retiring = true;
                candidate.io.get_mut().begin_retirement();
                cx.waker().wake_by_ref();
                return Poll::Ready(Ok(Progress::Changed));
            }
            if candidate.hello.is_none() {
                match candidate.io.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(bytes))) => match Frame::decode(bytes) {
                        Ok(frame) => candidate.hello = Some(frame),
                        Err(_) => {
                            candidate.retiring = true;
                            candidate.io.get_mut().begin_retirement();
                            cx.waker().wake_by_ref();
                            return Poll::Ready(Ok(Progress::Changed));
                        }
                    },
                    Poll::Ready(_) => {
                        candidate.retiring = true;
                        candidate.io.get_mut().begin_retirement();
                        cx.waker().wake_by_ref();
                        return Poll::Ready(Ok(Progress::Changed));
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }
            let expected = candidate.expected;
            let valid = {
                let candidate = self.candidate.as_ref().unwrap();
                let frame = candidate.hello.as_ref().unwrap();
                frame.kind == HELLO
                    && frame.request == 1
                    && frame.epoch == expected.epoch
                    && frame.subject == self.subject.data(expected.generation)?
                    && frame.value()? == &self.identity(expected)
                    && self
                        .state
                        .pending()
                        .is_some_and(|offer| offer.token == expected)
            };
            if !valid {
                let candidate = self.candidate.as_mut().unwrap();
                candidate.retiring = true;
                candidate.io.get_mut().begin_retirement();
                cx.waker().wake_by_ref();
                return Poll::Ready(Ok(Progress::Changed));
            }
            if self.state.retiring().is_some() {
                return Poll::Pending;
            }
            let accepted_at = self.tick(Instant::now());
            if self.state.consume(expected, accepted_at).is_err() {
                let candidate = self.candidate.as_mut().unwrap();
                candidate.retiring = true;
                candidate.io.get_mut().begin_retirement();
                cx.waker().wake_by_ref();
                return Poll::Ready(Ok(Progress::Lost));
            }
            let mut candidate = self.candidate.take().unwrap();
            let hello = candidate.hello.take().unwrap();
            let mut tx = Outbox::data();
            let mut identity = self.identity(expected);
            identity["ready"] = json!(true);
            tx.push(hello.respond(ATTACHED, expected.epoch, identity)?, None)?;
            self.active = Some(Active {
                token: expected,
                io: candidate.io,
                tx,
                last: 1,
                ready_flush: true,
                ordinary: false,
            });
            self.offer_timer = None;
            cx.waker().wake_by_ref();
            return Poll::Ready(Ok(Progress::Changed));
        }
        if let Some(offer) = self.state.pending() {
            let accepted = self.listener.poll_accept(cx);
            match accepted {
                Poll::Ready(Ok(peer)) => {
                    let end = (self.origin + Duration::from_millis(offer.end))
                        .min(Instant::now() + Duration::from_secs(1));
                    self.candidate = Some(Candidate {
                        expected: offer.token,
                        io: framed(peer, MAX_METADATA),
                        timer: Box::pin(tokio::time::sleep_until(end)),
                        hello: None,
                        retiring: false,
                    });
                    cx.waker().wake_by_ref();
                    return Poll::Ready(Ok(Progress::Changed));
                }
                Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::WouldBlock => {}
                Poll::Ready(Err(_)) => {
                    self.retire(offer.token);
                    return Poll::Ready(Ok(Progress::Lost));
                }
                Poll::Pending => {}
            }
        }
        Poll::Pending
    }
}
