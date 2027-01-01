//! SP3 control-only relay. Native request numbering is private so a bounded
//! conditional UNBIND can share the progress class without impersonating PING.
use super::*;
use std::future::poll_fn;
use sub_core::control_flights::{Class, Flight, Flights};
use sub_wire::outbox::Outbox;

pub(crate) enum Policy {
    #[cfg(feature = "direct")]
    Direct { spec: Value, agent_identity: String },
    #[cfg(feature = "independent")]
    Independent {
        claim: Value,
        profile: Box<profile::Profile>,
    },
}
pub(crate) struct Route {
    pub charge: admission::RouteCharge,
    pub subject: Subject,
    pub epoch: u64,
    pub next: u64,
    pub startup_end: Instant,
    pub fingerprint: String,
    pub access: Access,
    pub profile: String,
    pub policy: Policy,
}
#[derive(Clone, Copy)]
struct Pending {
    client: Option<u64>,
    kind: u8,
    end: Instant,
    operation: Option<[u8; 16]>,
}
struct Authorization {
    job: tokio::task::JoinHandle<io::Result<()>>,
    frame: Frame,
    pending: Pending,
}
fn class(kind: u8) -> Class {
    match kind {
        CANCEL | KILL => Class::Stop,
        PING | UNBIND_DATA => Class::Progress,
        _ => Class::Ordinary,
    }
}
fn rewrite(frame: &Frame, request: u64) -> io::Result<Bytes> {
    Frame::encode_context(
        frame.kind,
        request,
        frame.epoch,
        frame.subject,
        frame.payload(),
        frame.context(),
    )
}
fn queue(queue: &mut Outbox, bytes: Bytes, protected: bool, ordered: bool) -> io::Result<()> {
    if !protected {
        queue.push(bytes, None)
    } else if ordered {
        queue.protected_ordered(bytes)
    } else {
        queue.protected(bytes)
    }
}
fn clean(frame: &Frame) -> bool {
    let Ok(body) = frame.value() else {
        return false;
    };
    let snapshot = if frame.kind == EVENT {
        &body["snapshot"]
    } else if frame.kind == REPLY {
        &body["result"]
    } else {
        body
    };
    snapshot["namespace_id"] == hex::encode(frame.subject.namespace)
        && snapshot["session_id"] == hex::encode(frame.subject.session)
        && snapshot["incarnation"] == hex::encode(frame.subject.incarnation)
        && snapshot["attachment_epoch"].as_str() == Some(frame.epoch.to_string().as_str())
        && snapshot["freshness"] == "authoritative"
        && snapshot["cleanup"][0] == "confirmed"
        && !snapshot["root_exit"].is_null()
}
fn negative(frame: &Frame, pending: Pending) -> bool {
    let Some(operation) = pending.operation else {
        return false;
    };
    let Ok(body) = frame.value() else {
        return false;
    };
    pending.kind == START
        && frame.kind == REPLY
        && body["status"] == "error"
        && matches!(
            body["error"]["detail"]["outcome"].as_str(),
            Some("refused" | "no_execution")
        )
        && body["error"]["detail"]["operation"] == hex::encode(operation)
}
fn expected_reply(request: u8, frame: &Frame) -> bool {
    if frame.kind == REPLY && frame.value().is_ok_and(|body| body["status"] == "error") {
        return true;
    }
    match request {
        HELLO => frame.kind == ATTACHED,
        START => matches!(frame.kind, DATA_OFFER | REPLY),
        SNAPSHOT => frame.kind == SNAPSHOT_REPLY,
        PING => frame.kind == PONG,
        BIND_DATA => frame.kind == DATA_OFFER,
        _ => frame.kind == REPLY,
    }
}
impl Route {
    fn authorize(&self, frame: &Frame) -> io::Result<()> {
        if frame.subject != self.subject {
            return Err(denied());
        }
        match (&self.policy, frame.kind) {
            #[cfg(feature = "direct")]
            (Policy::Direct { agent_identity, .. }, HELLO) => {
                let value = frame.value()?;
                keys(
                    value,
                    "host_id namespace_id session_id incarnation agent_identity minor",
                )?;
                if frame.epoch != 0
                    || frame.request != 1
                    || value["agent_identity"] != *agent_identity
                {
                    return Err(denied());
                }
            }
            #[cfg(feature = "direct")]
            (Policy::Direct { spec, .. }, START) => {
                let _ = verified_start(frame)?;
                if &frame.value()?["spec"] != spec {
                    return Err(denied());
                }
            }
            #[cfg(feature = "independent")]
            (Policy::Independent { claim, profile }, START) => {
                if claim["mode"] != "connect" || !self.access.rights.iter().any(|r| r == "launch") {
                    return Err(denied());
                }
                let start = verified_start(frame)?;
                if claim["anchor"]["operation_id"] != start.op_id.as_str()
                    || claim["anchor"]["intent_sha256"] != start.spec_digest.as_str()
                {
                    return Err(denied());
                }
                control::check_spec(profile, &frame.value()?["spec"])?;
            }
            (
                _,
                SNAPSHOT | OP_STATUS | EVENT_ACK | PING | UNBIND_DATA | BIND_DATA | RELEASE | KILL
                | CANCEL | INTERRUPT,
            ) => {}
            _ => return Err(denied()),
        }
        if frame.kind != HELLO && frame.epoch != self.epoch {
            return Err(denied());
        }
        Ok(())
    }
}
impl Agent {
    fn authorize_start(
        self: &Arc<Self>,
        route: &Route,
        frame: &Frame,
    ) -> io::Result<tokio::task::JoinHandle<io::Result<()>>> {
        let slot = self
            .ordinary
            .clone()
            .try_acquire_owned()
            .map_err(|_| denied())?;
        let this = self.clone();
        let access = route.access.clone();
        let charge = route.charge.clone();
        let pin = &self
            .host
            .profiles
            .get(&route.profile)
            .ok_or_else(denied)?
            .sha256;
        let claim = json!({"profile_id":route.profile,"profile_sha256":pin});
        #[cfg(feature = "independent")]
        let independent = matches!(&route.policy, Policy::Independent { .. });
        #[cfg(feature = "independent")]
        let spec = frame.value()?["spec"].clone();
        #[cfg(not(feature = "independent"))]
        let _ = frame;
        Ok(tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let _route = charge;
            let profile = this.profile(&access, &claim)?;
            #[cfg(feature = "independent")]
            if independent {
                control::check_spec(&profile, &spec)?;
            }
            #[cfg(not(feature = "independent"))]
            let _ = profile;
            Ok(())
        }))
    }
    pub(crate) async fn relay<I, O>(
        self: &Arc<Self>,
        peer: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        mut input: I,
        mut output: O,
        route: Route,
    ) -> io::Result<bool>
    where
        I: futures_util::Stream<Item = io::Result<Bytes>> + Unpin,
        O: futures_util::Sink<Bytes, Error = io::Error> + Unpin,
    {
        let scope = pair::Scope::new(self.pairs.clone(), route.charge.clone())?;
        let (rd, wr) = tokio::io::split(peer);
        let mut read = sub_wire::packets(rd);
        let mut write = sub_wire::writer(wr);
        let mut upstream = Outbox::new();
        let mut downstream = Outbox::new();
        let mut flights: Flights<Pending> = Flights::default();
        let mut peer_next = route.next;
        let mut native_next = route.next;
        let mut retirement = None;
        let mut authorization: Option<Authorization> = None;
        let mut native_ceased = false;
        loop {
            if let Some(body) = scope.control.take_retirement()? {
                retirement = Some(body);
            }
            if retirement.is_some() && flights.available(Class::Progress) {
                let body = retirement.take().unwrap();
                let context = [1; 48];
                let request = native_next;
                native_next = native_next.checked_add(1).ok_or_else(invalid)?;
                let frame = Frame::encode_context(
                    UNBIND_DATA,
                    request,
                    route.epoch,
                    route.subject,
                    &encode_json(&body)?,
                    &context,
                )?;
                flights
                    .insert(
                        Class::Progress,
                        Flight {
                            request,
                            context,
                            value: Pending {
                                client: None,
                                kind: UNBIND_DATA,
                                end: Instant::now() + IO,
                                operation: None,
                            },
                        },
                    )
                    .map_err(|_| invalid())?;
                upstream.protected_ordered(frame)?;
            }
            let until = flights
                .iter()
                .map(|f| f.value.end)
                .chain(authorization.iter().map(|a| a.pending.end))
                .min()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(3600));
            tokio::select! {
                biased;
                _=tokio::time::sleep_until(until)=>return Err(io::ErrorKind::TimedOut.into()),
                _=scope.control.wake.notified()=>{},
                authorized=async {match authorization.as_mut() {
                    Some(current)=>(&mut current.job).await,
                    None=>std::future::pending().await,
                }},if authorization.is_some()=>{
                    authorized.map_err(io::Error::other)??;
                    let current=authorization.take().ok_or_else(invalid)?;
                    if Instant::now()>=current.pending.end {return Err(io::ErrorKind::TimedOut.into());}
                    let request=native_next;native_next=native_next.checked_add(1).ok_or_else(invalid)?;
                    flights.insert(Class::Ordinary,Flight {request,context:*current.frame.context(),value:current.pending})
                        .map_err(|_|invalid())?;
                    upstream.push(rewrite(&current.frame,request)?,None)?;
                },
                flushed=poll_fn(|cx|upstream.poll(cx,&mut output))=>{flushed?;},
                flushed=poll_fn(|cx|downstream.poll(cx,&mut write))=>{flushed?;},
                packet=input.try_next()=>{
                    let Some(packet)=packet? else { return Ok(native_ceased); };
                    let frame=Frame::decode(packet)?;
                    if frame.subject!=route.subject || frame.epoch!=route.epoch { return Err(invalid()); }
                    native_ceased |= clean(&frame);
                    if matches!(frame.kind,EVENT|CHALLENGE) {
                        if frame.request!=0 { return Err(invalid()); }
                        // CHALLENGE is forwarded verbatim. Only the original
                        // peer's PING may produce a native proof response.
                        let protected=frame.kind==CHALLENGE;
                        queue(&mut downstream,frame.into_packet(),protected,false)?;
                        continue;
                    }
                    let pending=flights.get(frame.request,frame.context()).ok_or_else(invalid)?.value;
                    if !expected_reply(pending.kind,&frame) {return Err(invalid());}
                    native_ceased |= negative(&frame,pending);
                    #[cfg(feature="independent")]
                    if pending.client==Some(3) && let Policy::Independent {claim,..}=&route.policy {
                        let body=frame.value()?;let anchor=&claim["anchor"];
                        if frame.kind!=SNAPSHOT_REPLY || body["namespace_id"]!=anchor["namespace_id"]
                            || body["session_id"]!=anchor["session_id"] || body["incarnation"]!=anchor["generation"]
                            || body["attachment_epoch"].as_str()!=Some(route.epoch.to_string().as_str()) || body["attached"]!=true
                            || body["freshness"]!="authoritative"
                            || !(body["startup_operation"].is_null() || body["startup_operation"]==anchor["operation_id"]) {
                            return Err(invalid());
                        }
                    }
                    let progress=frame.kind==DATA_OFFER && pending.kind==START;
                    if frame.kind==DATA_OFFER && !matches!(pending.kind,START|BIND_DATA) { return Err(invalid()); }
                    let packet=if frame.kind==DATA_OFFER {
                        self.pairs.offer(&scope.control,&route.fingerprint,&route.access,&route.profile,&frame,&self.host)?
                    } else { rewrite(&frame,frame.request)? };
                    if !progress { flights.complete(frame.request,frame.context()).ok_or_else(invalid)?; }
                    if let Some(client)=pending.client {
                        let response=Frame::decode(packet)?;
                        queue(&mut downstream,rewrite(&response,client)?,class(pending.kind)!=Class::Ordinary,false)?;
                    }
                },
                packet=read.try_next()=>{
                    let Some(packet)=packet? else { return Ok(native_ceased); };
                    let frame=Frame::decode(packet)?;
                    if frame.request!=peer_next { return Err(invalid()); }
                    if peer_next==route.next && frame.kind!=if route.next==1 {HELLO} else {SNAPSHOT} {return Err(invalid());}
                    route.authorize(&frame)?;
                    peer_next=peer_next.checked_add(1).ok_or_else(invalid)?;
                    let selected=class(frame.kind);
                    if !flights.available(selected) || (selected==Class::Ordinary && authorization.is_some()) {
                        // An internal retirement may momentarily own progress.
                        // A correlated pre-effect Busy never renews a lease.
                        if selected==Class::Progress && frame.kind==PING {
                            downstream.protected(frame.respond(REPLY,frame.epoch,json!({"status":"error","error":{
                                "code":"busy","stage":"lease","retry":"safe","detail":{"effect":"not_applied"}}}))?)?;
                            continue;
                        }
                        return Err(invalid());
                    }
                    if frame.kind==UNBIND_DATA { self.pairs.unbind(&scope.control,frame.value()?)?; }
                    let end=if matches!(frame.kind,HELLO|START) { route.startup_end } else { Instant::now()+IO };
                    let operation=if frame.kind==START {
                        let mut bytes=[0;16];hex::decode_to_slice(verified_start(&frame)?.op_id.as_str(),&mut bytes).map_err(|_|invalid())?;Some(bytes)
                    } else {None};
                    let pending=Pending {client:Some(frame.request),kind:frame.kind,end,operation};
                    if frame.kind==START {
                        // The retained START owns the ordinary class while a
                        // finite verifier executes. Number native frames only
                        // when forwarded, so PING/stop remain ordered and live.
                        let job=self.authorize_start(&route,&frame)?;
                        authorization=Some(Authorization {job,frame,pending});
                        continue;
                    }
                    let request=native_next;native_next=native_next.checked_add(1).ok_or_else(invalid)?;
                    flights.insert(selected,Flight { request,context:*frame.context(),value:pending })
                        .map_err(|_|invalid())?;
                    queue(&mut upstream,rewrite(&frame,request)?,selected!=Class::Ordinary,true)?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wrong_context_and_later_reply_do_not_complete_start() {
        let mut flights = Flights::default();
        flights
            .insert(
                Class::Ordinary,
                Flight {
                    request: 3,
                    context: [3; 48],
                    value: START,
                },
            )
            .unwrap();
        flights
            .insert(
                Class::Progress,
                Flight {
                    request: 4,
                    context: [4; 48],
                    value: PING,
                },
            )
            .unwrap();
        assert_eq!(flights.complete(4, &[4; 48]).unwrap().value, PING);
        assert!(flights.complete(3, &[4; 48]).is_none());
        assert_eq!(flights.get(3, &[3; 48]).unwrap().value, START);
    }
}
