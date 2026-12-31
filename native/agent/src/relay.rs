//! Control forwarding keeps three exact correlation classes. Protected replies
//! may overtake START; they cannot settle or erase its acquisition evidence.
use super::*;
use std::future::poll_fn;
use tokio::sync::watch;
use sub_wire::outbox::Outbox;

pub(super) struct Route {
    pub id:String, pub pin:String, pub access:Access, pub profile:String,
    pub subject:Subject, pub epoch:u64, pub next:u64, pub claim:Value,
    pub direct_spec:Option<Value>, pub startup_end:Instant,
}
#[derive(Default)]
pub(super) struct Evidence { pub start_forwarded:bool, pub ceased:bool, pub negative_start:bool }
impl Evidence {
    pub fn observe(&mut self,frame:&Frame,subject:Subject)->io::Result<()> {
        if frame.subject!=subject { return Err(invalid()); }
        let value=frame.value()?;
        let snapshot=match frame.kind {
            EVENT=>&value["snapshot"], SNAPSHOT_REPLY=>value,
            REPLY=>&value["result"], _=>return Ok(()),
        };
        if snapshot["namespace_id"]==hex::encode(subject.namespace)
            && snapshot["session_id"]==hex::encode(subject.session)
            && snapshot["incarnation"]==hex::encode(subject.incarnation)
            && snapshot["freshness"]=="authoritative"
            && snapshot["cleanup"][0]=="confirmed" && !snapshot["root_exit"].is_null() {
            self.ceased=true;
        }
        Ok(())
    }
}
struct Pending { native:u64, peer:Option<u64>,kind:u8,context:[u8;48],end:Instant }
struct Authorization { frame:Frame,end:Instant,job:tokio::task::JoinHandle<io::Result<()>>,
    stop:Option<(Frame,Instant)> }
fn class(kind:u8)->usize { match kind { CANCEL|KILL=>1,PING|UNBIND_DATA=>2,_=>0 } }
fn protected(kind:u8)->bool { matches!(kind,CHALLENGE|PONG|CANCEL|KILL|UNBIND_DATA) }
fn enqueue(frame:Frame,peer:Option<u64>,end:Instant,next:&mut u64,
    pending:&mut [Option<Pending>;3],output:&mut Outbox)->io::Result<()> {
    let selected=class(frame.kind);
    if pending[selected].is_some() || Instant::now()>=end { return Err(io::ErrorKind::WouldBlock.into()); }
    let packet=Frame::encode_context(frame.kind,*next,frame.epoch,frame.subject,frame.payload(),frame.context())?;
    if selected == 0 { output.push(packet,None)?; } else { output.protected_ordered(packet)?; }
    pending[selected]=Some(Pending { native:*next,peer,kind:frame.kind,context:*frame.context(),end });
    *next=next.checked_add(1).ok_or_else(invalid)?;
    Ok(())
}
impl Agent {
    fn authorize_start(self:&Arc<Self>,route:&Route,frame:&Frame)->io::Result<tokio::task::JoinHandle<io::Result<()>>> {
        let start=verified_start(frame)?;
        let approved=route.direct_spec.clone();
        if let Some(spec)=&approved {
            if frame.value()?["spec"]!=*spec { return Err(denied()); }
        } else if route.claim["mode"]!="connect" || !route.access.rights.iter().any(|right|right=="launch")
            || route.claim["anchor"]["intent_sha256"]!=start.spec_digest.as_str()
            || route.claim["anchor"]["operation_id"]!=start.op_id.as_str() { return Err(denied()); }
        let this=self.clone();let access=route.access.clone();let claim=route.claim.clone();
        let intent=frame.value()?["spec"].clone();
        let slot=self.ordinary.clone().try_acquire_owned().map_err(|_|io::ErrorKind::WouldBlock)?;
        let bytes=self.bytes.clone().try_acquire_many_owned(CHARGE).map_err(|_|io::ErrorKind::WouldBlock)?;
        Ok(tokio::task::spawn_blocking(move || {
            let _held=(slot,bytes);
            #[cfg(test)]
            if let Some(barrier)=&this.authorization_barrier {
                barrier.entered.blocking_send(()).map_err(io::Error::other)?;
                barrier.resume.lock().map_err(|_|invalid())?.recv_timeout(IO+Duration::from_secs(2)).map_err(io::Error::other)?;
            }
            let facts=if approved.is_some(){ &claim }else{ &claim["anchor"] };
            let profile=this.profile(&access,facts)?;
            if approved.is_some() { profile.check_direct(&intent) }
            else {
                #[cfg(feature="independent")]
                { control::check_spec(&profile,&intent) }
                #[cfg(not(feature="independent"))]
                { Err(denied()) }
            }
        }))
    }

    pub(super) async fn relay(
        self:Arc<Self>,peer:impl tokio::io::AsyncRead+tokio::io::AsyncWrite+Unpin,
        input:&mut (impl futures_util::Stream<Item=io::Result<Bytes>>+Unpin),
        output:&mut (impl futures_util::Sink<Bytes,Error=io::Error>+Unpin),
        route:&mut Route,evidence:&mut Evidence,
    )->io::Result<()> {
        let (rd,wr)=tokio::io::split(peer);
        let mut read=sub_wire::packets(rd);let mut write=sub_wire::writer(wr);
        let mut to_native=Outbox::new();let mut to_peer=Outbox::new();
        let mut pending:[Option<Pending>;3]=[None,None,None];
        let (retirement_tx,mut retirement)=watch::channel(None);
        let mut next_peer=route.next;let mut next_native=route.next;
        let mut authorization:Option<Authorization>=None;
        let mut queued_progress:Option<(Frame,Instant)>=None;
        let mut ready=false;
        let mut retiring=None;
        let mut internal_context=[1;48];
        loop {
            let until=pending.iter().flatten().map(|entry|entry.end)
                .chain(authorization.iter().map(|entry|entry.end))
                .chain(queued_progress.iter().map(|(_,end)|*end)).min();
            enum Event { Native(Option<Bytes>),Peer(Option<Bytes>),Written,Retire,
                Authorized(Result<io::Result<()>,tokio::task::JoinError>) }
            let event=tokio::select! {
                biased;
                _=async { match until { Some(end)=>tokio::time::sleep_until(end).await,
                    None=>futures_util::future::pending().await } }=>return Err(io::ErrorKind::TimedOut.into()),
                result=poll_fn(|cx| {
                    if let std::task::Poll::Ready(result)=to_peer.poll(cx,&mut write) { return std::task::Poll::Ready(result); }
                    to_native.poll(cx,output)
                })=>{result?;Event::Written},
                native=input.try_next()=>Event::Native(native?),
                peer=read.try_next()=>Event::Peer(peer?),
                result=async { match authorization.as_mut() { Some(auth)=>(&mut auth.job).await,
                    None=>futures_util::future::pending().await } }=>Event::Authorized(result),
                changed=retirement.changed()=>{ changed.map_err(|_|invalid())?;Event::Retire },
            };
            match event {
                Event::Written=>{},
                Event::Retire=>{ retiring=retirement.borrow_and_update().clone(); },
                Event::Authorized(result)=>{
                    result.map_err(io::Error::other)??;
                    let auth=authorization.take().ok_or_else(invalid)?;
                    let request=auth.frame.request;
                    enqueue(auth.frame,Some(request),auth.end,&mut next_native,&mut pending,&mut to_native)?;
                    evidence.start_forwarded=true;
                    if let Some((stop,end))=auth.stop { let request=stop.request;
                        enqueue(stop,Some(request),end,&mut next_native,&mut pending,&mut to_native)?; }
                },
                Event::Peer(bytes)=>{
                    let frame=Frame::decode(bytes.ok_or(io::ErrorKind::UnexpectedEof)?)?;
                    if frame.subject!=route.subject || frame.epoch!=route.epoch || frame.request!=next_peer { return Err(invalid()); }
                    if !ready && !(route.epoch==0 && frame.kind==HELLO && frame.request==1)
                        && !(route.direct_spec.is_none() && frame.kind==SNAPSHOT && frame.request==3) { return Err(invalid()); }
                    let end=if route.direct_spec.is_some() && matches!(frame.kind,HELLO|START) {route.startup_end}else{Instant::now()+IO};
                    let selected=class(frame.kind);
                    if pending[selected].is_some() || (selected==0 && authorization.is_some()) {
                        if selected==2 && pending[2].as_ref().is_some_and(|entry|entry.peer.is_none())
                            && queued_progress.is_none() && frame.kind==PING {
                            queued_progress=Some((frame,end));
                            next_peer=next_peer.checked_add(1).ok_or_else(invalid)?;continue;
                        }
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                    if !matches!(frame.kind,HELLO|SNAPSHOT|START|OP_STATUS|INTERRUPT|KILL|CANCEL|RELEASE|EVENT_ACK|PING|BIND_DATA|UNBIND_DATA) { return Err(denied()); }
                    if frame.kind==HELLO && route.epoch!=0 { return Err(denied()); }
                    if matches!(frame.kind,START|BIND_DATA) && !self.pairs.may_offer(&route.id)? {
                        to_peer.push(frame.reply_error("busy","data","retirement_pending")?,None)?;
                        next_peer=next_peer.checked_add(1).ok_or_else(invalid)?;continue;
                    }
                    next_peer=next_peer.checked_add(1).ok_or_else(invalid)?;
                    internal_context=*frame.context();
                    if frame.kind==START {
                        let job=self.authorize_start(route,&frame)?;
                        authorization=Some(Authorization { frame,end,job,stop:None });continue;
                    }
                    if selected==1 && let Some(auth)=authorization.as_mut() {
                        if auth.stop.is_some() { return Err(invalid()); }
                        auth.stop=Some((frame,end));continue;
                    }
                    let request=frame.request;
                    enqueue(frame,Some(request),end,&mut next_native,&mut pending,&mut to_native)?;
                },
                Event::Native(bytes)=>{
                    let frame=Frame::decode(bytes.ok_or(io::ErrorKind::UnexpectedEof)?)?;
                    if frame.subject!=route.subject || (frame.epoch!=route.epoch
                        && !(route.epoch==0 && frame.kind==ATTACHED && frame.epoch==1)) { return Err(invalid()); }
                    evidence.observe(&frame,route.subject)?;
                    if frame.request==0 {
                        if frame.kind==CHALLENGE {
                            if route.direct_spec.is_none() || !ready { return Err(invalid()); }
                            to_peer.protected(frame.into_packet())?;
                        } else if frame.kind==EVENT { to_peer.push(frame.into_packet(),None)?; }
                        else { return Err(invalid()); }
                    } else {
                        let index=pending.iter().position(|slot|slot.as_ref().is_some_and(|entry|entry.native==frame.request)).ok_or_else(invalid)?;
                        let entry=pending[index].as_ref().unwrap();
                        if *frame.context()!=entry.context { return Err(invalid()); }
                        let valid = match entry.kind {
                            HELLO => frame.kind == ATTACHED || frame.kind == REPLY,
                            SNAPSHOT => frame.kind == SNAPSHOT_REPLY || frame.kind == REPLY,
                            PING => frame.kind == PONG || frame.kind == REPLY,
                            START|BIND_DATA => matches!(frame.kind,DATA_OFFER|REPLY),
                            _ => frame.kind == REPLY,
                        };
                        if !valid || (frame.kind == REPLY && entry.kind == PING && frame.value()?["status"] != "error") { return Err(invalid()); }
                        if entry.kind==START && frame.kind==REPLY && frame.value()?["status"]=="error"
                            && matches!(frame.value()?["error"]["detail"]["outcome"].as_str(),Some("refused"|"no_execution")) {
                            evidence.negative_start=true;
                        }
                        let progress=frame.kind==DATA_OFFER && entry.kind==START;
                        let mut payload=None;
                        if frame.kind==DATA_OFFER {
                            if !matches!(entry.kind,START|BIND_DATA) || frame.value()?["host_id"]!=self.host.host_id { return Err(invalid()); }
                            payload=Some(encode_json(&self.pairs.install(&route.id,&route.pin,&route.access,&route.profile,
                                &frame,&self.host.data_endpoint,&retirement_tx,entry.end)?)?);
                        }
                        if entry.kind==HELLO {
                            if frame.kind!=ATTACHED || frame.value()?["attachment_epoch"]!="1" { return Err(invalid()); }
                            route.epoch=1;ready=true;
                        } else if !ready {
                            let value=frame.value()?;
                            if frame.kind!=SNAPSHOT_REPLY || value["namespace_id"]!=hex::encode(route.subject.namespace)
                                || value["session_id"]!=hex::encode(route.subject.session)
                                || value["incarnation"]!=hex::encode(route.subject.incarnation)
                                || value["attachment_epoch"]!=route.epoch.to_string() || value["attached"]!=true
                                || value["freshness"]!="authoritative" { return Err(invalid()); }
                            ready=true;
                        }
                        if let Some(request)=entry.peer {
                            let packet=Frame::encode_context(frame.kind,request,frame.epoch,frame.subject,
                                payload.as_deref().unwrap_or_else(||frame.payload()),frame.context())?;
                            if protected(entry.kind) { to_peer.protected(packet)?; }else{ to_peer.push(packet,None)?; }
                        } else if frame.kind!=REPLY || frame.value()?["status"]!="ok" { return Err(invalid()); }
                        if !progress { pending[index]=None; }
                    }
                },
            }
            if pending[2].is_none() {
                if let Some((frame,end))=queued_progress.take() { let request=frame.request;
                    enqueue(frame,Some(request),end,&mut next_native,&mut pending,&mut to_native)?;
                } else if let Some(token)=retiring.take() {
                    let bytes=Frame::encode_context(UNBIND_DATA,next_native,route.epoch,route.subject,
                        &encode_json(&json!({"data_generation":token.generation,"data_binding_id":token.binding}))?,&internal_context)?;
                    enqueue(Frame::decode(bytes)?,None,Instant::now()+IO,&mut next_native,&mut pending,&mut to_native)?;
                }
            }
            tokio::task::yield_now().await;
        }
    }
}
