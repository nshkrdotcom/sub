//! One charged managed-byte relay. It cannot read a control listener, create a
//! native session, interpret application bytes or refresh either native lease.
use super::*;
use sub_wire::outbox::Outbox;
use std::future::poll_fn;
impl Agent {
    pub(super) async fn data(self:Arc<Self>,mut tls:Tls,pin:&str,access:&Access,body:Value,
        mut response:Value,end:Instant)->io::Result<()> {
        if body["host_id"]!=self.host.host_id{return Err(denied());}
        let binding=self.pairs.claim(pin,access,&body)?;
        let mut cancellation=binding.cancellation();
        let connect=sub_custody::local_channel::Client::connect(&binding.endpoint,end.min(binding.end));
        let opened=tokio::select! {
            result=connect=>result,
            _=cancellation.changed()=>Err(io::ErrorKind::Interrupted.into()),
        };
        let mut native=match opened {
            Ok(native)=>native,
            Err(error)=>{let _=self.pairs.data_ended(&binding);binding.finish();return Err(error);}
        };
        let result=async {
            response["status"]="ok".into();
            response["body"]=json!({"host_id":self.host.host_id,"namespace_id":body["namespace_id"],
                "pair_id":binding.pair_id,"control_attachment_epoch":binding.epoch,
                "data_generation":binding.subject.generation});
            timeout_at(end.min(binding.end),send(&mut tls,&response)).await??;
            let (peer_read,peer_write)=tokio::io::split(&mut tls);
            let (native_read,native_write)=tokio::io::split(&mut native);
            let mut peer_read=sub_wire::frame_reader(peer_read,MAX_METADATA);
            let mut native_read=sub_wire::frame_reader(native_read,MAX_METADATA);
            let mut peer_write=sub_wire::writer(peer_write);let mut native_write=sub_wire::writer(native_write);
            let mut to_peer=Outbox::data();let mut to_native=Outbox::data();
            let mut pending:Option<(u64,[u8;48],u8,Instant)>=None;
            let mut next=1u64;let mut ready=false;
            loop {
                let until=pending.as_ref().map(|entry|entry.3).or((!ready).then_some(binding.end));
                enum Event { Peer(Option<io::Result<bytes::BytesMut>>),Native(Option<io::Result<bytes::BytesMut>>),Written }
                let event=tokio::select! {
                    biased;
                    _=cancellation.changed()=>return Err(io::ErrorKind::Interrupted.into()),
                    _=async{match until{Some(end)=>tokio::time::sleep_until(end).await,None=>futures_util::future::pending().await}}=>return Err(io::ErrorKind::TimedOut.into()),
                    result=poll_fn(|cx|{
                        if let std::task::Poll::Ready(result)=to_peer.poll(cx,&mut peer_write){return std::task::Poll::Ready(result);}
                        to_native.poll(cx,&mut native_write)
                    })=>{result?;Event::Written},
                    packet=native_read.next()=>Event::Native(packet),
                    packet=peer_read.next()=>Event::Peer(packet),
                };
                match event {
                    Event::Written=>{},
                    Event::Peer(packet)=>{
                        let frame=Frame::decode(sub_wire::packet_bytes(packet.ok_or(io::ErrorKind::UnexpectedEof)?)?)?;
                        if frame.subject!=binding.subject || frame.epoch!=binding.epoch || frame.request!=next || pending.is_some(){return Err(invalid());}
                        if !ready {
                            let mut hello=binding.offer.clone();
                            hello.as_object_mut().unwrap().remove("endpoint");hello.as_object_mut().unwrap().remove("remaining_ms");
                            if frame.kind!=HELLO || frame.value()?!=&hello {return Err(denied());}
                        }else if !matches!(frame.kind,WRITE|CLOSE_STDIN|OP_STATUS|CREDIT|ACK){return Err(denied());}
                        pending=Some((frame.request,*frame.context(),frame.kind,if ready{Instant::now()+IO}else{binding.end}));
                        next=next.checked_add(1).ok_or_else(invalid)?;
                        to_native.push(frame.into_packet(),None)?;
                    },
                    Event::Native(packet)=>{
                        let frame=Frame::decode(sub_wire::packet_bytes(packet.ok_or(io::ErrorKind::UnexpectedEof)?)?)?;
                        let (request,context,kind,_)=pending.ok_or_else(invalid)?;
                        if frame.subject!=binding.subject || frame.epoch!=binding.epoch || frame.request!=request || *frame.context()!=context {return Err(invalid());}
                        if kind==HELLO {
                            let mut expected=binding.offer.clone();
                            expected.as_object_mut().unwrap().remove("endpoint");expected.as_object_mut().unwrap().remove("remaining_ms");expected["ready"]=true.into();
                            if frame.kind!=ATTACHED || frame.value()?!=&expected{return Err(denied());}
                            ready=true;peer_read.decoder_mut().set_max_frame_length(MAX_DATA);native_read.decoder_mut().set_max_frame_length(MAX_DATA);
                        }
                        pending=None;to_peer.push(frame.into_packet(),None)?;
                    },
                }
                tokio::task::yield_now().await;
            }
        }.await;
        // All stream borrows end before cancellation/disposal. No timeout or
        // caller response releases this resource's retained connection charge.
        let retired=self.pairs.data_ended(&binding);
        drop(tls);
        native.retire().await?;
        binding.finish();
        retired?;
        result
    }
}
