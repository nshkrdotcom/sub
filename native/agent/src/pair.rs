//! Volatile managed-data association. This table is never custody authority.
use super::*;
use std::sync::Mutex;
use tokio::sync::{Notify, watch};

pub(crate) struct Control {
    pub id: String,
    _route: admission::RouteCharge,
    alive: watch::Sender<bool>,
    retirement: Mutex<Option<Value>>,
    pub wake: Notify,
    slots: Arc<Semaphore>,
}
impl Control {
    pub fn new(route: admission::RouteCharge) -> io::Result<Arc<Self>> {
        let (alive, _) = watch::channel(true);
        Ok(Arc::new(Self {
            _route: route,
            id: hex::encode(sub_custody::random()?),
            alive,
            retirement: Mutex::new(None),
            wake: Notify::new(),
            slots: Arc::new(Semaphore::new(2)),
        }))
    }
    pub fn take_retirement(&self) -> io::Result<Option<Value>> {
        Ok(self.retirement.lock().map_err(|_| invalid())?.take())
    }
    fn retire(&self, body: Value) {
        if let Ok(mut pending) = self.retirement.lock() {
            *pending = Some(body);
            self.wake.notify_one();
        }
    }
}
struct Pair {
    control: Arc<Control>,
    fingerprint: String,
    principal: String,
    profile: String,
    hello: Value,
    endpoint: String,
    pair_id: String,
    end: Instant,
    consumed: bool,
    cancel: watch::Sender<bool>,
}
#[derive(Default)]
pub(crate) struct Table {
    entries: Mutex<BTreeMap<String, Pair>>,
}
pub(crate) struct Scope {
    table: Arc<Table>,
    pub control: Arc<Control>,
}
impl Scope {
    pub fn new(table: Arc<Table>, route: admission::RouteCharge) -> io::Result<Self> {
        Ok(Self {
            table,
            control: Control::new(route)?,
        })
    }
}
impl Drop for Scope {
    fn drop(&mut self) {
        self.control.alive.send_replace(false);
        if let Ok(mut table) = self.table.entries.lock() {
            if let Some(pair) = table.remove(&self.control.id) {
                pair.cancel.send_replace(true);
            }
        }
    }
}
impl Table {
    pub fn offer(
        &self,
        control: &Arc<Control>,
        fingerprint: &str,
        access: &Access,
        profile: &str,
        f: &Frame,
        host: &Host,
    ) -> io::Result<Bytes> {
        let v = f.value()?;
        keys(
            v,
            "host_id namespace_id session_id incarnation control_attachment_epoch data_generation data_binding_id endpoint protocol role remaining_ms",
        )?;
        let generation = v["data_generation"]
            .as_u64()
            .filter(|g| *g > 0)
            .ok_or_else(invalid)?;
        let ms = v["remaining_ms"]
            .as_u64()
            .filter(|ms| (1..=10_000).contains(ms))
            .ok_or_else(invalid)?;
        if v["host_id"] != host.host_id
            || v["namespace_id"] != hex::encode(f.subject.namespace)
            || v["session_id"] != hex::encode(f.subject.session)
            || v["incarnation"] != hex::encode(f.subject.incarnation)
            || v["control_attachment_epoch"] != f.epoch
            || v["protocol"] != json!([3, 0])
            || v["role"] != "data"
            || !fixed_hex(text(&v["data_binding_id"])?, 32)
            || v["data_binding_id"] == "0".repeat(64)
        {
            return Err(invalid());
        }
        let endpoint = text(&v["endpoint"])?.to_owned();
        if endpoint.is_empty() || endpoint.len() > 4096 || endpoint.as_bytes().contains(&0) {
            return Err(invalid());
        }
        let pair_id = hex::encode(sub_custody::random()?);
        let mut hello = v.clone();
        hello.as_object_mut().unwrap().remove("endpoint");
        hello.as_object_mut().unwrap().remove("remaining_ms");
        let (cancel, _) = watch::channel(false);
        let pair = Pair {
            control: control.clone(),
            fingerprint: fingerprint.into(),
            principal: access.principal.clone(),
            profile: profile.into(),
            hello,
            endpoint,
            pair_id: pair_id.clone(),
            end: Instant::now() + Duration::from_millis(ms),
            consumed: false,
            cancel,
        };
        {
            let mut table = self.entries.lock().map_err(|_| invalid())?;
            if !table.contains_key(&control.id) && table.len() >= 64 {
                return Err(denied());
            }
            if let Some(old) = table.get(&control.id) {
                if old.hello["control_attachment_epoch"] == f.epoch
                    && old.hello["data_generation"]
                        .as_u64()
                        .is_some_and(|old| old >= generation)
                {
                    return Err(invalid());
                }
            }
            if let Some(old) = table.insert(control.id.clone(), pair) {
                old.cancel.send_replace(true);
            }
        }
        let mut offer = v.clone();
        offer["endpoint"] = json!(host.data_endpoint);
        offer["pair_id"] = json!(pair_id);
        f.respond(DATA_OFFER, f.epoch, offer)
    }
    fn consume(&self, fingerprint: &str, access: &Access, body: &Value) -> io::Result<Admitted> {
        keys(
            body,
            "host_id namespace_id session_id incarnation control_attachment_epoch data_generation data_binding_id protocol role pair_id",
        )?;
        let pair_id = text(&body["pair_id"])?;
        if !fixed_hex(pair_id, 32) {
            return Err(denied());
        }
        let mut table = self.entries.lock().map_err(|_| invalid())?;
        let pair = table
            .values_mut()
            .find(|p| p.pair_id == pair_id)
            .ok_or_else(denied)?;
        let mut hello = body.clone();
        hello.as_object_mut().unwrap().remove("pair_id");
        if pair.consumed
            || Instant::now() >= pair.end
            || !*pair.control.alive.borrow()
            || pair.fingerprint != fingerprint
            || pair.principal != access.principal
            || !access.profiles.iter().any(|p| p == &pair.profile)
            || pair.hello != hello
        {
            return Err(denied());
        }
        // At most current plus one retiring physical data owner for this route.
        // Its original permit moves into the actual relay, never into a timeout.
        let slot = pair
            .control
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| denied())?;
        pair.consumed = true;
        Ok(Admitted {
            control: pair.control.clone(),
            pair_id: pair.pair_id.clone(),
            hello,
            endpoint: pair.endpoint.clone(),
            end: pair.end,
            cancel: pair.cancel.subscribe(),
            alive: pair.control.alive.subscribe(),
            _slot: slot,
        })
    }
    fn finished(&self, admitted: &Admitted) {
        if let Ok(mut table) = self.entries.lock() {
            if table
                .get(&admitted.control.id)
                .is_some_and(|p| p.pair_id == admitted.pair_id)
            {
                table.remove(&admitted.control.id);
                admitted
                    .control
                    .retire(json!({"data_generation":admitted.hello["data_generation"],
                    "data_binding_id":admitted.hello["data_binding_id"]}));
            }
        }
    }
    pub fn unbind(&self, control: &Control, body: &Value) -> io::Result<()> {
        keys(body, "data_generation data_binding_id")?;
        let mut table = self.entries.lock().map_err(|_| invalid())?;
        if table.get(&control.id).is_some_and(|p| {
            p.hello["data_generation"] == body["data_generation"]
                && p.hello["data_binding_id"] == body["data_binding_id"]
        }) {
            if let Some(pair) = table.remove(&control.id) {
                pair.cancel.send_replace(true);
            }
        }
        Ok(())
    }
}
struct Admitted {
    control: Arc<Control>,
    pair_id: String,
    hello: Value,
    endpoint: String,
    end: Instant,
    cancel: watch::Receiver<bool>,
    alive: watch::Receiver<bool>,
    _slot: tokio::sync::OwnedSemaphorePermit,
}
impl Agent {
    pub async fn serve_data(
        self: Arc<Self>,
        mut tls: Tls,
        pin: String,
        access: Access,
        request: Request,
        mut reply: Value,
        deadline: Instant,
    ) -> io::Result<()> {
        if request.method != "data" {
            return Err(denied());
        }
        let mut admitted = self.pairs.consume(&pin, &access, &request.body)?;
        let mut endpoint = match sub_custody::local_channel::Peer::connect(
            &admitted.endpoint,
            deadline.min(admitted.end),
        )
        .await
        {
            Ok(endpoint) => endpoint,
            Err(error) => {
                self.pairs.finished(&admitted);
                return Err(error);
            }
        };
        let result=async {
            reply["status"]=json!("ok");
            reply["body"]=json!({"host_id":admitted.hello["host_id"],"namespace_id":admitted.hello["namespace_id"],
                "pair_id":admitted.pair_id,"control_attachment_epoch":admitted.hello["control_attachment_epoch"],
                "data_generation":admitted.hello["data_generation"]});
            timeout_at(deadline.min(admitted.end),send(&mut tls,&reply)).await??;
            let mut peer=sub_wire::local::framed(tls,MAX_METADATA);
            let mut native=sub_wire::local::framed(&mut endpoint,MAX_METADATA);
            let first=Frame::decode(timeout_at(admitted.end,peer.try_next()).await??.ok_or_else(invalid)?)?;
            let epoch=admitted.hello["control_attachment_epoch"].as_u64().ok_or_else(invalid)?;
            let subject=Subject::control([text(&admitted.hello["namespace_id"])?,text(&admitted.hello["session_id"])?,
                text(&admitted.hello["incarnation"]) ?])?.data(admitted.hello["data_generation"].as_u64().ok_or_else(invalid)?)?;
            if first.kind!=HELLO || first.request!=1 || first.epoch!=epoch || first.subject!=subject
                || first.value()?!=&admitted.hello { return Err(denied()); }
            let hello_context=*first.context();
            timeout_at(admitted.end,native.send(first.into_packet())).await??;
            let ready=Frame::decode(timeout_at(admitted.end,native.try_next()).await??.ok_or_else(invalid)?)?;
            let mut expected=admitted.hello.clone(); expected["ready"]=json!(true);
            if ready.kind!=ATTACHED || ready.request!=1 || ready.epoch!=epoch || ready.subject!=subject || ready.context()!=&hello_context || ready.value()?!=&expected { return Err(invalid()); }
            timeout_at(admitted.end,peer.send(ready.into_packet())).await??;
            peer.codec_mut().set_maximum(MAX_DATA); native.codec_mut().set_maximum(MAX_DATA);
            let mut sequence=1_u64;
            let mut pending:Option<(u64,[u8;48],u8,Instant)>=None;
            loop {
                let until=pending.map(|p|p.3).unwrap_or_else(||Instant::now()+Duration::from_secs(3600));
                tokio::select! {
                    biased;
                    _=tokio::time::sleep_until(until), if pending.is_some()=>return Err(io::ErrorKind::TimedOut.into()),
                    _=admitted.cancel.changed()=>return Ok(()),
                    _=admitted.alive.changed()=>return Ok(()),
                    incoming=peer.try_next(), if pending.is_none()=>{
                        let Some(bytes)=incoming? else { return Ok(()); };
                        let frame=Frame::decode(bytes)?;
                        sequence=sequence.checked_add(1).ok_or_else(invalid)?;
                        if frame.request!=sequence || frame.epoch!=epoch || frame.subject!=subject
                            || !matches!(frame.kind,WRITE|CLOSE_STDIN|OP_STATUS|CREDIT|ACK) { return Err(denied()); }
                        let end=Instant::now()+IO;
                        pending=Some((frame.request,*frame.context(),frame.kind,end));
                        timeout_at(end,native.send(frame.into_packet())).await??;
                    },
                    incoming=native.try_next(), if pending.is_some()=>{
                        let Some(bytes)=incoming? else { return Ok(()); };
                        let frame=Frame::decode(bytes)?;
                        let (request,context,kind,end)=pending.ok_or_else(invalid)?;
                        if frame.request!=request || frame.context()!=&context || frame.epoch!=epoch || frame.subject!=subject { return Err(invalid()); }
                        if !((kind==CREDIT && matches!(frame.kind,OUTPUT|STREAM_END|GAP|REPLY))
                            || (kind!=CREDIT && frame.kind==REPLY)) {return Err(invalid());}
                        if kind==CREDIT && frame.kind==REPLY && frame.value()?["status"]!="error" {return Err(invalid());}
                        timeout_at(end,peer.send(frame.into_packet())).await??;
                        pending=None;
                    }
                }
            }
        }.await;
        // Revoke only this exact association immediately; physical disposal
        // retains its original route and connection permits until completion.
        self.pairs.finished(&admitted);
        endpoint.begin_retirement();
        std::future::poll_fn(|cx| endpoint.poll_retired(cx)).await?;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn access() -> Access {
        Access {
            principal: "operator".into(),
            rights: vec!["direct".into()],
            profiles: vec!["worker".into()],
            namespaces: vec!["aa".repeat(16)],
        }
    }
    fn host() -> Host {
        serde_json::from_value(json!({"control_listen":"127.0.0.1:1",
        "data_listen":"127.0.0.1:2","data_endpoint":"tls://127.0.0.1:2","direct_guardian":null,
        "host_id":"host","ca":"","cert":"","key":"","profiles":{},"clients":{},"namespaces":{}}))
        .unwrap()
    }
    fn setup() -> (Table, Arc<Control>, Access) {
        let access = access();
        let clients = BTreeMap::from([("fingerprint".into(), access.clone())]);
        let budgets = admission::Budgets::new(&clients);
        let control = Control::new(budgets.route(&access.principal, false).unwrap()).unwrap();
        (Table::default(), control, access)
    }
    fn offer(
        table: &Table,
        control: &Arc<Control>,
        access: &Access,
        generation: u64,
    ) -> io::Result<Value> {
        let subject = Subject::control([&"aa".repeat(16), &"bb".repeat(16), &"cc".repeat(16)])?;
        let body = json!({"host_id":"host","namespace_id":"aa".repeat(16),"session_id":"bb".repeat(16),
            "incarnation":"cc".repeat(16),"control_attachment_epoch":7,"data_generation":generation,
            "data_binding_id":format!("{generation:064x}"),"endpoint":"/original/private-data",
            "protocol":[3,0],"role":"data","remaining_ms":1000});
        let packet = Frame::encode_context(
            DATA_OFFER,
            3,
            7,
            subject,
            &serde_json::to_vec(&body)?,
            &[1; 48],
        )?;
        let native = Frame::decode(packet)?;
        let forwarded = Frame::decode(table.offer(
            control,
            "fingerprint",
            access,
            "worker",
            &native,
            &host(),
        )?)?;
        let mut hello = forwarded.value()?.clone();
        hello.as_object_mut().unwrap().remove("endpoint");
        hello.as_object_mut().unwrap().remove("remaining_ms");
        Ok(hello)
    }
    #[tokio::test(start_paused = true)]
    async fn exact_original_credential_scope_and_one_use_are_required() -> io::Result<()> {
        let (table, control, access) = setup();
        let hello = offer(&table, &control, &access, 1)?;
        assert!(
            table
                .consume("rotated-fingerprint", &access, &hello)
                .is_err()
        );
        let mut wrong = access.clone();
        wrong.principal = "other".into();
        assert!(table.consume("fingerprint", &wrong, &hello).is_err());
        wrong = access.clone();
        wrong.profiles.clear();
        assert!(table.consume("fingerprint", &wrong, &hello).is_err());
        for (key, value) in [
            ("host_id", json!("other")),
            ("namespace_id", json!("ee".repeat(16))),
            ("session_id", json!("ee".repeat(16))),
            ("incarnation", json!("ee".repeat(16))),
            ("control_attachment_epoch", json!(8)),
            ("data_generation", json!(2)),
            ("data_binding_id", json!("ee".repeat(32))),
            ("protocol", json!([2, 0])),
            ("role", json!("control")),
        ] {
            let mut forged = hello.clone();
            forged[key] = value;
            assert!(
                table.consume("fingerprint", &access, &forged).is_err(),
                "accepted {key}"
            );
        }
        let original = table.consume("fingerprint", &access, &hello)?;
        assert!(table.consume("fingerprint", &access, &hello).is_err());
        assert_eq!(original.end, table.entries.lock().unwrap()[&control.id].end);
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn current_and_retiring_owners_share_capacity_and_stale_eof_cannot_remove_current()
    -> io::Result<()> {
        let (table, control, access) = setup();
        let first = table.consume(
            "fingerprint",
            &access,
            &offer(&table, &control, &access, 1)?,
        )?;
        let second = table.consume(
            "fingerprint",
            &access,
            &offer(&table, &control, &access, 2)?,
        )?;
        assert!(*first.cancel.borrow());
        assert_eq!(control.slots.available_permits(), 0);
        let third_offer = offer(&table, &control, &access, 3)?;
        assert!(*second.cancel.borrow());
        assert!(table.consume("fingerprint", &access, &third_offer).is_err());
        table.finished(&first);
        assert!(control.take_retirement()?.is_none());
        assert_eq!(
            table.entries.lock().unwrap()[&control.id].hello["data_generation"],
            3
        );
        drop(first);
        let third = table.consume("fingerprint", &access, &third_offer)?;
        table.finished(&second);
        assert!(control.take_retirement()?.is_none());
        table.finished(&third);
        assert_eq!(control.take_retirement()?.unwrap()["data_generation"], 3);
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn repeated_offer_and_other_traffic_do_not_extend_the_original_end() -> io::Result<()> {
        let (table, control, access) = setup();
        let hello = offer(&table, &control, &access, 1)?;
        let original_end = table.entries.lock().unwrap()[&control.id].end;
        tokio::time::advance(Duration::from_millis(800)).await;
        assert!(offer(&table, &control, &access, 1).is_err());
        assert_eq!(table.entries.lock().unwrap()[&control.id].end, original_end);
        tokio::time::advance(Duration::from_millis(201)).await;
        assert!(table.consume("fingerprint", &access, &hello).is_err());
        Ok(())
    }
}
