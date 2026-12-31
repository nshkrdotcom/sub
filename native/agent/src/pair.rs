//! Volatile transport association. Native custody repeats the epoch/generation
//! fence; neither this table nor a data peer can acquire or renew a workload.
use super::*;
use std::sync::{Mutex, atomic::{AtomicU8, Ordering}};
use tokio::sync::{Notify, watch};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Retirement {
    pub generation: u64,
    pub binding: String,
}
pub(super) struct Binding {
    pub pair_id: String,
    pub control: String,
    pub pin: String,
    pub principal: String,
    pub profile: String,
    pub subject: Subject,
    pub epoch: u64,
    pub offer: Value,
    pub endpoint: String,
    pub end: Instant,
    state: AtomicU8, // 0: offered, 1: physically owned, 2: disposed
    cancel: watch::Sender<bool>,
    retired: Notify,
    pub unbind: watch::Sender<Option<Retirement>>,
}
impl Binding {
    pub fn token(&self) -> Retirement {
        Retirement { generation: self.subject.generation,
            binding: self.offer["data_binding_id"].as_str().expect("validated binding").into() }
    }
    pub fn cancellation(&self) -> watch::Receiver<bool> { self.cancel.subscribe() }
    pub fn cancel(&self) {
        self.cancel.send_replace(true);
        // An unconsumed offer has no physical data resource to await.
        if self.state.compare_exchange(0,2,Ordering::AcqRel,Ordering::Acquire).is_ok() {
            self.retired.notify_waiters();
        }
    }
    pub fn finish(&self) {
        self.state.store(2,Ordering::Release);
        self.retired.notify_waiters();
    }
    pub fn disposed(&self) -> bool { self.state.load(Ordering::Acquire) == 2 }
    pub async fn wait(&self) {
        loop {
            let notified = self.retired.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.disposed() { return; }
            notified.await;
        }
    }
}
struct Slot { current: Option<Arc<Binding>>, retiring: Option<Arc<Binding>> }
#[derive(Default)]
pub(super) struct Pairs(Mutex<BTreeMap<String, Slot>>);
impl Pairs {
    pub fn may_offer(&self, control: &str) -> io::Result<bool> {
        let table = self.0.lock().map_err(|_| invalid())?;
        Ok(table.get(control).is_none_or(|slot| slot.retiring.as_ref().is_none_or(|old| old.disposed())))
    }
    pub fn install(&self, control: &str, pin: &str, access: &Access, profile: &str,
        frame: &Frame, endpoint: &str, unbind: &watch::Sender<Option<Retirement>>,
        original_end: Instant) -> io::Result<Value> {
        let native = frame.value()?;
        keys(native,"control_attachment_epoch data_binding_id data_generation endpoint host_id incarnation namespace_id protocol remaining_ms role session_id")?;
        let generation = native["data_generation"].as_u64().filter(|n| *n > 0).ok_or_else(invalid)?;
        let subject = frame.subject.data(generation)?;
        let remaining = native["remaining_ms"].as_u64().filter(|n|(1..=10_000).contains(n)).ok_or_else(invalid)?;
        let ticket = text(&native["data_binding_id"])?;
        if frame.epoch == 0 || native["control_attachment_epoch"] != frame.epoch
            || native["namespace_id"] != hex::encode(subject.namespace)
            || native["session_id"] != hex::encode(subject.session)
            || native["incarnation"] != hex::encode(subject.incarnation)
            || native["protocol"] != json!([3,0]) || native["role"] != "data"
            || !fixed_hex(ticket,32) || ticket == "0".repeat(64) { return Err(invalid()); }
        let local = text(&native["endpoint"])?;
        if local.is_empty() || local.len() > 4096 || local.as_bytes().contains(&0) { return Err(invalid()); }
        let pair_id = hex::encode(sub_custody::random()?);
        let (cancel,_) = watch::channel(false);
        let binding = Arc::new(Binding { pair_id:pair_id.clone(), control:control.into(), pin:pin.into(),
            principal:access.principal.clone(), profile:profile.into(), subject, epoch:frame.epoch,
            offer:native.clone(), endpoint:local.into(), end:original_end.min(Instant::now()+Duration::from_millis(remaining)),
            state:AtomicU8::new(0), cancel, retired:Notify::new(), unbind:unbind.clone() });
        if binding.end <= Instant::now() { return Err(io::ErrorKind::TimedOut.into()); }
        let mut table = self.0.lock().map_err(|_| invalid())?;
        if !table.contains_key(control) && table.len() >= 64 { return Err(io::ErrorKind::WouldBlock.into()); }
        let slot = table.entry(control.into()).or_insert(Slot { current:None,retiring:None });
        if slot.retiring.as_ref().is_some_and(|old| !old.disposed()) { return Err(io::ErrorKind::WouldBlock.into()); }
        slot.retiring = slot.current.take();
        if let Some(old) = &slot.retiring { old.cancel(); }
        slot.current = Some(binding);
        let mut offer=native.clone();
        offer["endpoint"]=endpoint.into(); offer["pair_id"]=pair_id.into();
        Ok(offer)
    }
    pub fn claim(&self, pin: &str, access: &Access, body: &Value) -> io::Result<Arc<Binding>> {
        keys(body,"control_attachment_epoch data_binding_id data_generation host_id incarnation namespace_id pair_id protocol role session_id")?;
        let pair=text(&body["pair_id"])?;
        let table=self.0.lock().map_err(|_|invalid())?;
        let binding=table.values().filter_map(|slot|slot.current.as_ref())
            .find(|binding|binding.pair_id == pair).ok_or_else(denied)?;
        let mut expected=binding.offer.clone();
        expected.as_object_mut().unwrap().remove("endpoint");
        expected.as_object_mut().unwrap().remove("remaining_ms");
        expected["pair_id"]=binding.pair_id.clone().into();
        if binding.pin != pin || binding.principal != access.principal || !access.profiles.contains(&binding.profile)
            || *body != expected || Instant::now() >= binding.end || *binding.cancel.borrow()
            || binding.state.compare_exchange(0,1,Ordering::AcqRel,Ordering::Acquire).is_err() {
            return Err(denied());
        }
        Ok(binding.clone())
    }
    pub fn data_ended(&self, binding: &Binding) -> io::Result<()> {
        let mut table=self.0.lock().map_err(|_|invalid())?;
        if let Some(slot)=table.get_mut(&binding.control) {
            if slot.current.as_ref().is_some_and(|current| current.pair_id == binding.pair_id
                && current.epoch == binding.epoch && current.subject == binding.subject) {
                binding.unbind.send_replace(Some(binding.token()));
            }
        }
        Ok(())
    }
    pub fn close(&self, control: &str) -> io::Result<Vec<Arc<Binding>>> {
        let removed=self.0.lock().map_err(|_|invalid())?.remove(control);
        let mut bindings=Vec::with_capacity(2);
        if let Some(slot)=removed {
            for binding in [slot.current,slot.retiring].into_iter().flatten() {
                binding.cancel(); bindings.push(binding);
            }
        }
        Ok(bindings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn offer(generation:u64)->io::Result<Frame> {
        let subject=Subject::control([&"01".repeat(16),&"02".repeat(16),&"03".repeat(16)])?;
        Frame::decode(Frame::encode_context(DATA_OFFER,4,1,subject,&encode_json(&json!({
            "control_attachment_epoch":1,"data_binding_id":"04".repeat(32),"data_generation":generation,
            "endpoint":"/private/data","host_id":"host","incarnation":"03".repeat(16),
            "namespace_id":"01".repeat(16),"protocol":[3,0],"remaining_ms":1000,"role":"data","session_id":"02".repeat(16)}))?,&[1;48])?)
    }
    #[test]
    fn credential_role_generation_replay_and_late_eof_are_fenced()->io::Result<()> {
        let pairs=Pairs::default();
        let access=Access { principal:"operator".into(),rights:vec!["direct".into()],profiles:vec!["worker".into()],namespaces:vec!["01".repeat(16)] };
        let (unbind,rx)=watch::channel(None);
        let public=pairs.install("control","pin",&access,"worker",&offer(1)?,"tls://host:2",&unbind,Instant::now()+IO)?;
        let mut hello=public.clone();
        hello.as_object_mut().unwrap().remove("endpoint");hello.as_object_mut().unwrap().remove("remaining_ms");
        assert!(pairs.claim("rotated",&access,&hello).is_err());
        for key in ["role","data_generation","control_attachment_epoch","pair_id"] {
            let mut wrong=hello.clone(); wrong[key]=json!("wrong");
            assert!(pairs.claim("pin",&access,&wrong).is_err());
        }
        let old=pairs.claim("pin",&access,&hello)?;
        assert!(pairs.claim("pin",&access,&hello).is_err());
        let new=pairs.install("control","pin",&access,"worker",&offer(2)?,"tls://host:2",&unbind,Instant::now()+IO)?;
        assert!(!pairs.may_offer("control")?);
        pairs.data_ended(&old)?;
        assert!(rx.borrow().is_none());
        assert_ne!(new["pair_id"],public["pair_id"]);
        old.finish(); assert!(pairs.may_offer("control")?);
        assert_eq!(pairs.close("control")?.len(),2);
        Ok(())
    }
}
