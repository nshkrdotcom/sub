//! Authenticated role-separated transport gateway. Native helpers retain all
//! acquisition, lease and original-scope custody authority.
#[cfg(feature = "independent")]
mod control;
#[cfg(feature = "direct")]
mod direct;
#[cfg(feature = "direct")]
mod helper;
mod profile;
mod pair;
mod relay;
mod data;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{SinkExt,TryStreamExt,StreamExt};
use serde::Deserialize;
use serde_json::{Value,json};
use sha2::{Digest,Sha256};
use std::{collections::BTreeMap,env,fs,io,path::PathBuf,sync::{Arc,Mutex},time::Duration};
#[cfg(feature = "independent")]
use sub_independent::{bootstrap,handshake};
use sub_wire::*;
use tokio::{io::{AsyncReadExt,AsyncWriteExt},net::{TcpListener,TcpStream},
    sync::{Semaphore,OwnedSemaphorePermit},time::{Instant,timeout,timeout_at}};
use tokio_rustls::{TlsAcceptor,rustls::{RootCertStore,ServerConfig,
    pki_types::{CertificateDer,PrivateKeyDer,pem::PemObject},server::WebPkiClientVerifier},server::TlsStream};
const LIMIT:usize=512*1024;
const IO:Duration=Duration::from_secs(5);
const CONTROL_ALPN:&[u8]=b"sub-agent-control/2";
const DATA_ALPN:&[u8]=b"sub-agent-data/2";
const CHARGE:u32=1024*1024;
fn hash(data:&[u8])->String { hex::encode(Sha256::digest(data)) }
fn bounded_file(path:&PathBuf,limit:u64)->io::Result<io::Take<fs::File>> {
    if !path.is_absolute(){return Err(invalid());}
    let file=fs::File::open(path)?;let metadata=file.metadata()?;
    if !metadata.is_file() || metadata.len()>limit {return Err(invalid());}
    Ok(io::Read::take(file,limit+1))
}
fn verified_profile(path:&PathBuf,digest:&str)->io::Result<Vec<u8>> {
    let mut bytes=Vec::new();io::Read::read_to_end(&mut bounded_file(path,LIMIT as u64)?,&mut bytes)?;
    if bytes.len()>LIMIT || hash(&bytes)!=digest{return Err(invalid());}Ok(bytes)
}
fn verified(path:&PathBuf,digest:&str)->io::Result<()> {verify_contents(bounded_file(path,128*1024*1024)?,digest)}
fn verify_contents(mut file:io::Take<fs::File>,digest:&str)->io::Result<()> {
    let mut sha=Sha256::new();io::copy(&mut file,&mut sha)?;
    if file.limit()==0 || hex::encode(sha.finalize())!=digest{return Err(invalid());}Ok(())
}
#[derive(Clone,Deserialize)]
#[serde(deny_unknown_fields)]
struct File {path:PathBuf,sha256:String}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Host {
    control_listen:std::net::SocketAddr,data_listen:std::net::SocketAddr,data_endpoint:String,
    host_id:String,ca:PathBuf,cert:PathBuf,key:PathBuf,
    profiles:BTreeMap<String,File>,clients:BTreeMap<String,Access>,
    direct_helpers:BTreeMap<String,File>,
    #[cfg(feature="independent")]
    namespaces:BTreeMap<String,Installation>,
    #[cfg(not(feature="independent"))]
    namespaces:BTreeMap<String,serde::de::IgnoredAny>,
}
#[cfg(feature="independent")]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Installation {guardian:File,dir:PathBuf,audit_dir:PathBuf,principal:String,retired:bool}
#[derive(Clone,Deserialize)]
#[serde(deny_unknown_fields)]
struct Access {principal:String,rights:Vec<String>,profiles:Vec<String>,namespaces:Vec<String>}
struct RouteCharge {_route:OwnedSemaphorePermit,_principal:OwnedSemaphorePermit,principal:String}
struct Debt {_charge:RouteCharge,subject:Subject,reason:&'static str}
struct Agent {
    host:Host,id:String,routes:Arc<Semaphore>,principals:BTreeMap<String,Arc<Semaphore>>,
    ordinary:Arc<Semaphore>,control:Arc<Semaphore>,bytes:Arc<Semaphore>,progress_bytes:Arc<Semaphore>,
    data_bytes:Arc<Semaphore>,pairs:pair::Pairs,debt:Mutex<BTreeMap<String,Debt>>,
    #[cfg(test)] authorization_barrier:Option<Arc<AuthorizationBarrier>>,
}
struct Admission {_connection:OwnedSemaphorePermit,_bytes:OwnedSemaphorePermit}
impl Agent {
    fn new(host:Host)->io::Result<Self> {
        let principals=host.clients.values().map(|access|(access.principal.clone(),Arc::new(Semaphore::new(16)))).collect();
        Ok(Self {host,id:hex::encode(&sub_custody::random()?[..16]),routes:Arc::new(Semaphore::new(64)),principals,
            ordinary:Arc::new(Semaphore::new(24)),control:Arc::new(Semaphore::new(8)),
            bytes:Arc::new(Semaphore::new(24*1024*1024)),progress_bytes:Arc::new(Semaphore::new(8*1024*1024)),
            data_bytes:Arc::new(Semaphore::new(32*1024*1024)),pairs:pair::Pairs::default(),debt:Mutex::new(BTreeMap::new()),
            #[cfg(test)] authorization_barrier:None})
    }
    fn route_charge(&self,access:&Access)->io::Result<RouteCharge> {
        let route=self.routes.clone().try_acquire_owned().map_err(|_|io::ErrorKind::WouldBlock)?;
        let principal=self.principals.get(&access.principal).ok_or_else(denied)?.clone()
            .try_acquire_owned().map_err(|_|io::ErrorKind::WouldBlock)?;
        Ok(RouteCharge {_route:route,_principal:principal,principal:access.principal.clone()})
    }
    fn retain_debt(&self,id:String,subject:Subject,charge:RouteCharge,reason:&'static str) {
        // At most 64 retained objects exist because each retains its original
        // global/per-principal admission. No oldest-debt eviction is permitted.
        let mut debt=self.debt.lock().expect("route debt owner");
        assert!(debt.len()<64 && !debt.contains_key(&id));
        debt.insert(id,Debt {_charge:charge,subject,reason});
    }
    fn resource_snapshot(&self,access:&Access)->io::Result<Value> {
        let debt=self.debt.lock().map_err(|_|invalid())?;
        let rows:Vec<_>=debt.iter().filter(|(_,entry)|entry._charge.principal==access.principal)
            .map(|(route,entry)|json!({"route_id":route,"namespace_id":hex::encode(entry.subject.namespace),
                "session_id":hex::encode(entry.subject.session),"incarnation":hex::encode(entry.subject.incarnation),
                "reason":entry.reason,"disposition":"unresolved_admission_retained"})).collect();
        Ok(json!({"route_limit":64,"charged_routes":64-self.routes.available_permits(),
            "principal_limit":16,"principal_charged":16-self.principals.get(&access.principal).ok_or_else(denied)?.available_permits(),
            "original_debt":rows}))
    }
}
type Tls=TlsStream<TcpStream>;
fn main()->io::Result<()> {
    let arguments:Vec<_>=env::args().skip(1).collect();
    if arguments.as_slice()==["version"] || arguments.as_slice()==["version","--await-receipt"] {
        use std::io::{Read,Write};
        writeln!(io::stdout(),"sub-agent {} agent 2.0 protocol {}.{}",env!("CARGO_PKG_VERSION"),PROTOCOL_MAJOR,PROTOCOL_MINOR)?;
        io::stdout().flush()?;if arguments.len()==2{io::stdin().read_exact(&mut[0])?;}return Ok(());
    }
    if arguments.len()!=1{return Err(invalid());}
    let config=PathBuf::from(&arguments[0]);
    let mut bytes=Vec::new();io::Read::read_to_end(&mut bounded_file(&config,LIMIT as u64)?,&mut bytes)?;
    let host:Host=serde_json::from_value(parse_control(&bytes,LIMIT,32)?)?;
    if host.host_id.is_empty() || host.host_id.len()>256 || host.control_listen==host.data_listen
        || host.profiles.len()>128 || host.clients.len()>256 || host.clients.is_empty()
        || host.profiles.contains_key("local-explicit") || host.data_endpoint.len()>256
        || host.data_endpoint.strip_prefix("tls://").and_then(|endpoint|endpoint.parse::<std::net::SocketAddr>().ok()).is_none()
        || host.direct_helpers.keys().any(|key|!matches!(key.as_str(),"full"|"lean")) {return Err(invalid());}
    #[cfg(not(feature="independent"))]
    if !host.namespaces.is_empty(){return Err(denied());}
    #[cfg(not(feature="direct"))]
    if !host.direct_helpers.is_empty(){return Err(denied());}
    for (pin,access) in &host.clients {
        if !fixed_hex(pin,32) || access.principal.is_empty() || access.principal.len()>256
            || access.rights.len()>16 || access.profiles.len()>128 || access.namespaces.len()>128
            || access.profiles.iter().any(|profile|!host.profiles.contains_key(profile))
            || access.namespaces.iter().any(|ns|!fixed_hex(ns,16)||ns==&"0".repeat(32)) {return Err(invalid());}
    }
    #[cfg(feature="independent")]
    let mut locks=Vec::new();
    #[cfg(feature="independent")]
    for (ns,installation) in &host.namespaces {
        verified(&installation.guardian.path,&installation.guardian.sha256)?;
        if installation.principal.is_empty() || installation.principal=="local" || installation.principal.len()>256
            || !fixed_hex(ns,16) || ns==&"0".repeat(32){return Err(denied());}
        bootstrap::check_installation(&installation.dir,&installation.audit_dir,ns,&installation.guardian.sha256)?;
        let lock=fs::OpenOptions::new().create(true).truncate(false).write(true)
            .open(installation.dir.with_file_name(format!("{ns}.agent.lock")))?;
        lock.try_lock().map_err(io::Error::other)?;locks.push(lock);
    }
    for (name,file) in &host.profiles {
        if name.is_empty() || name.len()>256{return Err(invalid());}
        verified_profile(&file.path,&file.sha256)?;
    }
    for helper in host.direct_helpers.values(){verified(&helper.path,&helper.sha256)?;}
    let mut roots=RootCertStore::empty();
    for certificate in CertificateDer::pem_file_iter(&host.ca).map_err(io::Error::other)? {
        roots.add(certificate.map_err(io::Error::other)?).map_err(io::Error::other)?;
    }
    #[expect(deprecated,reason="The pinned OTP TLS peer uses classical key exchange; this target provisions ring.")]
    let provider=Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let verifier=WebPkiClientVerifier::builder_with_provider(Arc::new(roots),provider.clone()).build().map_err(io::Error::other)?;
    let certificates=CertificateDer::pem_file_iter(&host.cert).map_err(io::Error::other)?.collect::<Result<Vec<_>,_>>().map_err(io::Error::other)?;
    let key=PrivateKeyDer::from_pem_file(&host.key).map_err(io::Error::other)?;
    let mut control=ServerConfig::builder_with_provider(provider).with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
        .map_err(io::Error::other)?.with_client_cert_verifier(verifier).with_single_cert(certificates,key).map_err(io::Error::other)?;
    control.alpn_protocols=vec![CONTROL_ALPN.to_vec()];
    let mut data=control.clone();data.alpn_protocols=vec![DATA_ALPN.to_vec()];
    let agent=Arc::new(Agent::new(host)?);
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?.block_on(async move {
        let control_listener=TcpListener::bind(agent.host.control_listen).await?;
        let data_listener=TcpListener::bind(agent.host.data_listen).await?;
        println!("sub-agent ready {} {}",control_listener.local_addr()?,data_listener.local_addr()?);
        tokio::try_join!(listen(agent.clone(),control_listener,TlsAcceptor::from(Arc::new(control)),false),
            listen(agent,data_listener,TlsAcceptor::from(Arc::new(data)),true))?;
        Ok(())
    })
}
async fn listen(agent:Arc<Agent>,listener:TcpListener,accept:TlsAcceptor,data:bool)->io::Result<()> {
    let active=Arc::new(Semaphore::new(64));
    let handshakes=Arc::new(Semaphore::new(16));
    let reserved=Arc::new(Semaphore::new(if data{0}else{8}));
    loop {
        let (socket,_)=listener.accept().await?;
        let Ok(connection)=active.clone().try_acquire_owned() else {continue;};
        // Reserve the handshake and bytes as one transaction. A free ordinary
        // handshake does not imply free ordinary bytes after live admissions.
        let normal=handshakes.clone().try_acquire_owned().ok().and_then(|slot| {
            let pool=if data{&agent.data_bytes}else{&agent.bytes};
            pool.clone().try_acquire_many_owned(CHARGE).ok().map(|bytes|(slot,bytes))
        });
        let (handshake,bytes,progress)=if let Some((slot,bytes))=normal {(slot,bytes,false)}else{
            if data{continue;}
            let Ok(slot)=reserved.clone().try_acquire_owned() else{continue;};
            let Ok(bytes)=agent.progress_bytes.clone().try_acquire_many_owned(CHARGE) else{continue;};
            (slot,bytes,true)
        };
        let admission=Admission {_connection:connection,_bytes:bytes};
        let (agent,accept)=(agent.clone(),accept.clone());
        tokio::spawn(async move {
            let _admission=admission;
            if let Ok(Ok(tls))=timeout(IO,accept.accept(socket)).await {
                drop(handshake);
                let _=agent.serve(tls,progress,data).await;
            }
        });
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    v: u8,
    kind: String,
    method: String,
    trace: Value,
    call_id: String,
    budget_ms: u64,
    body: Value,
}
fn count(v: &Value) -> usize {
    1 + match v {
        Value::Array(a) => a.iter().map(count).sum(),
        Value::Object(m) => m.values().map(count).sum(),
        _ => 0,
    }
}
fn text(v: &Value) -> io::Result<&str> {
    v.as_str().ok_or_else(invalid)
}
fn id(v: &Value) -> io::Result<&str> {
    let s = text(v)?;
    if !fixed_hex(s, 16) || s == "00000000000000000000000000000000" {
        return Err(invalid());
    }
    Ok(s)
}
fn keys(v: &Value, names: &str) -> io::Result<()> {
    if v.as_object().is_some_and(|m| {
        m.len() == names.split_whitespace().count()
            && names.split_whitespace().all(|s| m.contains_key(s))
    }) {
        Ok(())
    } else {
        Err(invalid())
    }
}
fn denied() -> io::Error {
    io::ErrorKind::PermissionDenied.into()
}
async fn send(tls: &mut Tls, reply: &Value) -> io::Result<()> {
    let data = serde_json::to_vec(reply)?;
    if data.len() > LIMIT {
        return Err(invalid());
    }
    timeout(IO, async {
        tls.write_u32(data.len() as u32).await?;
        tls.write_all(&data).await?;
        tls.flush().await
    })
    .await?
}
fn management_budget(ms: u64) -> bool {
    (1..=60_000).contains(&ms)
}

#[cfg(test)]
struct AuthorizationBarrier {entered:tokio::sync::mpsc::Sender<()>,resume:Mutex<std::sync::mpsc::Receiver<()>>}
impl Agent {
    async fn serve(self:Arc<Self>,mut tls:Tls,reserved:bool,data:bool)->io::Result<()> {
        let session=tls.get_ref().1;
        if session.alpn_protocol()!=Some(if data{DATA_ALPN}else{CONTROL_ALPN}) {return Err(denied());}
        let pin=hash(session.peer_certificates().and_then(|list|list.first()).ok_or_else(denied)?.as_ref());
        let access=self.host.clients.get(&pin).ok_or_else(denied)?.clone();
        let setup_end=Instant::now()+IO;
        let len=timeout_at(setup_end,tls.read_u32()).await?? as usize;
        let received=Instant::now();
        let maximum=if data{MAX_METADATA}else{LIMIT};
        if len==0 || len>maximum{return Err(invalid());}
        let mut bytes=vec![0;len];timeout_at(setup_end,tls.read_exact(&mut bytes)).await??;
        let value=parse_control(&bytes,maximum,32)?;
        if count(&value)>16384{return Err(invalid());}
        let r:Request=serde_json::from_value(value)?;
        keys(&r.trace,"trace_id span_id parent_span_id")?;id(&r.trace["trace_id"])?;
        for key in ["span_id","parent_span_id"] {
            if key=="parent_span_id" && r.trace[key].is_null(){continue;}
            let value=text(&r.trace[key])?;
            if !fixed_hex(value,8)||value=="0000000000000000"{return Err(invalid());}
        }
        if r.v!=2 || r.kind!="request" || !fixed_hex(&r.call_id,16) || r.call_id=="0".repeat(32)
            || !management_budget(r.budget_ms) || data!=(r.method=="data") {return Err(invalid());}
        let end=received+Duration::from_millis(r.budget_ms);
        let mut response=json!({"v":2,"kind":"reply","trace":r.trace,"method":r.method,"call_id":r.call_id});
        if data {return self.data(tls,&pin,&access,r.body,response,end).await;}
        #[cfg(feature="direct")]
        if r.method=="direct" || r.method=="direct_plan" {
            if reserved{return Err(denied());}
            return self.direct(tls,&pin,&access,&r.method,r.body,response,end).await;
        }
        #[cfg(not(feature="independent"))]
        { Err(denied()) }
        #[cfg(feature="independent")]
        {
            let progress=matches!(r.method.as_str(),"inspect"|"reclaim"|"admission"|"resume_maintenance");
            if reserved&&!progress{return Err(io::ErrorKind::WouldBlock.into());}
            let pool=if progress{&self.control}else{&self.ordinary};
            let slot=pool.clone().try_acquire_owned().map_err(|_|io::ErrorKind::WouldBlock)?;
            let byte_pool=if progress{&self.progress_bytes}else{&self.bytes};
            let credit=byte_pool.clone().try_acquire_many_owned(CHARGE).map_err(|_|io::ErrorKind::WouldBlock)?;
            let this=self.clone();let body=r.body.clone();let method=r.method.clone();let rights=access.clone();
            let job=tokio::spawn(async move {
                let _held=(slot,credit);
                if Instant::now()>=end{return Err(io::ErrorKind::TimedOut.into());}
                this.control(&rights,&method,&body,end).await
            });
            let result=timeout_at(end,job).await.map_err(io::Error::other)
                .and_then(|result|result.map_err(io::Error::other)).and_then(|result|result);
            match result {
                Ok((body,None))=>{response["status"]="ok".into();response["body"]=body;send(&mut tls,&response).await},
                Ok((mut body,Some((endpoint,authority))))=>{
                    let b=&r.body;let anchor=&b["anchor"];
                    let mut route=relay::Route{id:hex::encode(sub_custody::random()?),pin,access:access.clone(),
                        profile:text(&anchor["profile_id"])?.into(),subject:Subject::control([
                            id(&anchor["namespace_id"])?,id(&anchor["session_id"])?,id(&anchor["generation"]) ?])?,
                        epoch:0,next:3,claim:b.clone(),direct_spec:None,startup_end:end};
                    let charge=self.route_charge(&access)?;
                    let attached=handshake(&endpoint,&authority,text(&b["mode"])?,
                        b["expected_epoch"].as_str().map(str::to_owned),Some(id(&b["attach_id"])?.into()),end).await;
                    let (mut input,mut output,attached,retirement)=match attached{
                        Ok(value)=>value,
                        // handshake returns errors only after original carrier
                        // retirement. No native workload is owned by this route.
                        Err(error)=>{drop(charge);return Err(error);}
                    };
                    let result=async{
                        let epoch=text(&attached["attachment_epoch"])?.parse::<u64>().map_err(|_|invalid())?;
                        route.epoch=epoch;body["attachment_epoch"]=epoch.to_string().into();
                        response["status"]="ok".into();response["body"]=body;
                        send(&mut tls,&response).await?;
                        self.clone().relay(tls,&mut input,&mut output,&mut route,&mut relay::Evidence::default()).await
                    }.await;
                    drop(input);drop(output);
                    let disposed=retirement.finish().await;
                    let pairs=self.pairs.close(&route.id);
                    if let Ok(bindings)=&pairs{for binding in bindings{binding.wait().await;}}
                    if disposed.is_err()||pairs.is_err(){self.retain_debt(route.id,route.subject,charge,"independent_transport_disposal_unresolved");}
                    else{drop(charge);}
                    disposed?;pairs?;result
                },
                Err(error)=>{
                    let endpoint_refused=error.get_ref().is_some_and(|error|error.is::<control::EndpointRefused>());
                    let (status,code,retry,detail)=if endpoint_refused {
                        ("rejected","invalid_spec","never",json!({"effect":"not_reserved_by_attempt","reason":"invalid_endpoint"}))
                    }else{let (status,code,retry)=match error.kind(){
                        io::ErrorKind::PermissionDenied=>("rejected","unauthorized","never"),
                        io::ErrorKind::WouldBlock=>("rejected","busy","safe"),
                        io::ErrorKind::QuotaExceeded=>("rejected","quota_exceeded","safe"),
                        _=>("unknown","outcome_unknown","reconcile")};(status,code,retry,json!({}))};
                    response["status"]=status.into();response["error"]=json!({"code":code,"stage":r.method,"retry":retry,"detail":detail});
                    send(&mut tls,&response).await
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn control_and_identity_are_closed() {
        assert!(parse_control(br#"{"budget_ms":1,"budget_ms":2}"#, LIMIT, 32).is_err());
        assert!(parse_control(b"1.5", LIMIT, 32).is_err());
        assert!(keys(&json!({"host":"a","override":"b"}), "host").is_err());
        assert!(id(&json!("0".repeat(32))).is_err());
        assert!(id(&json!("AB".repeat(16))).is_err());
        assert!(id(&json!("ab".repeat(16))).is_ok());
    }
}

#[test]
fn growth_after_open_fails_even_with_matching_prefix_digest() -> io::Result<()> {
    struct Temporary(PathBuf);
    impl Drop for Temporary {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let dir = std::env::temp_dir().join(format!(
        "sub-agent-growth-{}-{}",
        std::process::id(),
        hex::encode(sub_custody::random()?)
    ));
    fs::create_dir(&dir)?;
    let temporary = Temporary(dir);
    let path = temporary.0.join("input");
    let mut writer = fs::File::create_new(&path)?;
    let reader = bounded_file(&path, 2)?;
    io::Write::write_all(&mut writer, b"abcd")?;
    drop(writer);
    let result = verify_contents(reader, &hash(b"abc"));
    assert!(result.is_err());
    Ok(())
}

#[cfg(test)]
#[cfg(feature = "independent")]
mod relay_tests;
