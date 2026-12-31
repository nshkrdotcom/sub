//! A host gateway has no workload state. The guardian authenticates and
//! commits every attachment even after the service has restarted.
#[cfg(feature = "independent")]
mod control;
#[cfg(feature = "direct")]
mod direct;
mod profile;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::future::{Either, select};
#[cfg(feature = "independent")]
use futures_util::{SinkExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
#[cfg(feature = "independent")]
use std::collections::VecDeque;
use std::{collections::BTreeMap, env, fs, io, path::PathBuf, pin::pin, sync::Arc, time::Duration};
#[cfg(feature = "independent")]
use sub_independent::{bootstrap, handshake};
use sub_wire::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::{Instant, timeout, timeout_at},
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        RootCertStore, ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::WebPkiClientVerifier,
    },
    server::TlsStream,
};
const LIMIT: usize = 512 * 1024;
const IO: Duration = Duration::from_secs(5);
const ALPN: &[u8] = b"sub-agent/1";
fn hash(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}
fn bounded_file(path: &PathBuf, limit: u64) -> io::Result<io::Take<fs::File>> {
    if !path.is_absolute() {
        return Err(invalid());
    }
    let file = fs::File::open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() > limit {
        return Err(invalid());
    }
    Ok(io::Read::take(file, limit + 1))
}

fn verified_profile(path: &PathBuf, digest: &str) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    io::Read::read_to_end(&mut bounded_file(path, LIMIT as u64)?, &mut bytes)?;
    if bytes.len() > LIMIT || hash(&bytes) != digest {
        return Err(invalid());
    }
    Ok(bytes)
}

fn verified(path: &PathBuf, digest: &str) -> io::Result<()> {
    verify_contents(bounded_file(path, 128 * 1024 * 1024)?, digest)
}

fn verify_contents(mut file: io::Take<fs::File>, digest: &str) -> io::Result<()> {
    let mut sha = Sha256::new();
    io::copy(&mut file, &mut sha)?;
    if file.limit() == 0 || hex::encode(sha.finalize()) != digest {
        return Err(invalid());
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    path: PathBuf,
    sha256: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Host {
    listen: String,
    host_id: String,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
    profiles: BTreeMap<String, File>,
    clients: BTreeMap<String, Access>,
    #[cfg(feature = "independent")]
    namespaces: BTreeMap<String, Installation>,
    #[cfg(not(feature = "independent"))]
    namespaces: BTreeMap<String, serde::de::IgnoredAny>,
}
#[cfg(feature = "independent")]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Installation {
    guardian: File,
    dir: PathBuf,
    audit_dir: PathBuf,
    principal: String,
    retired: bool,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Access {
    principal: String,
    rights: Vec<String>,
    profiles: Vec<String>,
    namespaces: Vec<String>,
}
struct Agent {
    host: Host,
    #[cfg(feature = "independent")]
    id: String,
    relay: Arc<Semaphore>,
    #[cfg(feature = "independent")]
    ordinary: Arc<Semaphore>,
    #[cfg(feature = "independent")]
    control: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    progress_bytes: Arc<Semaphore>,
    #[cfg(all(test, feature = "independent"))]
    authorization_barrier: Option<Arc<AuthorizationBarrier>>,
}
type Tls = TlsStream<TcpStream>;
fn main() -> io::Result<()> {
    let arguments: Vec<_> = env::args().skip(1).collect();
    if arguments.as_slice() == ["version"] || arguments.as_slice() == ["version", "--await-receipt"] {
        use std::io::{Read, Write};
        writeln!(io::stdout(), "sub-agent {} agent 1.0 protocol {}.{}",
            env!("CARGO_PKG_VERSION"), PROTOCOL_MAJOR, PROTOCOL_MINOR)?;
        io::stdout().flush()?;
        if arguments.len() == 2 { io::stdin().read_exact(&mut [0])?; }
        return Ok(());
    }
    let path = env::args_os().nth(1).ok_or_else(invalid)?;
    #[cfg(feature = "direct")]
    if path == "--direct-owner" {
        return direct::owner();
    }
    let host: Host = serde_json::from_value(parse_control(&fs::read(path)?, LIMIT, 32)?)?;
    #[cfg(not(feature = "independent"))]
    if !host.namespaces.is_empty() {
        return Err(denied());
    }
    if host.host_id.is_empty()
        || host.host_id.len() > 256
        || host.profiles.contains_key("local-explicit")
    {
        return Err(invalid());
    }
    #[cfg(feature = "independent")]
    let mut locks = Vec::new();
    #[cfg(feature = "independent")]
    for (ns, installation) in &host.namespaces {
        let guardian = &installation.guardian;
        verified(&guardian.path, &guardian.sha256)?;
        if installation.principal.is_empty()
            || installation.principal == "local"
            || installation.principal.len() > 256
            || ns == "00000000000000000000000000000000"
        {
            return Err(denied());
        }
        bootstrap::check_installation(
            &installation.dir,
            &installation.audit_dir,
            ns,
            &guardian.sha256,
        )?;
        // Keep the service lock outside the audited and catalogued directories.
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(installation.dir.with_file_name(format!("{ns}.agent.lock")))?;
        lock.try_lock().map_err(io::Error::other)?;
        locks.push(lock);
    }
    for (name, file) in &host.profiles {
        if name.is_empty() || name.len() > 256 {
            return Err(invalid());
        }
        verified_profile(&file.path, &file.sha256)?;
    }
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(&host.ca).map_err(io::Error::other)? {
        roots
            .add(cert.map_err(io::Error::other)?)
            .map_err(io::Error::other)?;
    }
    #[expect(
        deprecated,
        reason = "The pinned OTP TLS peer uses classical key exchange. This target provisions ring."
    )]
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .map_err(io::Error::other)?;
    let certs = CertificateDer::pem_file_iter(&host.cert)
        .map_err(io::Error::other)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    let key = PrivateKeyDer::from_pem_file(&host.key).map_err(io::Error::other)?;
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .map_err(io::Error::other)?;
    config.alpn_protocols = vec![ALPN.to_vec()];
    let accept = TlsAcceptor::from(Arc::new(config));
    let agent = Arc::new(Agent {
        host,
        #[cfg(feature = "independent")]
        id: hex::encode(&sub_custody::random()?[..16]),
        relay: Arc::new(Semaphore::new(64)),
        #[cfg(feature = "independent")]
        ordinary: Arc::new(Semaphore::new(24)),
        #[cfg(feature = "independent")]
        control: Arc::new(Semaphore::new(8)),
        bytes: Arc::new(Semaphore::new(56 * 1024 * 1024)),
        progress_bytes: Arc::new(Semaphore::new(8 * 2 * LIMIT)),
        #[cfg(all(test, feature = "independent"))]
        authorization_barrier: None,
    });
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async move {
            let listener = TcpListener::bind(&agent.host.listen).await?;
            let connections = Arc::new(Semaphore::new(128));
            let general = Arc::new(Semaphore::new(120));
            println!("sub-agent ready {}", listener.local_addr()?);
            loop {
                let (socket, _) = listener.accept().await?;
                let Ok(slot) = connections.clone().try_acquire_owned() else {
                    continue;
                };
                let (accept, agent) = (accept.clone(), agent.clone());
                let regular = general.clone().try_acquire_owned().ok();
                tokio::spawn(async move {
                    let _slot = slot;
                    if let Ok(Ok(tls)) = timeout(IO, accept.accept(socket)).await {
                        let _ = agent.serve(tls, regular.is_none()).await;
                        drop(regular);
                    }
                });
            }
        })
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

#[cfg(all(test, feature = "independent"))]
struct AuthorizationBarrier {
    entered: tokio::sync::mpsc::Sender<()>,
    resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

#[cfg(feature = "independent")]
struct RelayAuthorization {
    frame: Frame,
    deadline: Instant,
    job: tokio::task::JoinHandle<io::Result<()>>,
    stop: Option<(Frame, Instant)>,
}

#[cfg(feature = "independent")]
enum RelayEvent {
    Native(Option<Bytes>),
    Peer(Option<Bytes>),
    Authorized(Result<io::Result<()>, tokio::task::JoinError>),
}

impl Agent {
    async fn serve(self: Arc<Self>, mut tls: Tls, mut reserved: bool) -> io::Result<()> {
        let session = tls.get_ref().1;
        if session.alpn_protocol() != Some(ALPN) {
            return Err(denied());
        }
        let pin = hash(
            session
                .peer_certificates()
                .and_then(|s| s.first())
                .ok_or_else(denied)?
                .as_ref(),
        );
        let access = self.host.clients.get(&pin).ok_or_else(denied)?;
        let len = timeout(IO, tls.read_u32()).await??;
        let received = Instant::now();
        if len == 0 || len as usize > LIMIT {
            return Err(invalid());
        }
        // The method is visible only after the bounded TLS request. Under
        // pressure only progress calls may keep the last eight frame pairs.
        let memory = match self.bytes.clone().try_acquire_many_owned(len) {
            Ok(credit) if !reserved => credit,
            _ => {
                reserved = true;
                self.progress_bytes
                    .clone()
                    .try_acquire_many_owned(len)
                    .map_err(|_| denied())?
            }
        };
        let r: Request = {
            let mut bytes = vec![0; len as usize];
            timeout(IO, tls.read_exact(&mut bytes)).await??;
            let v = parse_control(&bytes, LIMIT, 32)?;
            if count(&v) > 16384 {
                return Err(invalid());
            }
            serde_json::from_value(v)?
        };
        let t = &r.trace;
        keys(t, "trace_id span_id parent_span_id")?;
        id(&t["trace_id"])?;
        for k in ["span_id", "parent_span_id"] {
            if k == "parent_span_id" && t[k].is_null() {
                continue;
            }
            let s = text(&t[k])?;
            if !fixed_hex(s, 8) || s == "0000000000000000" {
                return Err(invalid());
            }
        }
        if r.v != 1
            || r.kind != "request"
            || id(&json!(r.call_id)).is_err()
            || !management_budget(r.budget_ms)
        {
            return Err(invalid());
        }
        let deadline = received + Duration::from_millis(r.budget_ms);
        let response =
            json!({"v":1,"kind":"reply","trace":t,"method":r.method,"call_id":r.call_id});
        #[cfg(feature = "direct")]
        if r.method == "direct" {
            if reserved {
                return Err(denied());
            }
            return self.direct(tls, access, r.body, response, deadline).await;
        }
        #[cfg(not(feature = "independent"))]
        {
            drop(memory);
            Err(denied())
        }
        #[cfg(feature = "independent")]
        {
            let mut response = response;
            let progress = matches!(
                r.method.as_str(),
                "inspect" | "reclaim" | "admission" | "resume_maintenance"
            );
            let permits = if progress {
                &self.control
            } else {
                &self.ordinary
            };
            let result = async {
                if reserved && !progress {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                let pool = if progress {
                    &self.progress_bytes
                } else {
                    &self.bytes
                };
                let response_credit = pool
                    .clone()
                    .try_acquire_many_owned(LIMIT as u32)
                    .map_err(|_| io::ErrorKind::WouldBlock)?;
                let slot = permits
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| io::ErrorKind::WouldBlock)?;
                let relay = if r.method == "attach" {
                    Some((
                        self.relay
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| io::ErrorKind::WouldBlock)?,
                        self.bytes
                            .clone()
                            .try_acquire_many_owned(4 * (sub_wire::MAX_PACKET as u32 + 4) + 8192)
                            .map_err(|_| io::ErrorKind::WouldBlock)?,
                    ))
                } else {
                    None
                };
                let a = self.clone();
                let b = r.body.clone();
                let m = r.method.clone();
                let out = tokio::spawn(async move {
                    let _held = (slot, memory);
                    if Instant::now() >= deadline {
                        return Err(io::Error::from(io::ErrorKind::TimedOut));
                    }
                    a.control(&a.host.clients[&pin], &m, &b, deadline)
                        .await
                        .map(|out| (out, response_credit))
                })
                .await
                .map_err(io::Error::other)??;
                Ok::<_, io::Error>((out, relay))
            };
            let result = timeout_at(deadline, result)
                .await
                .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
            match result {
                Ok((((body, None), _credit), _)) => {
                    response["status"] = json!("ok");
                    response["body"] = body;
                    send(&mut tls, &response).await
                }
                Ok((((mut body, Some((endpoint, authority))), credit), Some(_permits))) => {
                    let b = &r.body;
                    let expected = b["expected_epoch"].as_str().map(str::to_owned);
                    let (input, out, attached) = timeout_at(
                        deadline,
                        handshake(
                            &endpoint,
                            &authority,
                            text(&b["mode"])?,
                            expected,
                            Some(id(&b["attach_id"])?.into()),
                        ),
                    )
                    .await??;
                    let epoch = text(&attached["attachment_epoch"])?
                        .parse::<u64>()
                        .map_err(|_| invalid())?;
                    body["attachment_epoch"] = json!(epoch.to_string());
                    response["status"] = json!("ok");
                    response["body"] = body;
                    send(&mut tls, &response).await?;
                    drop(credit);
                    self.clone().relay(tls, input, out, epoch, b, access).await
                }
                Err(e) => {
                    let endpoint_refused = e
                        .get_ref()
                        .is_some_and(|error| error.is::<control::EndpointRefused>());
                    let (status, code, retry, detail) = if endpoint_refused {
                        (
                            "rejected",
                            "invalid_spec",
                            "never",
                            json!({"effect":"not_reserved_by_attempt","reason":"invalid_endpoint"}),
                        )
                    } else {
                        let (status, code, retry) = match e.kind() {
                            io::ErrorKind::PermissionDenied => {
                                ("rejected", "unauthorized", "never")
                            }
                            io::ErrorKind::WouldBlock => ("rejected", "busy", "safe"),
                            io::ErrorKind::QuotaExceeded => ("rejected", "quota_exceeded", "safe"),
                            _ => ("unknown", "outcome_unknown", "reconcile"),
                        };
                        (status, code, retry, json!({}))
                    };
                    response["status"] = json!(status);
                    response["error"] =
                        json!({"code":code,"stage":r.method,"retry":retry,"detail":detail});
                    send(&mut tls, &response).await
                }
                _ => Err(invalid()),
            }
        }
    }
    #[cfg(feature = "independent")]
    async fn relay(
        self: Arc<Self>,
        peer: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        mut input: impl futures_util::Stream<Item = io::Result<Bytes>> + Unpin,
        mut output: impl futures_util::Sink<Bytes, Error = io::Error> + Unpin,
        epoch: u64,
        claim: &Value,
        access: &Access,
    ) -> io::Result<()> {
        let (rd, wr) = tokio::io::split(peer);
        let mut read = sub_wire::packets(rd);
        let mut write = sub_wire::writer(wr);
        let epoch_text = epoch.to_string();
        let mut next = 3u64;
        let mut pending: VecDeque<(u64, [u8; 48], Instant)> = VecDeque::new();
        let mut authorizing: Option<RelayAuthorization> = None;
        let mut ready = false;
        loop {
            let until = pending
                .front()
                .map(|(_, _, at)| *at)
                .or_else(|| authorizing.as_ref().map(|a| a.deadline))
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(300));
            let event = {
                let incoming = async {
                    match select(pin!(input.try_next()), pin!(read.try_next())).await {
                        Either::Left((value, _)) => value.map(RelayEvent::Native),
                        Either::Right((value, _)) => value.map(RelayEvent::Peer),
                    }
                };
                let authorized = async {
                    match authorizing.as_mut() {
                        Some(a) => RelayEvent::Authorized((&mut a.job).await),
                        None => futures_util::future::pending::<RelayEvent>().await,
                    }
                };
                timeout_at(until, async {
                    match select(pin!(incoming), pin!(authorized)).await {
                        Either::Left((event, _)) => event,
                        Either::Right((event, _)) => Ok(event),
                    }
                })
                .await??
            };
            let (client, bytes) = match event {
                RelayEvent::Authorized(result) => {
                    result.map_err(io::Error::other)??;
                    let authorization = authorizing.take().ok_or_else(invalid)?;
                    let f = authorization.frame;
                    if Instant::now() >= authorization.deadline {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                    let descriptor = (f.request, *f.context(), authorization.deadline);
                    timeout_at(authorization.deadline, output.send(f.into_packet())).await??;
                    // Correlation changes only after accepted send, never merely
                    // after decoding or authorizing a proposed command.
                    pending.push_back(descriptor);
                    next = next.checked_add(1).ok_or_else(invalid)?;
                    if let Some((stop, at)) = authorization.stop {
                        if Instant::now() >= at {
                            return Err(io::ErrorKind::TimedOut.into());
                        }
                        let descriptor = (stop.request, *stop.context(), at);
                        timeout_at(at, output.send(stop.into_packet())).await??;
                        pending.push_back(descriptor);
                        next = next.checked_add(1).ok_or_else(invalid)?;
                    }
                    continue;
                }
                RelayEvent::Native(bytes) => (false, bytes),
                RelayEvent::Peer(bytes) => (true, bytes),
            };
            let f = Frame::decode(bytes.ok_or_else(invalid)?)?;
            if f.epoch != epoch {
                return Err(invalid());
            }
            if client {
                let command_deadline = Instant::now() + IO;
                if let Some(authorization) = authorizing.as_mut() {
                    if authorization.stop.is_some()
                        || !matches!(f.kind, CANCEL | KILL)
                        || f.request != next.checked_add(1).ok_or_else(invalid)?
                    {
                        return Err(invalid());
                    }
                    // Peer reads stay live while filesystem authorization runs.
                    // One monotone stop is retained under its own absolute end.
                    authorization.stop = Some((f, command_deadline));
                    continue;
                }
                if f.request != next
                    || (!ready && (next != 3 || f.kind != SNAPSHOT))
                    || pending.len() >= 2
                    || (!pending.is_empty() && !matches!(f.kind, CANCEL | KILL))
                {
                    return Err(invalid());
                }
                match f.kind {
                    START
                        if claim["mode"] == "connect"
                            && access.rights.iter().any(|s| s == "launch") =>
                    {
                        let start = sub_wire::verified_start(&f)?;
                        let a = &claim["anchor"];
                        if a["intent_sha256"] != start.spec_digest.as_str()
                            || a["operation_id"] != start.op_id.as_str()
                        {
                            return Err(denied());
                        }
                        let this = self.clone();
                        let rights = access.clone();
                        let anchor = a.clone();
                        let intent = f.value()?["spec"].clone();
                        let slot = self
                            .ordinary
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| denied())?;
                        let job = tokio::task::spawn_blocking(move || {
                            let _slot = slot;
                            #[cfg(test)]
                            if let Some(barrier) = &this.authorization_barrier {
                                barrier
                                    .entered
                                    .blocking_send(())
                                    .map_err(io::Error::other)?;
                                barrier
                                    .resume
                                    .lock()
                                    .map_err(|_| invalid())?
                                    .recv_timeout(IO + Duration::from_secs(2))
                                    .map_err(io::Error::other)?;
                            }
                            let profile = this.profile(&rights, &anchor)?;
                            control::check_spec(&profile, &intent)
                        });
                        authorizing = Some(RelayAuthorization {
                            frame: f,
                            deadline: command_deadline,
                            job,
                            stop: None,
                        });
                        continue;
                    }
                    SNAPSHOT | OP_STATUS | CREDIT | ACK | EVENT_ACK | PING | WRITE | RELEASE
                    | CLOSE_STDIN | KILL | CANCEL | INTERRUPT => {}
                    _ => return Err(denied()),
                }
                let descriptor = (f.request, *f.context(), command_deadline);
                // A stop's bounded send may finish after the front response
                // deadline. Then the next loop closes this ambiguous binding;
                // no later stop reply is promoted past the missing predecessor.
                timeout_at(command_deadline, output.send(f.into_packet())).await??;
                pending.push_back(descriptor);
                next = next.checked_add(1).ok_or_else(invalid)?;
            } else {
                let response_deadline = if f.kind != EVENT {
                    // Inspect the front before removing it. Later replies can
                    // never stand in for missing ordered predecessor evidence.
                    let (request, ctx, at) = *pending.front().ok_or_else(invalid)?;
                    if f.request != request || *f.context() != ctx {
                        return Err(invalid());
                    }
                    if request == 3 {
                        let v = f.value()?;
                        let a = &claim["anchor"];
                        if f.kind != SNAPSHOT_REPLY
                            || v["session_id"] != a["session_id"]
                            || v["namespace_id"] != a["namespace_id"]
                            || v["incarnation"] != a["generation"]
                            || v["attachment_epoch"] != epoch_text
                            || v["attached"] != true
                            || v["freshness"] != "authoritative"
                            || (!v["startup_operation"].is_null()
                                && v["startup_operation"] != a["operation_id"])
                        {
                            return Err(invalid());
                        }
                        ready = true;
                    }
                    pending.pop_front();
                    at
                } else {
                    Instant::now() + IO
                };
                timeout_at(response_deadline, write.send(f.into_packet())).await??;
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
