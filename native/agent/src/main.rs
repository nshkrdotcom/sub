//! A host gateway has no workload state. The guardian authenticates and
//! commits every attachment even after the service has restarted.
mod admission;
#[cfg(feature = "independent")]
mod control;
#[cfg(feature = "direct")]
mod direct;
#[cfg(feature = "direct")]
mod helper;
mod pair;
mod profile;
mod relay;
#[cfg(feature = "independent")]
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{SinkExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, env, fs, io, path::PathBuf, sync::Arc, time::Duration};
#[cfg(feature = "independent")]
use sub_independent::{bootstrap, handshake_owned};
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
const CONTROL_ALPN: &[u8] = b"sub-agent-control/2";
const DATA_ALPN: &[u8] = b"sub-agent-data/2";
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
    control_listen: String,
    data_listen: String,
    data_endpoint: String,
    direct_guardian: Option<File>,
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
    ordinary: Arc<Semaphore>,
    #[cfg(feature = "independent")]
    control: Arc<Semaphore>,
    budgets: admission::Budgets,
    pairs: Arc<pair::Table>,
}
type Tls = TlsStream<TcpStream>;
fn main() -> io::Result<()> {
    let arguments: Vec<_> = env::args().skip(1).collect();
    if arguments.as_slice() == ["version"] || arguments.as_slice() == ["version", "--await-receipt"]
    {
        use std::io::{Read, Write};
        writeln!(
            io::stdout(),
            "sub-agent {} agent 2.0 protocol {}.{}",
            env!("CARGO_PKG_VERSION"),
            PROTOCOL_MAJOR,
            PROTOCOL_MINOR
        )?;
        io::stdout().flush()?;
        if arguments.len() == 2 {
            io::stdin().read_exact(&mut [0])?;
        }
        return Ok(());
    }
    let path = env::args_os().nth(1).ok_or_else(invalid)?;
    let mut bytes = Vec::new();
    io::Read::read_to_end(
        &mut bounded_file(&PathBuf::from(path), LIMIT as u64)?,
        &mut bytes,
    )?;
    let host: Host = serde_json::from_value(parse_control(&bytes, LIMIT, 32)?)?;
    let control_address = host
        .control_listen
        .parse::<std::net::SocketAddr>()
        .map_err(|_| invalid())?;
    let data_address = host
        .data_listen
        .parse::<std::net::SocketAddr>()
        .map_err(|_| invalid())?;
    let advertised = host
        .data_endpoint
        .strip_prefix("tls://")
        .ok_or_else(invalid)?
        .parse::<std::net::SocketAddr>()
        .map_err(|_| invalid())?;
    if control_address == data_address
        || advertised.port() == 0
        || advertised.ip().is_unspecified()
        || host.data_endpoint != format!("tls://{advertised}")
        || host.clients.is_empty()
        || host.clients.len() > 256
        || host.profiles.len() > 256
        || host.namespaces.len() > 64
    {
        return Err(invalid());
    }
    if let Some(guardian) = &host.direct_guardian {
        verified(&guardian.path, &guardian.sha256)?;
    }
    #[cfg(not(feature = "direct"))]
    if host.direct_guardian.is_some() {
        return Err(denied());
    }
    for (pin, access) in &host.clients {
        if !fixed_hex(pin, 32)
            || access.principal.is_empty()
            || access.principal.len() > 256
            || access.rights.len() > 32
            || access.profiles.len() > 256
            || access.namespaces.len() > 64
        {
            return Err(invalid());
        }
    }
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
    config.alpn_protocols = vec![CONTROL_ALPN.to_vec()];
    let control_accept = TlsAcceptor::from(Arc::new(config.clone()));
    config.alpn_protocols = vec![DATA_ALPN.to_vec()];
    let data_accept = TlsAcceptor::from(Arc::new(config));
    let budgets = admission::Budgets::new(&host.clients);
    let agent = Arc::new(Agent {
        host,
        #[cfg(feature = "independent")]
        id: hex::encode(&sub_custody::random()?[..16]),
        ordinary: Arc::new(Semaphore::new(24)),
        #[cfg(feature = "independent")]
        control: Arc::new(Semaphore::new(8)),
        budgets,
        pairs: Arc::new(pair::Table::default()),
    });
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async move {
            let control = TcpListener::bind(control_address).await?;
            let data = TcpListener::bind(data_address).await?;
            println!(
                "sub-agent ready {} {}",
                control.local_addr()?,
                data.local_addr()?
            );
            // Separate acceptors and pre-TLS count/byte admissions. A saturated
            // data pool cannot consume any control/progress resource.
            tokio::try_join!(
                agent.clone().listen(control, control_accept, false),
                agent.listen(data, data_accept, true)
            )?;
            Ok(())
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

impl Agent {
    async fn listen(
        self: Arc<Self>,
        listener: TcpListener,
        accept: TlsAcceptor,
        data: bool,
    ) -> io::Result<()> {
        loop {
            let (socket, _) = listener.accept().await?;
            let pool = if data {
                &self.budgets.data
            } else {
                &self.budgets.control
            };
            let Ok(active) = pool.clone().try_acquire_owned() else {
                continue;
            };
            let admission = if data {
                self.budgets
                    .data_handshakes
                    .clone()
                    .try_acquire_owned()
                    .ok()
                    .and_then(|handshake| {
                        self.budgets
                            .data_bytes
                            .clone()
                            .try_acquire_many_owned(admission::CONNECTION_BYTES)
                            .ok()
                            .map(|bytes| (handshake, bytes, false))
                    })
            } else {
                self.budgets
                    .control_handshakes
                    .clone()
                    .try_acquire_owned()
                    .ok()
                    .and_then(|handshake| {
                        self.budgets
                            .control_bytes
                            .clone()
                            .try_acquire_many_owned(admission::CONNECTION_BYTES)
                            .ok()
                            .map(|bytes| (handshake, bytes, false))
                    })
                    .or_else(|| {
                        self.budgets
                            .progress_handshakes
                            .clone()
                            .try_acquire_owned()
                            .ok()
                            .and_then(|handshake| {
                                self.budgets
                                    .progress_bytes
                                    .clone()
                                    .try_acquire_many_owned(admission::CONNECTION_BYTES)
                                    .ok()
                                    .map(|bytes| (handshake, bytes, true))
                            })
                    })
            };
            let Some((handshake, bytes, reserved)) = admission else {
                continue;
            };
            let this = self.clone();
            let accept = accept.clone();
            tokio::spawn(async move {
                let _physical = (active, bytes);
                let result = timeout(IO, accept.accept(socket)).await;
                drop(handshake);
                if let Ok(Ok(tls)) = result {
                    let _ = this.serve(tls, reserved, data).await;
                }
            });
        }
    }
    async fn serve(self: Arc<Self>, mut tls: Tls, reserved: bool, data: bool) -> io::Result<()> {
        let alpn = if data { DATA_ALPN } else { CONTROL_ALPN };
        if tls.get_ref().1.alpn_protocol() != Some(alpn) {
            return Err(denied());
        }
        let pin = hash(
            tls.get_ref()
                .1
                .peer_certificates()
                .and_then(|c| c.first())
                .ok_or_else(denied)?
                .as_ref(),
        );
        let access = self.host.clients.get(&pin).ok_or_else(denied)?.clone();
        let setup_end = Instant::now() + IO;
        let length = timeout_at(setup_end, tls.read_u32()).await?? as usize;
        let received = Instant::now();
        if length == 0 || length > if data { MAX_METADATA } else { LIMIT } {
            return Err(invalid());
        }
        let mut bytes = vec![0; length];
        timeout_at(setup_end, tls.read_exact(&mut bytes)).await??;
        let value = parse_control(&bytes, if data { MAX_METADATA } else { LIMIT }, 32)?;
        if count(&value) > 16384 {
            return Err(invalid());
        }
        let request: Request = serde_json::from_value(value)?;
        let trace = &request.trace;
        keys(trace, "trace_id span_id parent_span_id")?;
        id(&trace["trace_id"])?;
        for key in ["span_id", "parent_span_id"] {
            if key == "parent_span_id" && trace[key].is_null() {
                continue;
            }
            let value = text(&trace[key])?;
            if !fixed_hex(value, 8) || value == "0000000000000000" {
                return Err(invalid());
            }
        }
        if request.v != 2
            || request.kind != "request"
            || id(&json!(request.call_id)).is_err()
            || !management_budget(request.budget_ms)
        {
            return Err(invalid());
        }
        let deadline = received + Duration::from_millis(request.budget_ms);
        let response = json!({"v":2,"kind":"reply","trace":trace,"method":request.method,"call_id":request.call_id});
        if data {
            return self
                .serve_data(tls, pin, access, request, response, deadline)
                .await;
        }
        let progress = matches!(
            request.method.as_str(),
            "inspect" | "reclaim" | "admission" | "resume_maintenance"
        );
        if reserved && !progress {
            return Err(denied());
        }
        #[cfg(feature = "direct")]
        if request.method == "direct" {
            return self
                .direct(tls, pin, access, request.body, response, deadline)
                .await;
        }
        #[cfg(feature = "direct")]
        if request.method == "plan_direct" {
            let result = self.plan_direct(&access, &request.body).await;
            return complete_management(&mut tls, response, result, deadline).await;
        }
        #[cfg(not(feature = "independent"))]
        {
            Err(denied())
        }
        #[cfg(feature = "independent")]
        {
            let mut response = response;
            let pool = if progress {
                &self.control
            } else {
                &self.ordinary
            };
            let slot = Arc::new(pool.clone().try_acquire_owned().map_err(|_| denied())?);
            let route = if request.method == "attach" {
                Some(self.budgets.route(&access.principal, false)?)
            } else {
                None
            };
            // This scope retains byte/transport/job charges through the actual
            // control helper completion. Client expiry does not detach the job.
            let result = self
                .control(
                    &access,
                    &request.method,
                    &request.body,
                    deadline,
                    slot.clone(),
                )
                .await;
            match result {
                Ok((body, None)) => {
                    drop(slot);
                    complete_management(&mut tls, response, Ok(body), deadline).await
                }
                Ok((mut body, Some((endpoint, authority)))) => {
                    let charge = route.ok_or_else(invalid)?;
                    let b = &request.body;
                    let expected = b["expected_epoch"].as_str().map(str::to_owned);
                    let profile = self.profile_async(&access, &b["anchor"]).await?;
                    drop(slot);
                    let (input, output, attached) = timeout_at(
                        deadline,
                        handshake_owned(
                            &endpoint,
                            &authority,
                            text(&b["mode"])?,
                            expected,
                            Some(id(&b["attach_id"])?.into()),
                            charge.clone(),
                        ),
                    )
                    .await??;
                    let epoch = text(&attached["attachment_epoch"])?
                        .parse::<u64>()
                        .map_err(|_| invalid())?;
                    body["attachment_epoch"] = json!(epoch.to_string());
                    response["status"] = json!("ok");
                    response["body"] = body;
                    timeout_at(deadline, send(&mut tls, &response)).await??;
                    let anchor = &b["anchor"];
                    let subject = Subject::control([
                        id(&anchor["namespace_id"])?,
                        id(&anchor["session_id"])?,
                        id(&anchor["generation"])?,
                    ])?;
                    self.relay(
                        tls,
                        input,
                        output,
                        relay::Route {
                            charge,
                            subject,
                            epoch,
                            next: 3,
                            startup_end: deadline,
                            fingerprint: pin,
                            profile: text(&anchor["profile_id"])?.into(),
                            access,
                            policy: relay::Policy::Independent {
                                claim: b.clone(),
                                profile: Box::new(profile),
                            },
                        },
                    )
                    .await
                    .map(|_| ())
                }
                Err(error) => {
                    drop(slot);
                    complete_management(&mut tls, response, Err(error), deadline).await
                }
            }
        }
    }
}
async fn complete_management(
    tls: &mut Tls,
    mut response: Value,
    result: io::Result<Value>,
    deadline: Instant,
) -> io::Result<()> {
    match result {
        Ok(body) => {
            response["status"] = json!("ok");
            response["body"] = body;
        }
        Err(error) => {
            let (status, code, retry) = match error.kind() {
                io::ErrorKind::PermissionDenied => ("rejected", "unauthorized", "never"),
                io::ErrorKind::WouldBlock => ("rejected", "busy", "safe"),
                io::ErrorKind::QuotaExceeded => ("rejected", "quota_exceeded", "safe"),
                io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => {
                    ("rejected", "invalid_spec", "never")
                }
                _ => ("unknown", "outcome_unknown", "reconcile"),
            };
            response["status"] = json!(status);
            response["error"] =
                json!({"code":code,"stage":response["method"],"retry":retry,"detail":{}});
            #[cfg(feature = "independent")]
            if error
                .get_ref()
                .is_some_and(|cause| cause.is::<control::EndpointRefused>())
            {
                response["error"]["detail"] =
                    json!({"effect":"not_reserved_by_attempt","reason":"invalid_endpoint"});
            }
        }
    }
    timeout_at(deadline, send(tls, &response)).await?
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

#[cfg(all(test, feature = "independent"))]
mod relay_tests;
