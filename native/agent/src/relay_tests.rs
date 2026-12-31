//! Production relay exercised over bounded in-memory byte streams. Only the
//! filesystem authorization barrier is test-specific; framing, admission,
//! pending descriptors, FIFO correlation, deadlines and EOF use the real loop.
use super::*;
use tokio::io::DuplexStream;

struct Fixture {
    directory: PathBuf,
    agent: Arc<Agent>,
    access: Access,
    claim: Value,
    spec: Vec<u8>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}
impl Fixture {
    fn new() -> io::Result<Self> {
        let directory = env::temp_dir().join(format!(
            "sub-agent-relay-{}-{}",
            std::process::id(),
            hex::encode(sub_custody::random()?)
        ));
        fs::create_dir(&directory)?;
        let executable = env::current_exe()?.canonicalize()?;
        let scope = if cfg!(windows) { "strong" } else { "root" };
        let profile = json!({"executable":executable, "executable_sha256":hash(&fs::read(&executable)?),
            "cwd":directory, "env":[], "allowed_argv":[[]], "containment":scope});
        let bytes = serde_json::to_vec(&profile)?;
        let profile_path = directory.join("profile.json");
        fs::write(&profile_path, &bytes)?;
        let pin = hash(&bytes);
        let spec = serde_json::to_vec(&json!({"executable":executable, "args":[],
            "cwd":directory, "env":[], "containment":scope, "stdin":"pipe",
            "stdout":"discard", "stderr":"discard", "bootstrap":null,"deadline_ms":30000,
            "idle_timeout_ms":null, "drain_timeout_ms":1000, "required_capabilities":[],
            "overflow":"block", "output_bytes":0, "retention_ms":1000,
            "cancel_plan":[["kill",0]], "detach_policy":"retain", "lease_ms":null}))?;
        let claim = json!({"mode":"connect", "anchor":{
            "namespace_id":"aa".repeat(16), "session_id":"bb".repeat(16),
            "generation":"cc".repeat(16), "operation_id":"dd".repeat(16),
            "intent_sha256":hash(&spec), "profile_id":"worker", "profile_sha256":pin}});
        let agent = Arc::new(Agent {
            host: Host {
                listen: String::new(),
                host_id: "test".into(),
                ca: PathBuf::new(),
                cert: PathBuf::new(),
                key: PathBuf::new(),
                clients: BTreeMap::new(),
                namespaces: BTreeMap::new(),
                profiles: BTreeMap::from([(
                    "worker".into(),
                    File {
                        path: profile_path,
                        sha256: pin,
                    },
                )]),
            },
            id: "test".into(),
            relay: Arc::new(Semaphore::new(1)),
            ordinary: Arc::new(Semaphore::new(1)),
            control: Arc::new(Semaphore::new(1)),
            bytes: Arc::new(Semaphore::new(4 * LIMIT)),
            progress_bytes: Arc::new(Semaphore::new(2 * LIMIT)),
            authorization_barrier: None,
        });
        Ok(Self {
            directory,
            agent,
            claim,
            spec,
            access: Access {
                principal: "operator".into(),
                rights: vec!["launch".into()],
                profiles: vec!["worker".into()],
                namespaces: vec!["aa".repeat(16)],
            },
        })
    }
    fn block_authorization(
        &mut self,
    ) -> (
        tokio::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, seen) = tokio::sync::mpsc::channel(1);
        let (resume, waiting) = std::sync::mpsc::sync_channel(1);
        Arc::get_mut(&mut self.agent).unwrap().authorization_barrier =
            Some(Arc::new(AuthorizationBarrier {
                entered,
                resume: std::sync::Mutex::new(waiting),
            }));
        (seen, resume)
    }
    fn start(&self, capacity: usize) -> Harness {
        let (peer, relay_peer) = tokio::io::duplex(1 << 20);
        let (native, relay_native) = tokio::io::duplex(capacity);
        let (rd, wr) = tokio::io::split(relay_native);
        let agent = self.agent.clone();
        let (claim, access) = (self.claim.clone(), self.access.clone());
        let job = tokio::spawn(async move {
            agent
                .relay(
                    relay_peer,
                    sub_wire::packets(rd),
                    sub_wire::writer(wr),
                    1,
                    &claim,
                    &access,
                )
                .await
        });
        Harness { peer, native, job }
    }
    fn start_packet(&self) -> io::Result<Bytes> {
        let raw = format!(
            "{{\"op_id\":\"{}\",\"spec_digest\":\"{}\",\"spec\":{}}}",
            "dd".repeat(16),
            hash(&self.spec),
            std::str::from_utf8(&self.spec).map_err(io::Error::other)?
        );
        encode(START, 4, 1, raw.as_bytes())
    }
}
struct Harness {
    peer: DuplexStream,
    native: DuplexStream,
    job: tokio::task::JoinHandle<io::Result<()>>,
}
async fn put(stream: &mut DuplexStream, bytes: Bytes) -> io::Result<()> {
    timeout(IO, async {
        stream.write_u32(bytes.len() as u32).await?;
        stream.write_all(&bytes).await?;
        stream.flush().await
    })
    .await?
}
async fn get(stream: &mut DuplexStream) -> io::Result<Frame> {
    timeout(IO, async {
        let n = stream.read_u32().await? as usize;
        if n > sub_wire::MAX_PACKET {
            return Err(invalid());
        }
        let mut bytes = vec![0; n];
        stream.read_exact(&mut bytes).await?;
        Frame::decode(Bytes::from(bytes))
    })
    .await?
}
impl Harness {
    async fn ready(&mut self, claim: &Value) -> io::Result<()> {
        put(&mut self.peer, encode(SNAPSHOT, 3, 1, b"{}")?).await?;
        let request = get(&mut self.native).await?;
        let a = &claim["anchor"];
        let value = json!({"session_id":a["session_id"], "namespace_id":a["namespace_id"],
            "incarnation":a["generation"], "attachment_epoch":"1", "attached":true,
            "freshness":"authoritative", "startup_operation":null});
        put(&mut self.native, request.respond(SNAPSHOT_REPLY, 1, value)?).await?;
        assert_eq!(get(&mut self.peer).await?.kind, SNAPSHOT_REPLY);
        Ok(())
    }
}
fn runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}
async fn authorization_entered(seen: &mut tokio::sync::mpsc::Receiver<()>) -> io::Result<()> {
    timeout(IO, seen.recv()).await?.ok_or_else(invalid)
}

#[test]
fn management_budget_is_not_the_relay_lifetime() {
    for ms in [1, 5000, 60000] {
        assert!(management_budget(ms));
    }
    for ms in [0, 60001, 86400000, u64::MAX] {
        assert!(!management_budget(ms));
    }
}

#[test]
fn queued_stop_has_its_own_send_end_but_never_replaces_front_evidence() -> io::Result<()> {
    runtime()?.block_on(async {
        let fixture = Fixture::new()?;
        let mut h = fixture.start(96);
        h.ready(&fixture.claim).await?;
        tokio::time::pause();
        put(&mut h.peer, encode(PING, 4, 1, b"{}")?).await?;
        assert_eq!(get(&mut h.native).await?.request, 4);
        tokio::time::advance(IO - Duration::from_millis(500)).await;
        // A valid oversized stop cannot flush into the bounded carrier. Its
        // length prefix proves the send started before advancing the clock.
        let mut payload = br#"{"scope":"containment"}"#.to_vec();
        payload.extend([b' '; 256]);
        put(&mut h.peer, encode(CANCEL, 5, 1, &payload)?).await?;
        let n = timeout(IO, h.native.read_u32()).await?? as usize;
        assert!(n > 96);
        tokio::time::advance(Duration::from_millis(800)).await;
        let mut bytes = vec![0; n];
        timeout(IO, h.native.read_exact(&mut bytes)).await??;
        assert_eq!(Frame::decode(Bytes::from(bytes))?.request, 5);
        assert_eq!(
            timeout(IO, h.job)
                .await?
                .map_err(io::Error::other)?
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut
        );
        // Both requests may be applied, but neither receipt was observed.
        assert!(get(&mut h.peer).await.is_err());
        Ok(())
    })
}

#[test]
fn later_stop_reply_cannot_skip_an_unobserved_front() -> io::Result<()> {
    runtime()?.block_on(async {
        let fixture = Fixture::new()?;
        let mut h = fixture.start(1 << 20);
        h.ready(&fixture.claim).await?;
        put(&mut h.peer, encode(PING, 4, 1, b"{}")?).await?;
        put(&mut h.peer, encode(KILL, 5, 1, b"{}")?).await?;
        assert_eq!(get(&mut h.native).await?.request, 4);
        let stop = get(&mut h.native).await?;
        put(
            &mut h.native,
            stop.respond(REPLY, 1, json!({"status":"ok","result":{}}))?,
        )
        .await?;
        assert_eq!(
            timeout(IO, h.job)
                .await?
                .map_err(io::Error::other)?
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert!(get(&mut h.peer).await.is_err());
        Ok(())
    })
}

#[test]
fn blocked_authorization_observes_peer_eof_and_retains_its_real_permit() -> io::Result<()> {
    runtime()?.block_on(async {
        let mut fixture = Fixture::new()?;
        let (mut seen, resume) = fixture.block_authorization();
        let mut h = fixture.start(1 << 20);
        h.ready(&fixture.claim).await?;
        put(&mut h.peer, fixture.start_packet()?).await?;
        authorization_entered(&mut seen).await?;
        assert_eq!(fixture.agent.ordinary.available_permits(), 0);
        put(&mut h.peer, encode(CANCEL, 5, 1, b"{}")?).await?;
        h.peer.shutdown().await?;
        assert!(
            timeout(Duration::from_millis(500), h.job)
                .await?
                .map_err(io::Error::other)?
                .is_err()
        );
        assert_eq!(fixture.agent.ordinary.available_permits(), 0);
        assert!(get(&mut h.native).await.is_err());
        resume.send(()).map_err(io::Error::other)?;
        let permit = timeout(IO, fixture.agent.ordinary.acquire())
            .await?
            .map_err(io::Error::other)?;
        drop(permit);
        Ok(())
    })
}

#[test]
fn authorization_success_forwards_start_then_its_one_stop() -> io::Result<()> {
    runtime()?.block_on(async {
        let mut fixture = Fixture::new()?;
        let (mut seen, resume) = fixture.block_authorization();
        let mut h = fixture.start(1 << 20);
        h.ready(&fixture.claim).await?;
        put(&mut h.peer, fixture.start_packet()?).await?;
        authorization_entered(&mut seen).await?;
        put(&mut h.peer, encode(CANCEL, 5, 1, b"{}")?).await?;
        resume.send(()).map_err(io::Error::other)?;
        let start = get(&mut h.native).await?;
        let stop = get(&mut h.native).await?;
        assert_eq!((start.kind, start.request), (START, 4));
        assert_eq!((stop.kind, stop.request), (CANCEL, 5));
        put(
            &mut h.native,
            start.respond(REPLY, 1, json!({"status":"ok","result":{}}))?,
        )
        .await?;
        put(
            &mut h.native,
            stop.respond(REPLY, 1, json!({"status":"ok","result":{}}))?,
        )
        .await?;
        assert_eq!(get(&mut h.peer).await?.request, 4);
        assert_eq!(get(&mut h.peer).await?.request, 5);
        h.peer.shutdown().await?;
        assert!(
            timeout(IO, h.job)
                .await?
                .map_err(io::Error::other)?
                .is_err()
        );
        assert_eq!(fixture.agent.ordinary.available_permits(), 1);
        Ok(())
    })
}

#[test]
fn failed_authorization_never_sends_start_or_skips_its_id_for_stop() -> io::Result<()> {
    runtime()?.block_on(async {
        let mut fixture = Fixture::new()?;
        let (mut seen, resume) = fixture.block_authorization();
        let mut h = fixture.start(1 << 20);
        h.ready(&fixture.claim).await?;
        put(&mut h.peer, fixture.start_packet()?).await?;
        authorization_entered(&mut seen).await?;
        put(&mut h.peer, encode(KILL, 5, 1, b"{}")?).await?;
        fs::write(fixture.directory.join("profile.json"), b"changed")?;
        resume.send(()).map_err(io::Error::other)?;
        assert!(
            timeout(IO, h.job)
                .await?
                .map_err(io::Error::other)?
                .is_err()
        );
        assert!(get(&mut h.native).await.is_err());
        assert_eq!(fixture.agent.ordinary.available_permits(), 1);
        Ok(())
    })
}

fn encode(kind: u8, request: u64, epoch: u64, payload: &[u8]) -> std::io::Result<bytes::Bytes> {
    Frame::encode_context(kind, request, epoch, test_subject(kind), payload, &[1; 48])
}

fn test_subject(kind: u8) -> sub_wire::Subject {
    let subject = sub_wire::Subject::control(["aa".repeat(16).as_str(), "bb".repeat(16).as_str(), "cc".repeat(16).as_str()]).unwrap();
    if matches!(kind, sub_wire::WRITE | sub_wire::CLOSE_STDIN | sub_wire::CREDIT | sub_wire::OUTPUT | sub_wire::ACK | sub_wire::GAP | sub_wire::STREAM_END) { subject.data(1).unwrap() } else { subject }
}
