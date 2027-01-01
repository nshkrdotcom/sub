//! Actual agent2 loop over finite streams; not a mTLS or custody qualification.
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
            "sub-agent2-relay-{}-{}",
            std::process::id(),
            hex::encode(sub_custody::random()?)
        ));
        fs::create_dir(&directory)?;
        let executable = env::current_exe()?.canonicalize()?;
        let scope = if cfg!(windows) { "strong" } else { "root" };
        let profile = json!({"executable":executable,"executable_sha256":hash(&fs::read(&executable)?),
            "cwd":directory,"env":[],"allowed_argv":[[]],"containment":scope});
        let bytes = serde_json::to_vec(&profile)?;
        let path = directory.join("profile.json");
        fs::write(&path, &bytes)?;
        let pin = hash(&bytes);
        let spec = serde_json::to_vec(
            &json!({"executable":executable,"args":[],"cwd":directory,"env":[],"containment":scope,
            "stdin":"pipe","stdout":"discard","stderr":"discard","bootstrap":null,"deadline_ms":30000,"idle_timeout_ms":null,
            "drain_timeout_ms":1000,"required_capabilities":[],"overflow":"block","output_bytes":0,"retention_ms":1000,
            "cancel_plan":[["kill",0]],"detach_policy":"retain","lease_ms":null}),
        )?;
        let claim = json!({"mode":"connect","anchor":{"namespace_id":"aa".repeat(16),"session_id":"bb".repeat(16),
            "generation":"cc".repeat(16),"operation_id":"dd".repeat(16),"intent_sha256":hash(&spec),"profile_id":"worker","profile_sha256":pin}});
        let access = Access {
            principal: "operator".into(),
            rights: vec!["launch".into()],
            profiles: vec!["worker".into()],
            namespaces: vec!["aa".repeat(16)],
        };
        let clients = BTreeMap::from([("pin".into(), access.clone())]);
        let budgets = admission::Budgets::new(&clients);
        let agent = Arc::new(Agent {
            host: Host {
                control_listen: String::new(),
                data_listen: String::new(),
                data_endpoint: "tls://127.0.0.1:2".into(),
                direct_guardian: None,
                host_id: "test".into(),
                ca: PathBuf::new(),
                cert: PathBuf::new(),
                key: PathBuf::new(),
                clients,
                namespaces: BTreeMap::new(),
                profiles: BTreeMap::from([("worker".into(), File { path, sha256: pin })]),
            },
            id: "test".into(),
            ordinary: Arc::new(Semaphore::new(1)),
            control: Arc::new(Semaphore::new(1)),
            budgets,
            pairs: Arc::new(pair::Table::default()),
        });
        Ok(Self {
            directory,
            agent,
            access,
            claim,
            spec,
        })
    }
    fn start(&self, capacity: usize) -> io::Result<Harness> {
        let (peer, relay_peer) = tokio::io::duplex(1 << 20);
        let (native, relay_native) = tokio::io::duplex(capacity);
        let (rd, wr) = tokio::io::split(relay_native);
        let agent = self.agent.clone();
        let profile = agent.profile(&self.access, &self.claim["anchor"])?;
        let route = relay::Route {
            charge: agent.budgets.route(&self.access.principal, false)?,
            subject: subject(),
            epoch: 1,
            next: 3,
            startup_end: Instant::now() + Duration::from_secs(60),
            fingerprint: "pin".into(),
            access: self.access.clone(),
            profile: "worker".into(),
            policy: relay::Policy::Independent {
                claim: self.claim.clone(),
                profile: Box::new(profile),
            },
        };
        let job = tokio::spawn(async move {
            agent
                .relay(
                    relay_peer,
                    sub_wire::packets(rd),
                    sub_wire::writer(wr),
                    route,
                )
                .await
        });
        Ok(Harness { peer, native, job })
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
    job: tokio::task::JoinHandle<io::Result<bool>>,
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
        if n > MAX_PACKET {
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
        let value = json!({"session_id":a["session_id"],"namespace_id":a["namespace_id"],"incarnation":a["generation"],
            "attachment_epoch":"1","attached":true,"freshness":"authoritative","startup_operation":null});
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
fn subject() -> Subject {
    Subject::control([&"aa".repeat(16), &"bb".repeat(16), &"cc".repeat(16)]).unwrap()
}
fn encode(kind: u8, request: u64, epoch: u64, payload: &[u8]) -> io::Result<Bytes> {
    Frame::encode_context(kind, request, epoch, subject(), payload, &[1; 48])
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
fn progress_and_stop_complete_while_original_start_remains_pending() -> io::Result<()> {
    runtime()?.block_on(async {
        let fixture = Fixture::new()?;
        let mut h = fixture.start(1 << 20)?;
        h.ready(&fixture.claim).await?;
        put(&mut h.peer, fixture.start_packet()?).await?;
        let start = get(&mut h.native).await?;
        assert_eq!((start.kind, start.request), (START, 4));
        put(&mut h.peer, encode(PING, 5, 1, b"{}")?).await?;
        put(&mut h.peer, encode(KILL, 6, 1, b"{}")?).await?;
        let proof = get(&mut h.native).await?;
        let stop = get(&mut h.native).await?;
        assert_eq!((proof.kind, proof.request), (PING, 5));
        assert_eq!((stop.kind, stop.request), (KILL, 6));
        put(
            &mut h.native,
            proof.respond(PONG, 1, json!({"lease_remaining_ms":1000}))?,
        )
        .await?;
        assert_eq!(get(&mut h.peer).await?.request, 5);
        put(
            &mut h.native,
            stop.respond(REPLY, 1, json!({"status":"ok","result":{}}))?,
        )
        .await?;
        assert_eq!(get(&mut h.peer).await?.request, 6);
        // Neither completion consumed request 4 or changed its end/context.
        put(
            &mut h.native,
            start.respond(REPLY, 1, json!({"status":"ok","result":{}}))?,
        )
        .await?;
        assert_eq!(get(&mut h.peer).await?.request, 4);
        h.peer.shutdown().await?;
        assert!(!timeout(IO, h.job).await?.map_err(io::Error::other)??);
        Ok(())
    })
}
#[test]
fn later_stop_does_not_extend_the_unobserved_progress_end() -> io::Result<()> {
    runtime()?.block_on(async {
        let fixture = Fixture::new()?;
        let mut h = fixture.start(96)?;
        h.ready(&fixture.claim).await?;
        tokio::time::pause();
        put(&mut h.peer, encode(PING, 4, 1, b"{}")?).await?;
        assert_eq!(get(&mut h.native).await?.request, 4);
        tokio::time::advance(IO - Duration::from_millis(500)).await;
        let mut payload = br#"{"scope":"containment"}"#.to_vec();
        payload.extend([b' '; 256]);
        put(&mut h.peer, encode(CANCEL, 5, 1, &payload)?).await?;
        // Actual prefix entry proves the later stop write entered the carrier.
        assert!(timeout(IO, h.native.read_u32()).await?? > 96);
        tokio::time::advance(Duration::from_millis(800)).await;
        assert_eq!(
            timeout(IO, h.job)
                .await?
                .map_err(io::Error::other)?
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut
        );
        assert!(get(&mut h.peer).await.is_err());
        Ok(())
    })
}

#[test]
fn entered_start_verifier_retains_capacity_after_peer_eof_and_does_not_block_ping() -> io::Result<()>
{
    runtime()?.block_on(async {
        let fixture = Fixture::new()?;
        let mut h = fixture.start(1 << 20)?;
        h.ready(&fixture.claim).await?;
        let (gate, entered) =
            profile::gates::install(fixture.agent.host.profiles["worker"].path.clone());
        put(&mut h.peer, fixture.start_packet()?).await?;
        timeout(IO, entered).await?.map_err(io::Error::other)?;
        assert_eq!(fixture.agent.ordinary.available_permits(), 0);
        put(&mut h.peer, encode(PING, 5, 1, b"{}")?).await?;
        let ping = get(&mut h.native).await?;
        // START has not been numbered/forwarded while authorization is pending.
        assert_eq!((ping.kind, ping.request), (PING, 4));
        put(
            &mut h.native,
            ping.respond(PONG, 1, json!({"lease_remaining_ms":1000}))?,
        )
        .await?;
        assert_eq!(get(&mut h.peer).await?.request, 5);
        h.peer.shutdown().await?;
        assert!(!timeout(IO, h.job).await?.map_err(io::Error::other)??);
        assert_eq!(fixture.agent.ordinary.available_permits(), 0);
        assert!(get(&mut h.native).await.is_err());
        gate.release();
        let _completed = timeout(IO, fixture.agent.ordinary.clone().acquire_owned())
            .await?
            .map_err(io::Error::other)?;
        Ok(())
    })
}

#[test]
fn changed_profile_after_attachment_never_forwards_start() -> io::Result<()> {
    runtime()?.block_on(async {
        let fixture = Fixture::new()?;
        let mut h = fixture.start(1 << 20)?;
        h.ready(&fixture.claim).await?;
        fs::write(&fixture.agent.host.profiles["worker"].path, b"{}")?;
        put(&mut h.peer, fixture.start_packet()?).await?;
        assert!(
            timeout(IO, h.job)
                .await?
                .map_err(io::Error::other)?
                .is_err()
        );
        assert!(get(&mut h.native).await.is_err());
        Ok(())
    })
}
