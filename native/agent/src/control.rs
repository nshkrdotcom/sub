use super::*;
use std::process::Stdio;
use sub_independent::{Authority, startup};
use tokio::process::Command;
type Dispatch = (Value, Option<(String, Authority)>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    executable: String,
    executable_sha256: String,
    cwd: String,
    env: Vec<(String, String)>,
    allowed_argv: Vec<Vec<String>>,
    containment: String,
    #[serde(default)]
    stdin: ProfileStdin,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ProfileStdin {
    #[default]
    Pipe,
    Closed,
}
impl ProfileStdin {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pipe => "pipe",
            Self::Closed => "closed",
        }
    }
}
fn plan_stdin(options: &Value) -> io::Result<ProfileStdin> {
    let base =
        "deadline_ms drain_timeout_ms stdout stderr output containment detach_policy lease_ms";
    if options.get("stdin").is_some() {
        keys(options, &format!("{base} stdin"))?;
        serde_json::from_value(options["stdin"].clone()).map_err(|_| invalid())
    } else {
        keys(options, base)?;
        Ok(ProfileStdin::Pipe)
    }
}

fn check_report(cmd: &str, args: &[&str], v: &Value, ns: &str, artifact: &str) -> io::Result<()> {
    if v["schema"] != 1 || v["namespace"] != ns || v["artifact"] != artifact {
        return Err(invalid());
    }
    // Reclaim can encounter contention after publishing an intent.
    let busy = match cmd {
        "independent-manage" => {
            matches!(args.first(), Some(&("list" | "inspect" | "admission")))
                && v["body"] == json!({"error":"busy"})
        }
        "independent-generation" => v["reason"] == "guard_busy" && v.get("incarnation").is_none(),
        _ => false,
    };
    if busy {
        return Err(io::ErrorKind::WouldBlock.into());
    }
    Ok(())
}

#[test]
fn safe_busy_requires_a_matching_pre_effect_refusal() {
    let mut report = json!({"schema":1,"namespace":"ns","artifact":"pin","body":{"error":"busy"}});
    let check = |cmd, op, v: &Value| check_report(cmd, &[op], v, "ns", "pin");
    let busy = io::ErrorKind::WouldBlock;
    assert_eq!(
        check("independent-manage", "inspect", &report)
            .unwrap_err()
            .kind(),
        busy
    );
    assert!(check("independent-manage", "reclaim", &report).is_ok());
    report["artifact"] = json!("other");
    assert_eq!(
        check("independent-manage", "list", &report)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    let refusal = json!({"schema":1,"namespace":"ns","artifact":"pin","reason":"guard_busy"});
    assert_eq!(
        check("independent-generation", "", &refusal)
            .unwrap_err()
            .kind(),
        busy
    );
}

fn anchor(a: &Value) -> Value {
    json!({"v":2,"host_id":a["host"],"namespace_id":a["ids"][0],"generation":a["ids"][2],"session_id":a["ids"][1],"operation_id":a["operation"],"intent_sha256":a["digest"],"artifact_sha256":a["artifact"],"profile_id":a["profile_id"],"profile_sha256":a["profile_sha256"],"retained_bytes":a["bytes"],"claim_ms":a["claim_ms"]})
}
#[derive(Debug)]
pub(super) struct EndpointRefused;
impl std::fmt::Display for EndpointRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid custody endpoint")
    }
}
impl std::error::Error for EndpointRefused {}

fn prepare_refusal(report: &Value, a: &Value, principal: &str, lease: &Value) -> Option<io::Error> {
    if report.as_object()?.len() != 6
        || report["kind"] != "prepare_refusal"
        || report["schema"] != 1
        || report["effect"] != "not_reserved_by_attempt"
        || report["stage"] != "bootstrap"
        || report["anchor"].as_object()?.len() != 11
        || report["anchor"]["ids"].as_array()?.len() != 3
        || anchor(&report["anchor"]) != *a
        || report["anchor"]["principal"] != principal
        || report["anchor"].get("lease_ms") != Some(lease)
    {
        return None;
    }
    Some(match report["reason"].as_str() {
        Some("guard_busy") => io::ErrorKind::WouldBlock.into(),
        Some("record_limit" | "resource_limit") => io::ErrorKind::QuotaExceeded.into(),
        Some("invalid_endpoint") => io::Error::new(io::ErrorKind::InvalidInput, EndpointRefused),
        _ => invalid(),
    })
}

#[test]
fn endpoint_refusal_requires_exact_native_anchor() {
    let raw = json!({"ids":["ns","sid","gen"],"operation":"op","digest":"digest",
        "bytes":65536,"claim_ms":1000,"artifact":"artifact","host":"host",
        "profile_id":"worker","profile_sha256":"profile","principal":"operator","lease_ms":3000});
    let requested = anchor(&raw);
    let report = json!({"schema":1,"kind":"prepare_refusal","stage":"bootstrap",
        "effect":"not_reserved_by_attempt","reason":"invalid_endpoint","anchor":raw});
    let result = prepare_refusal(&report, &requested, "operator", &json!(3000)).unwrap();
    assert!(result.get_ref().unwrap().is::<EndpointRefused>());
    for (key, value) in [
        ("operation", json!("other")),
        ("principal", json!("other")),
        ("lease_ms", json!(4000)),
        ("ids", json!(["ns", "sid", "gen", "extra"])),
        ("extra", json!(true)),
    ] {
        let mut bad = report.clone();
        bad["anchor"][key] = value;
        assert!(prepare_refusal(&bad, &requested, "operator", &json!(3000)).is_none());
    }
}

pub(crate) fn check_spec(p: &Profile, v: &Value) -> io::Result<()> {
    keys(
        v,
        "executable args cwd env containment stdin stdout stderr deadline_ms idle_timeout_ms drain_timeout_ms required_capabilities overflow output_bytes retention_ms cancel_plan detach_policy lease_ms",
    )?;
    let spec: sub_wire::spec::Spec = serde_json::from_value(v.clone())?;
    spec.validate()?;
    if !matches!(v["stderr"].as_str(), Some("capture" | "discard"))
        || !sub_custody::scopes().contains(&p.containment.as_str())
        || !startup::independent_policy(&spec)
        || spec.executable != p.executable
        || spec.cwd != p.cwd
        || v["env"] != json!(p.env)
        || !p.allowed_argv.contains(&spec.args)
        || spec.args.len() > 256
        || spec.args.iter().any(|a| a.len() > 65536)
        || v["containment"] != p.containment
        || v["stdin"] != p.stdin.as_str()
        || !v["idle_timeout_ms"].is_null()
        || v["cancel_plan"] != json!([["kill", 0]])
        || !matches!(
            (spec.detach_policy.as_deref(), spec.lease_ms),
            (Some("retain"), None) | (Some("terminate_on_lease_expiry"), Some(300..=300000))
        )
    {
        return Err(denied());
    }
    Ok(())
}
impl Agent {
    pub(crate) fn profile(&self, access: &Access, v: &Value) -> io::Result<Profile> {
        let name = text(&v["profile_id"])?;
        let entry = self.host.profiles.get(name).ok_or_else(denied)?;
        if !access.profiles.iter().any(|s| s == name) || v["profile_sha256"] != entry.sha256 {
            return Err(denied());
        }
        let bytes = verified_profile(&entry.path, &entry.sha256)?;
        let p: Profile = serde_json::from_value(parse_control(&bytes, LIMIT, 32)?)?;
        verified(&PathBuf::from(&p.executable), &p.executable_sha256)?;
        Ok(p)
    }
    pub(crate) async fn profile_async(
        self: &Arc<Self>,
        access: &Access,
        value: &Value,
    ) -> io::Result<Profile> {
        let this = self.clone();
        let access = access.clone();
        let value = value.clone();
        tokio::task::spawn_blocking(move || this.profile(&access, &value))
            .await
            .map_err(io::Error::other)?
    }

    pub(crate) async fn control(
        self: &Arc<Self>,
        access: &Access,
        method: &str,
        b: &Value,
        deadline: Instant,
    ) -> io::Result<Dispatch> {
        let ns = id(&b["namespace_id"])?;
        let installation = self.host.namespaces.get(ns).ok_or_else(denied)?;
        if b["host_id"] != self.host.host_id
            || !access.namespaces.iter().any(|n| n == ns)
            || access.principal != installation.principal
        {
            return Err(denied());
        }
        let can = |right: &str| access.rights.iter().any(|s| s == right);
        let (right, names) = match method {
            "plan" => (
                "launch",
                "session_id operation_id profile_id args spawn_options claim_ms profile_sha256",
            ),
            "prepare" => ("launch", "anchor lease_ms raw_start_b64"),
            "attach" => ("attach", "anchor lease_ms mode expected_epoch attach_id"),
            "list" | "admission" | "capabilities" => ("observe", ""),
            "inspect" => ("observe", "session_id"),
            "reclaim" => ("reclaim", "session_id generation operation_id reason"),
            "resume_maintenance" => ("maintain", "generation"),
            "retire_namespace" => ("maintain", "generation operation_id"),
            _ => return Err(denied()),
        };
        keys(b, &format!("host_id namespace_id {names}"))?;
        if !can(right)
            || (installation.retired && matches!(right, "launch" | "reclaim"))
            || (installation.retired && method == "retire_namespace")
        {
            return Err(denied());
        }
        let guardian = &installation.guardian;
        let run = async |cmd: &str, args: &[&str]| -> io::Result<Value> {
            let path = guardian.path.clone();
            let digest = guardian.sha256.clone();
            // Only bounded filesystem verification runs on blocking workers.
            // The async job retains admission until the spawned child is reaped.
            tokio::task::spawn_blocking(move || verified(&path, &digest))
                .await
                .map_err(io::Error::other)??;
            if Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let mut child = Command::new(&guardian.path)
                .arg(cmd)
                .arg(&installation.dir)
                .arg(ns)
                .args(args)
                .stdin(Stdio::null())
                .stderr(Stdio::null())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .map_err(io::Error::other)?;
            // Only a validated report may establish a definite refusal.
            let v = command_result(&mut child, deadline)
                .await
                .map_err(io::Error::other)?;
            if matches!(cmd, "independent-manage" | "independent-generation")
                || v["namespace"].is_string()
            {
                check_report(cmd, args, &v, ns, &guardian.sha256)?;
            }
            Ok(v)
        };
        let manage = async |args: &[&str]| -> io::Result<Value> {
            let mut report = run("independent-manage", args).await?;
            if !report["body"]["ok"].is_object() {
                return Err(invalid());
            }
            Ok(report["body"]["ok"].take())
        };
        let generation = async || -> io::Result<Value> {
            let v = run("independent-generation", &[]).await?;
            if !fixed_hex(text(&v["incarnation"])?, 16) {
                return Err(invalid());
            }
            Ok(v["incarnation"].clone())
        };
        let mut attach = None;
        let mut result = match method {
            "capabilities" => {
                let inventory = manage(&["admission"]).await?;
                json!({"generation":inventory["generation"],"agent_instance_id":self.id,"sp_major":2,"containment_available":startup::capabilities()["containment_available"],"recoverable":true,"max_frame_bytes":sub_wire::MAX_PACKET,"native_artifacts":[guardian.sha256],"limits":{"resident":32,"records":256,"retained_bytes":2147483648u64,"relay_slots":64}})
            }
            "plan" => {
                id(&b["session_id"])?;
                id(&b["operation_id"])?;
                let p = self.profile_async(access, b).await?;
                let o = &b["spawn_options"];
                let stdin = plan_stdin(o)?;
                if stdin != p.stdin {
                    return Err(denied());
                }
                let limits = &o["output"];
                keys(limits, "bytes overflow retention_ms")?;
                let claim = b["claim_ms"].as_u64().ok_or_else(invalid)?;
                if !(100..=30000).contains(&claim) || o["deadline_ms"].is_null() {
                    return Err(invalid());
                }
                let finite = o["deadline_ms"] != "infinity";
                let spec = json!({"executable":p.executable,"args":b["args"],"cwd":p.cwd,"env":p.env,"containment":o["containment"],"stdin":stdin.as_str(),"stdout":o["stdout"],"stderr":o["stderr"],"deadline_ms":finite.then_some(&o["deadline_ms"]),"idle_timeout_ms":null,"drain_timeout_ms":o["drain_timeout_ms"],"required_capabilities":[],"overflow":limits["overflow"],"output_bytes":limits["bytes"],"retention_ms":limits["retention_ms"],"cancel_plan":[["kill",0]],"detach_policy":o["detach_policy"],"lease_ms":o["lease_ms"]});
                check_spec(&p, &spec)?;
                let raw = serde_json::to_vec(&spec)?;
                if raw.len() > 245504 {
                    return Err(invalid());
                }
                let a = json!({"v":2,"host_id":b["host_id"],"namespace_id":ns,"generation":generation().await?,"session_id":id(&b["session_id"])?,"operation_id":id(&b["operation_id"])?,"intent_sha256":hash(&raw),"artifact_sha256":guardian.sha256,"profile_id":b["profile_id"],"profile_sha256":b["profile_sha256"],"retained_bytes":limits["bytes"],"claim_ms":claim});
                json!({"anchor":a,"raw_start_b64":STANDARD.encode(raw),"profile_id":b["profile_id"],"profile_sha256":b["profile_sha256"]})
            }
            "prepare" => {
                let a = &b["anchor"];
                keys(
                    a,
                    "v host_id namespace_id generation session_id operation_id intent_sha256 artifact_sha256 profile_id profile_sha256 retained_bytes claim_ms",
                )?;
                let profile = self.profile_async(access, a).await?;
                let encoded = text(&b["raw_start_b64"])?;
                let raw = STANDARD.decode(encoded).map_err(io::Error::other)?;
                if raw.len() > 245504
                    || STANDARD.encode(&raw) != encoded
                    || hash(&raw) != a["intent_sha256"]
                    || a["artifact_sha256"] != guardian.sha256
                    || a["v"] != 2
                    || a["host_id"] != b["host_id"]
                    || a["namespace_id"] != ns
                {
                    return Err(denied());
                }
                let v = parse_json(&raw)?;
                check_spec(&profile, &v)?;
                if v["output_bytes"] != a["retained_bytes"]
                    || b["lease_ms"] != v["lease_ms"]
                    || !fixed_hex(text(&a["generation"])?, 16)
                    || !a["claim_ms"]
                        .as_u64()
                        .is_some_and(|n| (100..=30000).contains(&n))
                {
                    return Err(denied());
                }
                let lease = v["lease_ms"]
                    .as_u64()
                    .map_or_else(|| "retain".to_owned(), |n| n.to_string());
                let report = run(
                    "independent-prepare",
                    &[
                        id(&a["session_id"])?,
                        text(&a["generation"])?,
                        id(&a["operation_id"])?,
                        text(&a["intent_sha256"])?,
                        &a["retained_bytes"].to_string(),
                        &a["claim_ms"].to_string(),
                        &self.host.host_id,
                        text(&a["profile_id"])?,
                        text(&a["profile_sha256"])?,
                        &access.principal,
                        &lease,
                    ],
                )
                .await?;
                if let Some(error) = prepare_refusal(&report, a, &access.principal, &v["lease_ms"])
                {
                    return Err(error);
                }
                if report["record"]["phase"] != "prepared"
                    || report["lifetime_locked"] != true
                    || report["record"]["anchor"]["principal"] != access.principal
                    || report["record"]["anchor"]["lease_ms"] != v["lease_ms"]
                    || anchor(&report["record"]["anchor"]) != *a
                {
                    return Err(invalid());
                }
                json!({"anchor":a,"phase":"prepared"})
            }
            "list" | "admission" => manage(&[method]).await?,
            "inspect" | "attach" => {
                let sid = id(if method == "inspect" {
                    &b["session_id"]
                } else {
                    &b["anchor"]["session_id"]
                })?;
                let report = manage(&["inspect", sid]).await?;
                if method == "inspect" && report["count"] == 0 && report["rows"] == json!([]) {
                    return Ok((
                        json!({"host_id":self.host.host_id,"namespace_id":ns,"generation":report["generation"],"session_id":sid,"record":null,"anchor":null,"lease_ms":null,"attach_id":null,"attachment_epoch":null}),
                        None,
                    ));
                }
                let row = &report["rows"][0];
                let dir = installation.dir.clone();
                let digest = guardian.sha256.clone();
                let namespace = ns.to_owned();
                let session = sid.to_owned();
                let principal = access.principal.clone();
                if method == "inspect" {
                    let (dir, digest, namespace, session, principal) = (
                        dir.clone(),
                        digest.clone(),
                        namespace.clone(),
                        session.clone(),
                        principal.clone(),
                    );
                    let terminal = tokio::task::spawn_blocking(move || {
                        bootstrap::inspect_terminal(&dir, &digest, &namespace, &session, &principal)
                    })
                    .await
                    .map_err(io::Error::other)??;
                    if let Some(proof) = terminal {
                        let a = anchor(&proof["anchor"]);
                        if proof["record"] != *row
                            || a["host_id"] != self.host.host_id
                            || !access.profiles.iter().any(|p| a["profile_id"] == *p)
                            || !self
                                .host
                                .profiles
                                .get(text(&a["profile_id"])?)
                                .is_some_and(|p| a["profile_sha256"] == p.sha256)
                        {
                            return Err(denied());
                        }
                        return Ok((
                            json!({"host_id":self.host.host_id,"namespace_id":ns,
                            "generation":report["generation"],"session_id":sid,"record":row,
                            "anchor":a,"lease_ms":proof["anchor"]["lease_ms"],"attachment_epoch":null,"attach_id":null}),
                            None,
                        ));
                    }
                }
                let (endpoint, auth, facts) = tokio::task::spawn_blocking(move || {
                    bootstrap::resolve(&dir, &digest, &namespace, &session, &principal)
                })
                .await
                .map_err(io::Error::other)??;
                let a = anchor(&facts);
                if a["host_id"] != self.host.host_id
                    || row["locked"] != true
                    || row["session"] != sid
                    || row["incarnation"] != a["generation"]
                    || row["bytes"] != a["retained_bytes"]
                    || !access.profiles.iter().any(|p| a["profile_id"] == *p)
                    || !self
                        .host
                        .profiles
                        .get(text(&a["profile_id"])?)
                        .is_some_and(|p| a["profile_sha256"] == p.sha256)
                {
                    return Err(denied());
                }
                if method == "inspect" {
                    let (_, _, proof) =
                        timeout_at(deadline, handshake(&endpoint, &auth, "inspect", None, None))
                            .await??;
                    json!({"generation":report["generation"],"session_id":sid,"anchor":a,"lease_ms":facts["lease_ms"],"record":row,"attachment_epoch":proof["attachment_epoch"],"attach_id":proof["attach_id"]})
                } else {
                    id(&b["attach_id"])?;
                    if !can("control")
                        || !can("observe")
                        || b["anchor"] != a
                        || b["lease_ms"] != facts["lease_ms"]
                    {
                        return Err(denied());
                    }
                    match text(&b["mode"])? {
                        "connect"
                            if !installation.retired
                                && b["expected_epoch"].is_null()
                                && can("launch") =>
                        {
                            self.profile_async(access, &a).await?;
                        }
                        "takeover"
                            if can("takeover")
                                && text(&b["expected_epoch"])?.parse::<u64>().is_ok_and(|e| {
                                    e > 0
                                        && b["expected_epoch"].as_str()
                                            == Some(e.to_string().as_str())
                                }) => {}
                        _ => return Err(denied()),
                    }
                    attach = Some((endpoint, auth));
                    json!({"anchor":a,"snapshot":row,"sp_major":2,"attach_id":b["attach_id"],"lease_ms":facts["lease_ms"],"detach_policy":if facts["lease_ms"].is_null(){"retain"}else{"terminate_on_lease_expiry"}})
                }
            }
            "reclaim" => {
                let sid = id(&b["session_id"])?;
                let op = id(&b["operation_id"])?;
                let reason = text(&b["reason"])?;
                if !(1..=256).contains(&reason.len()) {
                    return Err(denied());
                }
                let v = manage(&[
                    "reclaim",
                    sid,
                    text(&b["generation"])?,
                    installation.audit_dir.to_str().ok_or_else(invalid)?,
                    op,
                    reason,
                ])
                .await?;
                if v["operation_id"] != op
                    || v["session_id"] != sid
                    || v["generation"] != b["generation"]
                    || !matches!(v["disposition"].as_str(), Some("settled" | "never_started"))
                {
                    return Err(invalid());
                }
                v
            }
            "resume_maintenance" => {
                let v = manage(&["resume", text(&b["generation"])?]).await?;
                json!({"generation":v["generation"],"disposition":"resumed"})
            }
            "retire_namespace" => {
                let op = id(&b["operation_id"])?;
                let v = run(
                    "independent-retire",
                    &[
                        text(&b["generation"])?,
                        installation.audit_dir.to_str().ok_or_else(invalid)?,
                        op,
                    ],
                )
                .await?;
                if v["operation_id"] != op || v["retired"] != b["generation"] {
                    return Err(invalid());
                }
                json!({"operation_id":op,"generation":v["retired"],"successor_generation":v["incarnation"]})
            }
            _ => return Err(denied()),
        };
        result["host_id"] = b["host_id"].clone();
        result["namespace_id"] = json!(ns);
        Ok((result, attach))
    }
}

async fn command_result(child: &mut tokio::process::Child, deadline: Instant) -> io::Result<Value> {
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(invalid)?
        .take(LIMIT as u64 + 1);
    let result = timeout_at(deadline, async {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).await?;
        if bytes.len() > LIMIT || !child.wait().await?.success() {
            return Err(invalid());
        }
        serde_json::from_slice(&bytes).map_err(|_| invalid())
    })
    .await;
    let result = result.unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
    if result.is_err() {
        let _ = child.start_kill();
        match timeout(IO, child.wait()).await {
            Ok(status) => {
                status?;
            }
            Err(_) => {
                eprintln!("guardian command cleanup overdue; retaining admission until reaped");
                child.wait().await?;
            }
        }
    }
    result
}

#[test]
fn expired_command_is_reaped() -> io::Result<()> {
    if std::env::var_os("SUB_TEST_WAIT_ON_INPUT").is_some() {
        return io::Read::read_exact(&mut io::stdin(), &mut [0]);
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut child = Command::new(std::env::current_exe()?)
                .args(["--exact", "control::expired_command_is_reaped"])
                .env("SUB_TEST_WAIT_ON_INPUT", "1")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?;
            let _input = child.stdin.take();
            let err = command_result(&mut child, Instant::now())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
            assert!(child.try_wait()?.is_some());
            Ok(())
        })
}

#[test]
fn detached_control_job_keeps_admission_until_its_child_is_reaped() -> io::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let capacity = Arc::new(Semaphore::new(1));
            for _ in 0..16 {
                let permit = capacity
                    .clone()
                    .try_acquire_owned()
                    .map_err(io::Error::other)?;
                let (started, ready) = tokio::sync::oneshot::channel();
                let (release, resume) = tokio::sync::oneshot::channel();
                let (settled, finished) = tokio::sync::oneshot::channel();
                let job = tokio::spawn(async move {
                    let _permit = permit;
                    let mut child = Command::new(std::env::current_exe()?)
                        .args(["--exact", "control::expired_command_is_reaped"])
                        .env("SUB_TEST_WAIT_ON_INPUT", "1")
                        .stdin(Stdio::piped())
                        .stdout(Stdio::piped())
                        .kill_on_drop(true)
                        .spawn()?;
                    let _input = child.stdin.take();
                    let _ = started.send(());
                    resume.await.map_err(io::Error::other)?;
                    let result = command_result(&mut child, Instant::now()).await;
                    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
                    assert!(child.try_wait()?.is_some());
                    let _ = settled.send(());
                    Ok::<_, io::Error>(())
                });
                timeout(IO, ready).await?.map_err(io::Error::other)?;
                // Same ownership cut as serve's dropped timed-out JoinHandle.
                drop(job);
                assert_eq!(capacity.available_permits(), 0);
                release.send(()).map_err(|_| invalid())?;
                timeout(IO, finished).await?.map_err(io::Error::other)?;
                let returned = timeout(IO, capacity.acquire())
                    .await?
                    .map_err(io::Error::other)?;
                drop(returned);
                assert_eq!(capacity.available_permits(), 1);
            }
            Ok(())
        })
}

#[test]
fn profile_stdin_default_and_authorization_are_exact() -> io::Result<()> {
    let value = json!({"executable":std::env::current_exe()?,"executable_sha256":"aa".repeat(32),
        "cwd":std::env::current_dir()?,"env":[],"allowed_argv":[[]],
        "containment":if cfg!(windows) {"strong"} else {"root"}});
    let legacy: Profile = serde_json::from_value(value.clone())?;
    assert_eq!(legacy.stdin, ProfileStdin::Pipe);
    let mut closed = value.clone();
    closed["stdin"] = json!("closed");
    assert_ne!(
        hash(&serde_json::to_vec(&value)?),
        hash(&serde_json::to_vec(&closed)?)
    );
    let closed: Profile = serde_json::from_value(closed)?;
    let mut spec = json!({"executable":value["executable"],"args":[],"cwd":value["cwd"],"env":[],
        "containment":value["containment"],"stdin":"closed","stdout":"discard","stderr":"discard",
        "deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":1000,"required_capabilities":[],
        "overflow":"block","output_bytes":0,"retention_ms":1000,"cancel_plan":[["kill",0]],
        "detach_policy":"retain","lease_ms":null});
    assert!(check_spec(&closed, &spec).is_ok());
    assert!(check_spec(&legacy, &spec).is_err());
    spec["stdin"] = json!("pipe");
    assert!(check_spec(&closed, &spec).is_err());
    assert!(check_spec(&legacy, &spec).is_ok());
    for bad in [Value::Null, json!("inherit"), json!(true), json!(0)] {
        let mut invalid = value.clone();
        invalid["stdin"] = bad;
        assert!(serde_json::from_value::<Profile>(invalid).is_err());
    }
    let bytes = serde_json::to_vec(&value)?;
    let mut duplicate = bytes[..bytes.len() - 1].to_vec();
    duplicate.extend_from_slice(br#","stdin":"pipe","stdin":"closed"}"#);
    assert!(parse_control(&duplicate, LIMIT, 32).is_err());
    Ok(())
}

#[test]
fn plan_stdin_rejects_unknown_null_and_unauthorized_layout() -> io::Result<()> {
    let base = json!({"deadline_ms":"infinity","drain_timeout_ms":1000,
        "stdout":"discard","stderr":"discard","output":{"bytes":0,"overflow":"block","retention_ms":1000},
        "containment":if cfg!(windows) {"strong"} else {"root"},"detach_policy":"retain","lease_ms":null});
    assert_eq!(plan_stdin(&base)?, ProfileStdin::Pipe);
    for (value, expected) in [
        (json!("pipe"), ProfileStdin::Pipe),
        (json!("closed"), ProfileStdin::Closed),
    ] {
        let mut request = base.clone();
        request["stdin"] = value;
        assert_eq!(plan_stdin(&request)?, expected);
    }
    for bad in [Value::Null, json!("inherit"), json!(true)] {
        let mut request = base.clone();
        request["stdin"] = bad;
        assert!(plan_stdin(&request).is_err());
    }
    let mut request = base;
    request["unknown"] = true.into();
    assert!(plan_stdin(&request).is_err());
    Ok(())
}

impl Profile {
    pub(crate) fn direct_spec(self, args: &Value) -> io::Result<Value> {
        let argv: Vec<String> = serde_json::from_value(args.clone())?;
        if self.stdin != ProfileStdin::Closed
            || !self.allowed_argv.contains(&argv)
            || argv.len() > 256
            || argv.iter().any(|s| s.len() > 65536)
        {
            return Err(denied());
        }
        let spec = json!({"executable":self.executable,"args":argv,"cwd":self.cwd,"env":self.env,
             "containment":self.containment,"stdin":"closed","stdout":"capture","stderr":"capture",
             "deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":2000,
             "required_capabilities":[],"overflow":"terminate","output_bytes":65536,
             "retention_ms":1000,"cancel_plan":[["kill",0]]});
        serde_json::from_value::<spec::Spec>(spec.clone())?.validate()?;
        Ok(spec)
    }
}
