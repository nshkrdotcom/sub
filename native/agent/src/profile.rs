use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    pub(super) executable: String,
    executable_sha256: String,
    pub(super) cwd: String,
    pub(super) env: Vec<(String, String)>,
    pub(super) allowed_argv: Vec<Vec<String>>,
    pub(super) containment: String,
    #[serde(default)]
    pub(super) stdin: ProfileStdin,
    #[serde(default)]
    pub(super) allow_bootstrap: bool,
    /// Explicit authorization, independent of helper capability. An omitted
    /// Direct policy grants no Direct launch; Independent profiles stay valid.
    #[cfg_attr(
        not(feature = "direct"),
        expect(
            dead_code,
            reason = "all agents parse the same pinned profile, only Direct consumes this policy"
        )
    )]
    pub(super) direct: Option<DirectPolicy>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(
    not(feature = "direct"),
    expect(
        dead_code,
        reason = "all agents parse the same pinned profile, only Direct consumes this policy"
    )
)]
pub(super) struct DirectPolicy {
    pub lease_ms: u64,
    stdout: Vec<String>,
    stderr: Vec<String>,
    overflow: Vec<String>,
    max_output_bytes: u64,
    max_retention_ms: u64,
    cancel_plans: Vec<Value>,
    allow_unbounded_workload: bool,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum ProfileStdin {
    #[default]
    Pipe,
    Closed,
}
impl ProfileStdin {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Pipe => "pipe",
            Self::Closed => "closed",
        }
    }
}
impl Agent {
    pub(crate) fn profile(&self, access: &Access, v: &Value) -> io::Result<Profile> {
        let name = text(&v["profile_id"])?;
        let entry = self.host.profiles.get(name).ok_or_else(denied)?;
        if !access.profiles.iter().any(|s| s == name) || v["profile_sha256"] != entry.sha256 {
            return Err(denied());
        }
        #[cfg(all(test, feature = "independent"))]
        gates::enter(&entry.path)?;
        let bytes = verified_profile(&entry.path, &entry.sha256)?;
        let p: Profile = serde_json::from_value(parse_control(&bytes, LIMIT, 32)?)?;
        verified(&PathBuf::from(&p.executable), &p.executable_sha256)?;
        Ok(p)
    }
    #[cfg(feature = "independent")]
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
}
#[cfg(feature = "direct")]
impl Profile {
    pub(crate) fn direct_spec(&self, args: &Value, options: &Value) -> io::Result<Value> {
        keys(
            options,
            "stdin stdout stderr containment bootstrap deadline_ms idle_timeout_ms drain_timeout_ms required_capabilities overflow output_bytes retention_ms cancel_plan",
        )?;
        let policy = self.direct.as_ref().ok_or_else(denied)?;
        let argv: Vec<String> = serde_json::from_value(args.clone())?;
        if !self.allowed_argv.contains(&argv)
            || argv.len() > 256
            || argv.iter().any(|s| s.len() > 65536)
            || !(1000..=60_000).contains(&policy.lease_ms)
            || options["stdin"] != self.stdin.as_str()
            || !policy.stdout.iter().any(|s| options["stdout"] == *s)
            || !policy.stderr.iter().any(|s| options["stderr"] == *s)
            || !policy.overflow.iter().any(|s| options["overflow"] == *s)
            || options["output_bytes"]
                .as_u64()
                .is_none_or(|n| n > policy.max_output_bytes)
            || options["retention_ms"]
                .as_u64()
                .is_none_or(|n| n > policy.max_retention_ms)
            || (!options["containment"].is_null() && options["containment"] != self.containment)
            || (!options["bootstrap"].is_null() && !self.allow_bootstrap)
            || (options["deadline_ms"].is_null() && !policy.allow_unbounded_workload)
            || !policy.cancel_plans.contains(&options["cancel_plan"])
            || !sub_custody::scopes().contains(&self.containment.as_str())
        {
            return Err(denied());
        }
        let mut spec = options.clone();
        spec["executable"] = json!(self.executable);
        spec["args"] = json!(argv);
        let mut environment = self.env.clone();
        environment.sort_by(|left, right| left.0.cmp(&right.0));
        if environment.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(denied());
        }
        spec["cwd"] = json!(self.cwd);
        spec["env"] = json!(environment);
        spec["containment"] = json!(self.containment);
        serde_json::from_value::<spec::Spec>(spec.clone())?.validate()?;
        if serde_json::to_vec(&spec)?.len() > spec::MAX_RAW_SPEC_BYTES {
            return Err(denied());
        }
        Ok(spec)
    }
}

#[cfg(all(test, feature = "direct", feature = "independent"))]
#[test]
#[ignore = "Q09 supplies exact signed native reader and closed target/source input"]
fn foundation_bootstrap_profiles() -> io::Result<()> {
    use std::io::Write;
    let input = std::env::var_os("SUB_FOUNDATION_BOOTSTRAP_PROFILE_INPUT").ok_or_else(invalid)?;
    let config = parse_control(&std::fs::read(input)?, 65_536, 32)?;
    keys(
        &config,
        "schema target source_identity seed fixture work output",
    )?;
    if config["schema"] != "sub.foundation.bootstrap-profile-input/1" {
        return Err(invalid());
    }
    let fixture = config["fixture"]["path"].as_str().ok_or_else(invalid)?;
    let bytes = std::fs::read(fixture)?;
    if config["fixture"]["bytes"] != bytes.len() || config["fixture"]["sha256"] != hash(&bytes) {
        return Err(invalid());
    }
    let work = PathBuf::from(config["work"].as_str().ok_or_else(invalid)?);
    std::fs::create_dir(&work)?;
    let base = json!({"executable":fixture,"executable_sha256":hash(&bytes),"cwd":work,"env":[],
        "allowed_argv":[[]],"containment":if cfg!(windows) {"strong"} else {"root"},"stdin":"closed",
        "direct":{"lease_ms":5000,"stdout":["discard"],"stderr":["discard"],"overflow":["block"],
          "max_output_bytes":0,"max_retention_ms":60000,"cancel_plans":[[["kill",0]]],"allow_unbounded_workload":true}});
    let options = json!({"stdin":"closed","stdout":"discard","stderr":"discard","containment":base["containment"],
        "bootstrap":{"bytes_hex":"00ff0080"},"deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":1000,
        "required_capabilities":[],"overflow":"block","output_bytes":0,"retention_ms":60000,"cancel_plan":[["kill",0]]});
    let load = |label: &str, value: &Value| -> io::Result<Profile> {
        let path = work.join(format!("{label}.json"));
        let raw = serde_json::to_vec(value)?;
        std::fs::write(&path, &raw)?;
        let pinned = verified_profile(&path, &hash(&raw))?;
        let profile: Profile = serde_json::from_value(parse_control(&pinned, LIMIT, 32)?)?;
        verified(
            &PathBuf::from(&profile.executable),
            &profile.executable_sha256,
        )?;
        Ok(profile)
    };
    let independent = |profile: &Profile, options: &Value| -> io::Result<()> {
        let mut value = options.clone();
        value["executable"] = json!(profile.executable);
        value["cwd"] = json!(profile.cwd);
        value["env"] = json!(profile.env);
        value["args"] = json!([]);
        value["detach_policy"] = json!("retain");
        value["lease_ms"] = Value::Null;
        crate::control::check_spec(profile, &value)
    };
    let check = |profile: &Profile, options: &Value, want: bool| -> io::Result<()> {
        if profile.direct_spec(&json!([]), options).is_ok() != want
            || independent(profile, options).is_ok() != want
        {
            return Err(invalid());
        }
        Ok(())
    };
    let mut rows = Vec::new();
    let default = load("default", &base)?;
    check(&default, &options, false)?;
    rows.push(
        json!({"case":"default_denies_bootstrap","direct_denied":true,"independent_denied":true}),
    );
    let mut explicit = base.clone();
    explicit["allow_bootstrap"] = json!(false);
    check(&load("denied", &explicit)?, &options, false)?;
    rows.push(json!({"case":"explicit_denial","no_stdin_substitution":true}));
    explicit["allow_bootstrap"] = json!(true);
    let allowed = load("permitted", &explicit)?;
    for hex in [String::new(), "00ff0080".into(), "ab".repeat(4096)] {
        let mut selected = options.clone();
        selected["bootstrap"] = json!({"bytes_hex":hex});
        check(&allowed, &selected, true)?;
        let resolved = allowed.direct_spec(&json!([]), &selected)?;
        if resolved["bootstrap"] != selected["bootstrap"] || resolved["stdin"] != "closed" {
            return Err(invalid());
        }
    }
    rows.push(json!({"case":"explicit_permission","exact_empty_opaque_maximum":true}));
    let mut absent = options.clone();
    absent["bootstrap"] = Value::Null;
    check(&default, &absent, true)?;
    rows.push(json!({"case":"null_without_permission","null_preserved":true}));
    for bad in [
        json!({"bytes_hex":"FF"}),
        json!({"bytes_hex":"0"}),
        json!({"bytes_hex":"zz"}),
        json!({"bytes_hex":"00","extra":true}),
        json!({"bytes_hex":"00".repeat(4097)}),
    ] {
        let mut selected = options.clone();
        selected["bootstrap"] = bad;
        check(&allowed, &selected, false)?;
    }
    rows.push(json!({"case":"malformed_canonical","both_modes_refused":true}));
    let mut oversized = explicit.clone();
    oversized["env"] = json!([["LARGE", "x".repeat(245_504)]]);
    check(&load("oversized", &oversized)?, &options, false)?;
    rows.push(json!({"case":"aggregate_limit","before_forwarding":true}));
    for (index, name) in [
        "SUB_BOOTSTRAP_FD",
        "SUB_BOOTSTRAP_HANDLE",
        if cfg!(windows) {
            "sub_bootstrap_handle"
        } else {
            "SUB_BOOTSTRAP_HANDLE"
        },
    ]
    .iter()
    .enumerate()
    {
        let mut value = explicit.clone();
        value["env"] = json!([[name, "7"]]);
        check(
            &load(&format!("reserved-{index}"), &value)?,
            &options,
            false,
        )?;
    }
    rows.push(
        json!({"case":"resolved_environment","native_windows_case_insensitive":cfg!(windows)}),
    );
    let raw = serde_json::to_string(&explicit)?;
    let duplicate = raw.replacen(
        "\"allow_bootstrap\":true",
        "\"allow_bootstrap\":false,\"allow_bootstrap\":true",
        1,
    );
    if parse_control(duplicate.as_bytes(), LIMIT, 32).is_ok() {
        return Err(invalid());
    }
    rows.push(json!({"case":"duplicate_profile","rejected":true}));
    let mut unknown = explicit;
    unknown["bootstrap_encoding"] = json!("alternate");
    if serde_json::from_value::<Profile>(unknown).is_ok() {
        return Err(invalid());
    }
    rows.push(json!({"case":"unknown_profile","rejected":true}));
    let report = json!({"schema":"sub.foundation.bootstrap-profile/1","owner_pid":std::process::id(),
        "target":config["target"],"source_identity":config["source_identity"],"seed":config["seed"],
        "fixture":config["fixture"],"cases":rows,"cleanup":"complete"});
    let mut output = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(config["output"].as_str().ok_or_else(invalid)?)?;
    output.write_all(&serde_json::to_vec(&report)?)?;
    output.sync_all()
}

#[cfg(all(test, feature = "independent"))]
pub(crate) mod gates {
    use super::*;
    use std::sync::{Mutex, OnceLock, mpsc};
    struct Gate {
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        released: Mutex<mpsc::Receiver<()>>,
    }
    static GATES: OnceLock<Mutex<BTreeMap<PathBuf, Arc<Gate>>>> = OnceLock::new();
    pub struct Guard {
        path: PathBuf,
        release: mpsc::SyncSender<()>,
    }
    impl Guard {
        pub fn release(&self) {
            let _ = self.release.try_send(());
        }
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            self.release();
            if let Ok(mut gates) = GATES.get_or_init(Default::default).lock() {
                gates.remove(&self.path);
            }
        }
    }
    pub fn install(path: PathBuf) -> (Guard, tokio::sync::oneshot::Receiver<()>) {
        let (entered, receipt) = tokio::sync::oneshot::channel();
        let (release, released) = mpsc::sync_channel(1);
        let gate = Arc::new(Gate {
            entered: Mutex::new(Some(entered)),
            released: Mutex::new(released),
        });
        assert!(
            GATES
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .insert(path.clone(), gate)
                .is_none()
        );
        (Guard { path, release }, receipt)
    }
    pub(super) fn enter(path: &PathBuf) -> io::Result<()> {
        let gate = GATES
            .get_or_init(Default::default)
            .lock()
            .map_err(|_| invalid())?
            .get(path)
            .cloned();
        if let Some(gate) = gate {
            if let Some(entered) = gate.entered.lock().map_err(|_| invalid())?.take() {
                let _ = entered.send(());
            }
            gate.released
                .lock()
                .map_err(|_| invalid())?
                .recv_timeout(Duration::from_secs(10))
                .map_err(io::Error::other)?;
        }
        Ok(())
    }
}
