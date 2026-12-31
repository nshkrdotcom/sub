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
    pub(super) direct: Option<DirectPolicy>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DirectPolicy {
    pub lease_ms:u64,
    stdout:Vec<String>, stderr:Vec<String>, overflow:Vec<String>,
    max_output_bytes:u64, max_retention_ms:u64,
    cancel_plans:Vec<Value>, allow_unbounded_workload:bool,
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
        #[cfg(all(test,feature="independent"))]
        gates::enter(&entry.path)?;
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
}
#[cfg(feature = "direct")]
impl Profile {
    pub(crate) fn direct_spec(&self, args: &Value, options:&Value) -> io::Result<Value> {
        keys(options,"stdin stdout stderr containment bootstrap deadline_ms idle_timeout_ms drain_timeout_ms required_capabilities overflow output_bytes retention_ms cancel_plan")?;
        let policy=self.direct.as_ref().ok_or_else(denied)?;
        let argv: Vec<String> = serde_json::from_value(args.clone())?;
        if !self.allowed_argv.contains(&argv)
            || argv.len() > 256
            || argv.iter().any(|s| s.len() > 65536)
            || !(1000..=60_000).contains(&policy.lease_ms)
            || options["stdin"]!=self.stdin.as_str()
            || !policy.stdout.iter().any(|s|options["stdout"]==*s)
            || !policy.stderr.iter().any(|s|options["stderr"]==*s)
            || !policy.overflow.iter().any(|s|options["overflow"]==*s)
            || options["output_bytes"].as_u64().is_none_or(|n|n>policy.max_output_bytes)
            || options["retention_ms"].as_u64().is_none_or(|n|n>policy.max_retention_ms)
            || (!options["containment"].is_null() && options["containment"]!=self.containment)
            || (!options["bootstrap"].is_null() && !self.allow_bootstrap)
            || (options["deadline_ms"].is_null() && !policy.allow_unbounded_workload)
            || !policy.cancel_plans.contains(&options["cancel_plan"])
            || !sub_custody::scopes().contains(&self.containment.as_str())
        {
            return Err(denied());
        }
        let mut spec=options.clone();
        spec["executable"]=json!(self.executable); spec["args"]=json!(argv);
        let mut environment=self.env.clone();
        environment.sort_by(|left,right|left.0.cmp(&right.0));
        if environment.windows(2).any(|pair|pair[0].0==pair[1].0) { return Err(denied()); }
        spec["cwd"]=json!(self.cwd); spec["env"]=json!(environment);
        spec["containment"]=json!(self.containment);
        serde_json::from_value::<spec::Spec>(spec.clone())?.validate()?;
        Ok(spec)
    }
}


#[cfg(all(test,feature="independent"))]
pub(crate) mod gates {
    use super::*;
    use std::sync::{Mutex,OnceLock,mpsc};
    struct Gate {entered:Mutex<Option<tokio::sync::oneshot::Sender<()>>>,released:Mutex<mpsc::Receiver<()>>}
    static GATES:OnceLock<Mutex<BTreeMap<PathBuf,Arc<Gate>>>>=OnceLock::new();
    pub struct Guard {path:PathBuf,release:mpsc::SyncSender<()>}
    impl Guard {pub fn release(&self) {let _=self.release.try_send(());}}
    impl Drop for Guard {fn drop(&mut self) {
        self.release();if let Ok(mut gates)=GATES.get_or_init(Default::default).lock() {gates.remove(&self.path);}
    }}
    pub fn install(path:PathBuf)->(Guard,tokio::sync::oneshot::Receiver<()>) {
        let (entered,receipt)=tokio::sync::oneshot::channel();let (release,released)=mpsc::sync_channel(1);
        let gate=Arc::new(Gate {entered:Mutex::new(Some(entered)),released:Mutex::new(released)});
        assert!(GATES.get_or_init(Default::default).lock().unwrap().insert(path.clone(),gate).is_none());
        (Guard {path,release},receipt)
    }
    pub(super) fn enter(path:&PathBuf)->io::Result<()> {
        let gate=GATES.get_or_init(Default::default).lock().map_err(|_|invalid())?.get(path).cloned();
        if let Some(gate)=gate {
            if let Some(entered)=gate.entered.lock().map_err(|_|invalid())?.take() {let _=entered.send(());}
            gate.released.lock().map_err(|_|invalid())?.recv_timeout(Duration::from_secs(10)).map_err(io::Error::other)?;
        }
        Ok(())
    }
}
