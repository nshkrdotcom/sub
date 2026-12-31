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
    #[serde(default)]
    pub(super) direct: Option<DirectPolicy>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DirectPolicy {
    pub variant:String,
    pub lease_ms:u64,
    pub stdin:Vec<String>,
    pub stdout:Vec<String>,
    pub stderr:Vec<String>,
    pub overflow:Vec<String>,
    pub max_output_bytes:u64,
    pub max_retention_ms:u64,
    pub allow_unlimited_workload:bool,
    pub allow_idle_timeout:bool,
    pub cancel_plans:Vec<Vec<(String,u64)>>,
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
        let slot=self.ordinary.clone().try_acquire_owned().map_err(|_|io::ErrorKind::WouldBlock)?;
        let bytes=self.bytes.clone().try_acquire_many_owned(CHARGE).map_err(|_|io::ErrorKind::WouldBlock)?;
        tokio::task::spawn_blocking(move || {let _held=(slot,bytes);this.profile(&access, &value)})
            .await
            .map_err(io::Error::other)?
    }
}
impl Profile {
    pub(crate) fn direct_spec(&self,args:&Value,options:&Value)->io::Result<Value> {
        keys(options,"bootstrap containment stdin stdout stderr deadline_ms idle_timeout_ms drain_timeout_ms required_capabilities overflow output_bytes retention_ms cancel_plan")?;
        let mut spec=options.clone();
        spec["executable"]=self.executable.clone().into();spec["cwd"]=self.cwd.clone().into();
        spec["env"]=json!(self.env);spec["args"]=args.clone();
        if spec["containment"].is_null(){spec["containment"]=self.containment.clone().into();}
        self.check_direct(&spec)?;Ok(spec)
    }
    pub(crate) fn check_direct(&self,value:&Value)->io::Result<()> {
        keys(value,"bootstrap executable args cwd env containment stdin stdout stderr deadline_ms idle_timeout_ms drain_timeout_ms required_capabilities overflow output_bytes retention_ms cancel_plan")?;
        let spec:spec::Spec=serde_json::from_value(value.clone())?;spec.validate()?;
        let policy=self.direct.as_ref().ok_or_else(denied)?;
        let plan:Vec<(String,u64)>=serde_json::from_value(value["cancel_plan"].clone())?;
        if !matches!(policy.variant.as_str(),"full"|"lean") || !(1000..=60_000).contains(&policy.lease_ms)
            || policy.stdin.len()>2 || policy.stdout.len()>2 || policy.stderr.len()>3 || policy.overflow.len()>3
            || policy.cancel_plans.len()>8 || policy.max_output_bytes>64*1024*1024 || policy.max_retention_ms>2_592_000_000
            || value["executable"]!=self.executable || value["cwd"]!=self.cwd || value["env"]!=json!(self.env)
            || !self.allowed_argv.contains(&spec.args) || spec.args.len()>256 || spec.args.iter().any(|arg|arg.len()>65_536)
            || value["containment"]!=self.containment || !sub_custody::scopes().contains(&self.containment.as_str())
            || !policy.stdin.iter().any(|v|value["stdin"]==*v) || !policy.stdout.iter().any(|v|value["stdout"]==*v)
            || !policy.stderr.iter().any(|v|value["stderr"]==*v) || !policy.overflow.iter().any(|v|value["overflow"]==*v)
            || spec.output_bytes>policy.max_output_bytes || spec.retention_ms>policy.max_retention_ms
            || (spec.bootstrap.is_some()&&!self.allow_bootstrap) || (spec.deadline_ms.is_none()&&!policy.allow_unlimited_workload)
            || (!value["idle_timeout_ms"].is_null()&&!policy.allow_idle_timeout) || !policy.cancel_plans.contains(&plan)
            || (policy.variant=="lean" && (value["stdin"]!="closed"||value["stdout"]!="discard"||value["stderr"]!="discard")) {
            return Err(denied());
        }
        Ok(())
    }
}
