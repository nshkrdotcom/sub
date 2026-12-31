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
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum ProfileStdin {
    #[default]
    Pipe,
    Closed,
}
#[cfg(feature = "independent")]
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
        tokio::task::spawn_blocking(move || this.profile(&access, &value))
            .await
            .map_err(io::Error::other)?
    }
}
#[cfg(feature = "direct")]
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
             "bootstrap":null,"deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":2000,
             "required_capabilities":[],"overflow":"terminate","output_bytes":65536,
             "retention_ms":1000,"cancel_plan":[["kill",0]]});
        serde_json::from_value::<spec::Spec>(spec.clone())?.validate()?;
        Ok(spec)
    }
}
