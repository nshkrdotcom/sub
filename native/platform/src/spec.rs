//! Transient START validation. No process creation, persistence or capability claim.
use crate::wire::{Frame, START, SpecDigest, StartOperation, invalid};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, io, path::Path};

pub const DEFAULT_RETENTION_MS: u64 = 86_400_000;
const MAX_RETENTION_MS: u64 = 2_592_000_000;
fn default_retention_ms() -> u64 {
    DEFAULT_RETENTION_MS
}
// Environments use bounded key/value pairs on the wire, independent of the
// control object's key limit. Reject duplicates before normalizing for launch.
fn deserialize_environment<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let pairs = Vec::<(String, String)>::deserialize(deserializer)?;
    if pairs.len() > 4096 {
        return Err(serde::de::Error::custom("environment entry limit"));
    }
    let count = pairs.len();
    let env: BTreeMap<_, _> = pairs.into_iter().collect();
    if env.len() != count
        || (cfg!(windows)
            && env
                .keys()
                .map(|k| k.to_uppercase())
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != count)
    {
        return Err(serde::de::Error::custom("duplicate environment key"));
    }
    Ok(env)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Terminal {
    revision: u8,
    rows: u16,
    cols: u16,
}

// Omission means pipes. An explicit null must never select them.
fn terminal<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Terminal>, D::Error> {
    Terminal::deserialize(d).map(Some)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    #[serde(default, deserialize_with = "terminal")]
    pub terminal: Option<Terminal>,
    pub detach_policy: Option<String>,
    pub lease_ms: Option<u64>,
    pub executable: String,
    pub args: Vec<String>,
    pub cwd: String,
    #[serde(deserialize_with = "deserialize_environment")]
    pub env: BTreeMap<String, String>,
    pub containment: Containment,
    pub stdin: Stdin,
    pub stdout: Stdout,
    pub stderr: Route,
    // A missing deadline must never silently authorize indefinite custody.
    #[serde(deserialize_with = "Option::deserialize")]
    pub deadline_ms: Option<u64>,
    pub idle_timeout_ms: Option<u64>,
    pub drain_timeout_ms: u64,
    #[serde(default)]
    pub required_capabilities: Vec<(String, Value)>,
    pub overflow: String,
    pub output_bytes: u64,
    #[serde(default = "default_retention_ms")]
    pub retention_ms: u64,
    pub cancel_plan: Vec<(String, u64)>,
}
fn valid_plan(plan: &[(String, u64)]) -> bool {
    let Some(((last, 0), stages)) = plan.split_last() else {
        return false;
    };
    last == "kill"
        && match stages {
            [] => true,
            [(s, ms)] => matches!(s.as_str(), "interrupt" | "terminate") && *ms <= 60_000,
            [(a, t), (b, u)] => {
                a == "interrupt" && b == "terminate" && *t <= 60_000 && *u <= 60_000
            }
            _ => false,
        }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Containment {
    Root,
    Group,
    Strong,
}
impl Containment {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Root => "root",
            Self::Group => "group",
            Self::Strong => "strong",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Stdin {
    Pipe,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Stdout {
    Capture,
    Discard,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Route {
    Capture,
    Merge,
    Discard,
}

pub struct Layout {
    pub input: bool,
    pub stdout: bool,
    pub stderr: Route,
}

impl Spec {
    /// Resolve the host offer once. Requirements and later observations use
    /// the same facts, even if the host also supports a different I/O mode.
    pub fn direct_profile(&self, mut cap: Value) -> Option<Value> {
        if self.detach_policy.is_some() || self.lease_ms.is_some() || cap["supported"] != true {
            return None;
        }
        if let Some(grid) = &self.terminal {
            let backend = match cap["platform"].as_str()? {
                "linux" => "unix_pty",
                "windows" => "conpty",
                _ => return None,
            };
            // Provisional until both implementations have resource measurements.
            if cap["terminal"] != backend
                || cap["terminal_revision"] != grid.revision
                || grid.rows > 512
                || grid.cols > 512
                || u32::from(grid.rows).checked_mul(u32::from(grid.cols))? > 262_144
            {
                return None;
            }
            for key in ["pipe_binary", "independent_stderr", "stdin_half_close"] {
                cap[key] = false.into();
            }
            let limits = cap["limitations"].as_array_mut()?;
            limits.push("terminal_no_half_close".into());
            limits.push("terminal_control_byte_explicit".into());
        } else {
            cap["terminal"] = "none".into();
            cap["terminal_resize"] = false.into();
            cap.as_object_mut()?.remove("terminal_revision");
        }
        cap["containment_actual"] = self.containment.as_str().into();
        self.required_capabilities
            .iter()
            .all(|(key, want)| {
                cap.get(key).is_some_and(|got| {
                    got == want || got.as_array().is_some_and(|items| items.contains(want))
                })
            })
            .then_some(cap)
    }

    pub fn layout(&self) -> Layout {
        Layout {
            input: self.stdin == Stdin::Pipe,
            stdout: self.stdout == Stdout::Capture,
            stderr: self.stderr,
        }
    }

    pub fn validate(&self) -> io::Result<()> {
        if let Some(t) = &self.terminal
            && (t.revision != 1
                || !(1..=32767).contains(&t.rows)
                || !(1..=32767).contains(&t.cols)
                || self.stdin != Stdin::Pipe
                || self.stdout != Stdout::Capture
                || self.stderr != Route::Merge)
        {
            return Err(invalid());
        }
        let text = |s: &str| !s.contains('\0');
        if !Path::new(&self.cwd).is_absolute() || !text(&self.cwd) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid cwd"));
        }
        if self.env.len() > 4096
            || self
                .env
                .iter()
                .any(|(k, v)| k.is_empty() || k.contains('=') || !text(k) || !text(v))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid environment",
            ));
        }
        if !Path::new(&self.executable).is_absolute()
            || (cfg!(windows)
                && Path::new(self.executable.trim_end_matches(['.', ' ']))
                    .extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|ext| {
                        ["cmd", "bat", "ps1"]
                            .iter()
                            .any(|x| ext.eq_ignore_ascii_case(x))
                    }))
            || !text(&self.executable)
            || self.args.len() > 4096
            || self.args.iter().any(|s| !text(s))
            || (self.stderr == Route::Merge && self.stdout == Stdout::Discard)
            || !matches!(
                self.overflow.as_str(),
                "terminate" | "drop_oldest" | "block"
            )
            || (self.output_bytes == 0)
                != (self.stdout == Stdout::Discard && self.stderr == Route::Discard)
            || self.output_bytes > 64 * 1024 * 1024
            || !(1..=MAX_RETENTION_MS).contains(&self.retention_ms)
            || self.drain_timeout_ms == 0
            || self.drain_timeout_ms > 60_000
            || self
                .deadline_ms
                .is_some_and(|n| !(1..=9_007_199_254_740_991).contains(&n))
            || self
                .idle_timeout_ms
                .is_some_and(|n| !(1..=9_007_199_254_740_991).contains(&n))
            || !valid_plan(&self.cancel_plan)
        {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid_spec"));
        }
        if self.required_capabilities.len() > 32
            || self.required_capabilities.iter().any(|(_, v)| {
                !(v.is_null() || v.is_boolean() || v.is_string() || v.is_i64() || v.is_u64())
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many capability predicates",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {
    pub op_id: StartOperation,
    pub spec_digest: SpecDigest,
    pub spec: Spec,
}
impl Start {
    pub fn parse(frame: &Frame) -> io::Result<Self> {
        if frame.kind != START || frame.epoch == 0 {
            return Err(invalid());
        }
        let start = Self::deserialize(frame.value()?).map_err(|_| invalid())?;
        start.spec.validate()?;
        Ok(start)
    }
}
