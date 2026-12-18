//! Transient START validation. No process creation, persistence or capability claim.
use crate::wire::{Frame, START, fixed_hex, invalid};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, io, path::Path};

pub const MAX_METADATA_BYTES: usize = 4096;
pub const DEFAULT_RETENTION_MS: u64 = 86_400_000;
const MAX_RETENTION_MS: u64 = 2_592_000_000;
fn default_retention_ms() -> u64 {
    DEFAULT_RETENTION_MS
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Terminal {
    pub rows: u16,
    pub columns: u16,
    pub echo: bool,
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
pub struct Spec {
    pub executable: String,
    pub args: Vec<String>,
    pub cwd: String,
    #[serde(deserialize_with = "deserialize_environment")]
    pub env: BTreeMap<String, String>,
    pub containment: String,
    pub stdin: String,
    pub stdout: String,
    pub stderr: String,
    pub terminal: Option<Terminal>,
    pub deadline_ms: Option<u64>,
    pub idle_timeout_ms: Option<u64>,
    pub drain_timeout_ms: u64,
    pub on_root_exit: String,
    pub limits: BTreeMap<String, u64>,
    pub credentials: Value,
    #[serde(default)]
    pub required_capabilities: Vec<(String, Value)>,
    pub cgroup_dir: Option<String>,
    pub overflow: String,
    pub output_bytes: u64,
    #[serde(default = "default_retention_ms")]
    pub retention_ms: u64,
    pub cancel_plan: Vec<(String, u64)>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}
impl Spec {
    pub fn validate(&self) -> io::Result<()> {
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
        if self.executable.is_empty()
            || !text(&self.executable)
            || self.args.len() > 4096
            || self.args.iter().any(|s| !text(s))
            || !matches!(self.containment.as_str(), "root" | "group" | "strong")
            || !matches!(self.stdin.as_str(), "pipe" | "closed")
            || !matches!(self.stdout.as_str(), "capture" | "discard")
            || !matches!(self.stderr.as_str(), "capture" | "discard" | "merge")
            || self.stderr == "merge" && self.stdout != "capture"
            || !matches!(
                self.on_root_exit.as_str(),
                "terminate_containment" | "wait_containment"
            )
            || !matches!(
                self.overflow.as_str(),
                "terminate" | "drop_oldest" | "block"
            )
            || self.output_bytes == 0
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
            || self
                .cgroup_dir
                .as_ref()
                .is_some_and(|s| !Path::new(s).is_absolute() || !text(s))
            || self.cancel_plan.len() > 3
            || self.cancel_plan.last().is_none_or(|(s, _)| s != "kill")
            || self.cancel_plan.iter().any(|(s, n)| {
                !matches!(s.as_str(), "interrupt" | "terminate" | "kill") || *n > 60_000
            })
        {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid_spec"));
        }
        if serde_json::to_vec(&self.metadata)
            .map_err(io::Error::other)?
            .len()
            > MAX_METADATA_BYTES
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata too large",
            ));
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
        if self.limits.iter().any(|(k, n)| {
            !matches!(k.as_str(), "memory_bytes" | "cpu_seconds" | "pids")
                || *n == 0
                || *n > 9_007_199_254_740_991
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid resource limit",
            ));
        }
        if self.credentials != json!("current") {
            let valid_id = |v: &Value| v.as_u64().is_some_and(|n| n < u32::MAX as u64);
            let valid = self.credentials.as_object().is_some_and(|m| m.len() == 3)
                && if cfg!(windows) {
                    self.terminal.is_none()
                        && self.credentials["pid"]
                            .as_u64()
                            .is_some_and(|n| n > 0 && n <= u32::MAX as u64)
                        && self.credentials["creation_time"].as_str().is_some_and(|s| {
                            s.parse::<u64>().is_ok_and(|n| n > 0 && n.to_string() == s)
                        })
                        && self.credentials["sid"].as_str().is_some_and(|s| {
                            s.len() <= 184
                                && s.starts_with("S-1-")
                                && s[4..].split('-').all(|part| {
                                    !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())
                                })
                        })
                } else {
                    valid_id(&self.credentials["uid"])
                        && valid_id(&self.credentials["gid"])
                        && self.credentials["groups"].as_array().is_some_and(|groups| {
                            groups.len() <= 65_536 && groups.iter().all(valid_id)
                        })
                };
            if !valid {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid credentials",
                ));
            }
        }
        if let Some(t) = &self.terminal
            && (t.rows == 0
                || t.columns == 0
                || t.rows > 32767
                || t.columns > 32767
                || self.stdin != "pipe"
                || self.stdout != "capture"
                || self.stderr != "capture")
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid terminal configuration",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {
    pub op_id: String,
    pub spec_digest: String,
    pub spec: Spec,
}
impl Start {
    pub fn parse(frame: &Frame) -> io::Result<Self> {
        if frame.kind != START || frame.epoch == 0 {
            return Err(invalid());
        }
        let start = Self::deserialize(frame.value()?).map_err(|_| invalid())?;
        if !fixed_hex(&start.op_id, 16) || !fixed_hex(&start.spec_digest, 32) {
            return Err(invalid());
        }
        start.spec.validate()?;
        Ok(start)
    }
}
