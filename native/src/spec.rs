//! Transient START validation. No process creation, persistence or capability claim.
use crate::wire::{Frame, START, fixed_hex, invalid};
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
            || !matches!(self.containment.as_str(), "root" | "strong")
            || !matches!(self.stdin.as_str(), "pipe" | "closed")
            || !matches!(self.stdout.as_str(), "capture" | "discard")
            || !matches!(self.stderr.as_str(), "capture" | "discard" | "merge")
            || self.stderr == "merge" && self.stdout != "capture"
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
            || self.cancel_plan.len() > 3
            || self.cancel_plan.last().is_none_or(|(s, _)| s != "kill")
            || self.cancel_plan.iter().any(|(s, n)| {
                !matches!(s.as_str(), "interrupt" | "terminate" | "kill") || *n > 60_000
            })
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
