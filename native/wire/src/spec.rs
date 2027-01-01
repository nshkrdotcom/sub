//! Transient START validation. No process creation, persistence or capability claim.
use crate::{Frame, START, SpecDigest, StartOperation, invalid};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, io, path::Path};

pub const DEFAULT_RETENTION_MS: u64 = 86_400_000;
pub const MAX_RAW_SPEC_BYTES: usize = 245_504;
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
    pub revision: u8,
    pub rows: u16,
    pub cols: u16,
}

// Omission means pipes. An explicit null must never select them.
fn terminal<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Terminal>, D::Error> {
    Terminal::deserialize(d).map(Some)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    // Required canonical key; omission is not another bootstrap encoding.
    #[serde(deserialize_with = "Option::deserialize")]
    pub bootstrap: Option<Bootstrap>,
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
            || self.env.keys().any(|key| reserved_locator(key))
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
                .is_some_and(|n| !(1..=86_400_000).contains(&n))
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

pub fn reserved_locator(key: &str) -> bool {
    const KEYS: [&str; 2] = ["SUB_BOOTSTRAP_FD", "SUB_BOOTSTRAP_HANDLE"];
    KEYS.iter().any(|reserved| {
        if cfg!(windows) {
            key.eq_ignore_ascii_case(reserved)
        } else {
            key == *reserved
        }
    })
}

#[derive(Clone)]
pub struct Bootstrap(Vec<u8>);
impl Bootstrap {
    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn digest(&self) -> String {
        digest(&self.0)
    }
}
impl std::fmt::Debug for Bootstrap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bootstrap")
            .field("bytes", &self.len())
            .field("sha256", &self.digest())
            .finish()
    }
}
impl<'de> Deserialize<'de> for Bootstrap {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Encoded {
            bytes_hex: String,
        }
        let encoded = Encoded::deserialize(d)?;
        let text = encoded.bytes_hex.as_bytes();
        if text.len() > 8192
            || text.len() % 2 != 0
            || !text.iter().all(|&c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(serde::de::Error::custom("invalid bootstrap encoding"));
        }
        let digit = |c: u8| if c <= b'9' { c - b'0' } else { c - b'a' + 10 };
        Ok(Self(
            text.as_chunks::<2>()
                .0
                .iter()
                .map(|p| digit(p[0]) * 16 + digit(p[1]))
                .collect(),
        ))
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

use sha2::{Digest, Sha256};
pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

// BEAM hashes JSON.encode!(spec.native). Check the original nested spec bytes,
// not a serde reserialization (which could reorder fields or escape text).
pub fn verified_start(frame: &Frame) -> io::Result<Start> {
    #[derive(serde::Deserialize)]
    struct Raw<'a> {
        #[serde(borrow)]
        spec: &'a serde_json::value::RawValue,
    }
    let start = Start::parse(frame)?;
    let raw: Raw<'_> = serde_json::from_slice(frame.payload()).map_err(|_| invalid())?;
    if raw.spec.get().len() > MAX_RAW_SPEC_BYTES
        || digest(raw.spec.get().as_bytes()) != start.spec_digest.as_str()
    {
        return Err(invalid());
    }
    Ok(start)
}
