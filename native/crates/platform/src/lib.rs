//! OS-specific process ownership. The reactor alone chooses lifecycle actions.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
pub const DEFAULT_RETENTION_MS: u64 = 86_400_000;
pub const MAX_RETENTION_MS: u64 = 2_592_000_000;
fn default_retention_ms() -> u64 {
    DEFAULT_RETENTION_MS
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Terminal {
    pub rows: u16,
    pub columns: u16,
    pub echo: bool,
}
// Keep the original map representation for small environments. Larger
// snapshots can use an array of key/value pairs without increasing the
// protocol's per-object key limit. Normalize before native launch.
fn deserialize_environment<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Environment {
        Map(BTreeMap<String, String>),
        Pairs(Vec<(String, String)>),
    }
    let entries = match Environment::deserialize(deserializer)? {
        Environment::Map(map) => map,
        Environment::Pairs(pairs) => {
            let mut map = BTreeMap::new();
            for (key, value) in pairs {
                if map.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate environment key"));
                }
            }
            map
        }
    };
    if entries.len() > 4096 {
        return Err(serde::de::Error::custom("environment entry limit"));
    }
    Ok(entries)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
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
            || self.deadline_ms == Some(0)
            || self.idle_timeout_ms == Some(0)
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
            > 4096
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata too large",
            ));
        }
        if self.required_capabilities.len() > 32 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many capability predicates",
            ));
        }
        if self
            .limits
            .values()
            .any(|n| *n == 0 || *n > 9_007_199_254_740_991)
        {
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
    pub fn executable_path(&self) -> io::Result<PathBuf> {
        let p = Path::new(&self.executable);
        if p.is_absolute() {
            return validate_executable(p.to_owned());
        }
        if p.components().count() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "executable must be absolute or a PATH name",
            ));
        }
        let path = self
            .env
            .iter()
            .find(|(k, _)| {
                if cfg!(windows) {
                    k.eq_ignore_ascii_case("PATH")
                } else {
                    *k == "PATH"
                }
            })
            .map(|(_, v)| v)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "PATH absent"))?;
        for dir in std::env::split_paths(path) {
            if !dir.is_absolute() {
                continue;
            }
            let mut candidate = dir.join(p);
            if cfg!(windows) && candidate.extension().is_none() {
                candidate.set_extension("exe");
            }
            if let Ok(p) = validate_executable(candidate) {
                return Ok(p);
            }
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            "executable not found",
        ))
    }
}
fn validate_executable(p: PathBuf) -> io::Result<PathBuf> {
    if cfg!(windows)
        && p.extension()
            .and_then(|s| s.to_str())
            .is_none_or(|s| !s.eq_ignore_ascii_case("exe"))
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported_launcher",
        ));
    }
    if !p.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "executable not found",
        ));
    }
    Ok(p)
}
pub type Reader = Box<dyn Read + Send>;
pub type Writer = Box<dyn Write + Send>;
pub trait ManagedChild: Send {
    fn maintain(&mut self) {}
    fn health(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn pid(&self) -> u32;
    fn actual(&self) -> &'static str;
    fn root_exit(&mut self) -> io::Result<Option<Value>>;
    fn signal(&mut self, stage: &str, scope: &str) -> io::Result<()>;
    fn empty(&mut self) -> io::Result<bool>;
    fn resize(&mut self, rows: u16, columns: u16) -> io::Result<()>;
    fn stats(&mut self) -> Value;
    fn finish(&mut self) -> io::Result<()>;
}
pub struct Launched {
    pub child: Box<dyn ManagedChild>,
    pub stdin: Option<Writer>,
}
/// A process was created, but launch failed before START could succeed.
/// The platform supplies observations from the original native handles.
#[derive(Debug)]
pub struct LaunchFailure {
    cause: io::Error,
    pub actual: Option<&'static str>,
    pub cleanup: Value,
}
impl std::fmt::Display for LaunchFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.cause, f)
    }
}
impl std::error::Error for LaunchFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}
impl LaunchFailure {
    pub fn get(error: &io::Error) -> Option<&Self> {
        error.get_ref()?.downcast_ref()
    }
    pub fn native_code(&self) -> Option<i32> {
        Self::get(&self.cause).map_or_else(|| self.cause.raw_os_error(), Self::native_code)
    }
    pub fn wrap(
        cause: io::Error,
        actual: Option<&'static str>,
        confirmed: Option<&str>,
    ) -> io::Error {
        // An uncertain initializer rollback must not be hidden by successful
        // cleanup of the workload itself.
        let nested_uncertain = Self::get(&cause).is_some_and(|f| f.cleanup[0] != "confirmed");
        let cleanup = match confirmed.filter(|_| !nested_uncertain) {
            Some(strength) => json!(["confirmed", strength]),
            None => json!(["unconfirmed", "observation_failed", {"launch_rollback":true}]),
        };
        io::Error::new(
            cause.kind(),
            Self {
                cause,
                actual,
                cleanup,
            },
        )
    }
}
pub trait VmWatch: Send {
    fn dead(&self) -> io::Result<bool>;
}
pub fn unsupported() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, "unsupported_capability")
}
pub fn capabilities() -> Value {
    let mut v = backend::capabilities();
    v["arch"] = json!(std::env::consts::ARCH);
    v["protocol"] = json!([1, 0]);
    v["transport"] = json!("port");
    v
}
/// Capabilities of a successfully created session, distinct from the runtime probe.
pub fn session_capabilities(spec: &Spec, actual: &str) -> Value {
    let mut value = capabilities();
    value["containment_actual"] = json!(actual);
    if cfg!(target_os = "linux") {
        if actual == "strong" {
            value["cleanup_on_guardian_death"] = json!("custodian");
            value["containment_available"] = json!(["root", "group", "strong"]);
            value["accounting_fields"] = json!([
                "pid",
                "root_cpu_ticks",
                "root_cpu_tick_hz",
                "root_resident_bytes",
                "cpu_usec",
                "memory_bytes",
                "memory_peak_bytes",
                "pids_current"
            ]);
        } else {
            value["resource_limits"] = json!(["memory_bytes", "cpu_seconds"]);
        }
    }
    if spec.terminal.is_some() {
        value["pipe_binary"] = json!(false);
        value["independent_stderr"] = json!(false);
        value["stdin_half_close"] = json!(false);
    } else {
        value["independent_stderr"] = json!(spec.stderr == "capture");
        value["stdin_half_close"] = json!(spec.stdin == "pipe");
        value["terminal"] = json!("none");
        value["terminal_resize"] = json!(false);
    }
    if cfg!(windows) && spec.terminal.is_none() {
        value["interrupt_modes"] = json!([]);
    }
    value["credentials"] = if spec.credentials == json!("current") {
        json!(["current"])
    } else if cfg!(windows) {
        json!(["windows_token"])
    } else {
        json!(["unix"])
    };
    value
}
pub fn spawn(spec: &Spec, start_reader: impl FnMut(u8, Reader)) -> io::Result<Launched> {
    spec.validate()?;
    let actual = if cfg!(windows) && spec.containment != "root" {
        "strong"
    } else {
        spec.containment.as_str()
    };
    let proposed = session_capabilities(spec, actual);
    if !spec.required_capabilities.iter().all(|(key, required)| {
        proposed.get(key).is_some_and(|value| {
            value == required
                || value
                    .as_array()
                    .is_some_and(|values| values.contains(required))
        })
    }) {
        return Err(unsupported());
    }
    backend::spawn(spec, start_reader)
}
pub fn watch(pid: u32) -> io::Result<Box<dyn VmWatch>> {
    backend::watch(pid)
}
pub fn identity(pid: u32) -> io::Result<String> {
    backend::identity(pid)
}
/// Native boot-session evidence for recovery diagnostics, not process ownership.
pub fn boot_identity() -> io::Result<String> {
    backend::boot_identity()
}
pub fn watch_identity(pid: u32, expected: &str) -> io::Result<Box<dyn VmWatch>> {
    backend::watch_identity(pid, expected)
}
/// Request interruption of a dedicated blocking pipe worker. The worker
/// retains ownership of its buffer and handle until the OS call completes.
/// On Linux parent pipes use nonblocking readiness waits instead.
pub fn interrupt_worker(worker: &std::thread::JoinHandle<()>) {
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        // A request can race with entry into the next synchronous I/O call.
        // The reactor retries until the worker has reported completion.
        if !worker.is_finished() {
            unsafe {
                windows_sys::Win32::System::IO::CancelSynchronousIo(worker.as_raw_handle());
            }
        }
    }
    #[cfg(not(windows))]
    let _ = worker;
}
pub fn detach(command: &mut std::process::Command) {
    backend::detach(command)
}
#[cfg(target_os = "linux")]
#[path = "linux/mod.rs"]
mod backend;
#[cfg(windows)]
#[path = "windows/mod.rs"]
mod backend;
#[cfg(not(any(target_os = "linux", windows)))]
#[path = "macos/mod.rs"]
mod backend;
#[cfg(target_os = "linux")]
pub use backend::custodian;

#[cfg(windows)]
#[path = "windows/security.rs"]
pub mod windows_security;

#[cfg(windows)]
pub use backend::console_echo;

#[cfg(all(test, any(target_os = "linux", windows)))]
mod launch_tests;

#[cfg(test)]
mod environment_tests {
    use super::*;
    use serde::de::IntoDeserializer;

    #[test]
    fn environment_wire_forms_preserve_values_and_reject_ambiguous_pairs() {
        let entries: BTreeMap<_, _> = (0..129)
            .map(|n| (format!("SUB_ENV_{n}"), format!("value-{n}")))
            .collect();
        let pairs: Vec<_> = entries.iter().collect();
        assert_eq!(
            deserialize_environment(json!(pairs).into_deserializer()).unwrap(),
            entries
        );
        assert_eq!(
            deserialize_environment(json!({"PATH":"", "HOME":"example"}).into_deserializer())
                .unwrap(),
            BTreeMap::from([
                ("HOME".into(), "example".into()),
                ("PATH".into(), "".into())
            ])
        );
        for invalid in [
            json!([["A", "first"], ["A", "second"]]),
            json!([["A"]]),
            json!([["A", 1]]),
            json!([["A", "value", "extra"]]),
            json!((0..4097).map(|n| (format!("K{n}"), "")).collect::<Vec<_>>()),
        ] {
            assert!(deserialize_environment(invalid.into_deserializer()).is_err());
        }
    }
}
