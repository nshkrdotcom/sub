//! OS-specific process ownership. The reactor alone chooses lifecycle actions.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Terminal {
    pub rows: u16,
    pub columns: u16,
    pub echo: bool,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub executable: String,
    pub args: Vec<String>,
    pub cwd: String,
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
    pub cgroup_dir: Option<String>,
    pub overflow: String,
    pub output_bytes: u64,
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
        if self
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
    fn terminal_interrupt(&mut self) -> io::Result<()> {
        Err(unsupported())
    }
}
pub struct Launched {
    pub child: Box<dyn ManagedChild>,
    pub stdin: Option<Writer>,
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
pub fn spawn(spec: &Spec, start_reader: impl FnMut(u8, Reader)) -> io::Result<Launched> {
    spec.validate()?;
    backend::spawn(spec, start_reader)
}
pub fn watch(pid: u32) -> io::Result<Box<dyn VmWatch>> {
    backend::watch(pid)
}
pub fn identity(pid: u32) -> io::Result<String> {
    backend::identity(pid)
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
