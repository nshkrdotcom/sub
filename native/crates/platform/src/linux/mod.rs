//! Linux process groups, pidfds, delegated cgroups, and controlling PTYs.
use super::*;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::{self as rx, AtFlags, Mode, OFlags},
    io::Errno,
    process::{self as rp, Pid, PidfdFlags, Signal, WaitId, WaitIdOptions, WaitOptions},
};
use std::{
    ffi::{CStr, CString},
    fs::{self, File},
    io::{Seek, SeekFrom},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{ffi::OsStrExt, fs::MetadataExt, process::CommandExt},
    },
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
fn cv(n: libc::c_int) -> io::Result<()> {
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
fn checked_pid(pid: u32) -> io::Result<Pid> {
    // Zero and out-of-range IDs must not become wildcard or negative PIDs.
    i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or_else(|| Errno::INVAL.into())
}
fn pidfd(pid: u32) -> io::Result<OwnedFd> {
    rp::pidfd_open(checked_pid(pid)?, PidfdFlags::empty()).map_err(io::Error::from)
}
fn checked_group(pid: u32) -> io::Result<Pid> {
    let pid = checked_pid(pid)?;
    // kill(-1, ...) is a broadcast, not a private group operation.
    if pid.is_init() {
        return Err(Errno::INVAL.into());
    }
    Ok(pid)
}
fn kill_group(pid: u32, signal: Signal) -> io::Result<()> {
    rp::kill_process_group(checked_group(pid)?, signal).map_err(io::Error::from)
}
struct Watch(OwnedFd);
impl VmWatch for Watch {
    fn dead(&self) -> io::Result<bool> {
        let timeout = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        Ok(poll(&mut [PollFd::new(&self.0, PollFlags::IN)], Some(&timeout))? > 0)
    }
}
pub fn watch(pid: u32) -> io::Result<Box<dyn VmWatch>> {
    Ok(Box::new(Watch(pidfd(pid)?)))
}
pub fn boot_identity() -> io::Result<String> {
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    let id = boot.trim().replace('-', "");
    if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(io::Error::other("invalid boot identity"));
    }
    Ok(format!("linux:{}", id.to_ascii_lowercase()))
}
pub fn identity(pid: u32) -> io::Result<String> {
    let s = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let tail = s
        .rsplit_once(") ")
        .ok_or_else(|| io::Error::other("invalid proc stat"))?
        .1;
    let start = tail
        .split_whitespace()
        .nth(19)
        .ok_or_else(|| io::Error::other("missing process start"))?;
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    Ok(format!("{}:{}", boot.trim(), start))
}
pub fn watch_identity(pid: u32, expected: &str) -> io::Result<Box<dyn VmWatch>> {
    let w = watch(pid)?;
    if identity(pid)? != expected || w.dead()? {
        return Err(io::Error::other("VM identity mismatch"));
    }
    Ok(w)
}
pub fn detach(c: &mut Command) {
    // SAFETY: setsid is async-signal-safe and no Rust resources are touched in child.
    unsafe {
        c.pre_exec(|| {
            cv(libc::setsid())?;
            Ok(())
        });
    }
}
fn configured_credentials() -> Vec<Value> {
    std::env::var("SUB_UNIX_CREDENTIAL_POLICY")
        .ok()
        .filter(|s| s.len() <= 16_384)
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}
pub fn capabilities() -> Value {
    json!({"platform":"linux","supported":true,"pipe_binary":true,"independent_stderr":true,"stdin_half_close":true,"terminal":"unix_pty","terminal_resize":true,"containment_available":["root","group"],"cleanup_on_guardian_death":"best_effort","vm_death_watch":pidfd(std::process::id()).is_ok(),"recoverable":true,"interrupt_modes":["sigint"],"terminate_modes":["sigterm"],"resource_limits":["memory_bytes","cpu_seconds","pids"],"accounting_fields":["pid","root_cpu_ticks","root_cpu_tick_hz","root_resident_bytes"],"credentials":if rp::geteuid().as_raw() == 0 && !configured_credentials().is_empty(){vec!["current","unix"]}else{vec!["current"]},"limitations":["process_group_escape","strong_requires_delegation","resource_limits_require_delegation"]})
}
fn pipe() -> io::Result<(File, File)> {
    let (reader, writer) = io::pipe()?;
    Ok((
        File::from(OwnedFd::from(reader)),
        File::from(OwnedFd::from(writer)),
    ))
}
fn pty(t: &Terminal) -> io::Result<(File, File)> {
    let (mut a, mut b) = (-1, -1);
    let size = libc::winsize {
        ws_row: t.rows,
        ws_col: t.columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    cv(unsafe {
        libc::openpty(
            &mut a,
            &mut b,
            std::ptr::null_mut(),
            std::ptr::null(),
            &size,
        )
    })?;
    let (m, s) = unsafe { (File::from_raw_fd(a), File::from_raw_fd(b)) };
    for fd in [a, b] {
        cv(unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) })?;
    }
    let mut term = unsafe { std::mem::zeroed::<libc::termios>() };
    cv(unsafe { libc::tcgetattr(b, &mut term) })?;
    if t.echo {
        term.c_lflag |= libc::ECHO
    } else {
        term.c_lflag &= !libc::ECHO
    }
    cv(unsafe { libc::tcsetattr(b, libc::TCSANOW, &term) })?;
    Ok((m, s))
}
// Only parent-side pipe descriptions are made nonblocking. The child keeps
// ordinary blocking stdio. A bounded readiness wait lets the worker observe its
// cancellation flag even when another process retains the opposite pipe end.
struct ParentPipe(File);
impl ParentPipe {
    fn new(file: File) -> io::Result<Self> {
        rx::fcntl_setfl(&file, rx::fcntl_getfl(&file)? | OFlags::NONBLOCK)?;
        Ok(Self(file))
    }
    fn ready(&self, events: PollFlags) -> io::Result<()> {
        let timeout = Timespec {
            tv_sec: 0,
            tv_nsec: 25_000_000,
        };
        if poll(&mut [PollFd::new(&self.0, events)], Some(&timeout))? == 0 {
            Err(io::ErrorKind::WouldBlock.into())
        } else {
            Ok(())
        }
    }
}
impl Read for ParentPipe {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.ready(PollFlags::IN)?;
        self.0.read(b)
    }
}
impl Write for ParentPipe {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.ready(PollFlags::OUT)?;
        self.0.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
struct PtyReader(ParentPipe);
impl Read for PtyReader {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        match self.0.read(b) {
            Err(e) if e.raw_os_error() == Some(libc::EIO) => Ok(0),
            r => r,
        }
    }
}
// All control operations are relative to opened directory descriptors. In
// particular, neither a renamed leaf nor a substituted symlink can redirect a
// kill or membership write to another cgroup.
fn open_at(dir: &File, name: &CStr, flags: OFlags) -> io::Result<File> {
    Ok(File::from(rx::openat(
        dir,
        name,
        flags | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?))
}
fn open_directory(path: &Path) -> io::Result<File> {
    use std::path::Component;
    if !path.is_absolute() {
        return Err(unsupported());
    }
    let mut dir = File::open("/")?;
    for component in path.components() {
        match component {
            Component::RootDir => (),
            Component::Normal(name) => {
                let name = CString::new(name.as_bytes()).map_err(io::Error::other)?;
                dir = open_at(&dir, &name, OFlags::RDONLY | OFlags::DIRECTORY)?;
            }
            _ => return Err(unsupported()),
        }
    }
    Ok(dir)
}
fn cgroup_fs(dir: &File) -> io::Result<()> {
    if rx::fstatfs(dir)?.f_type != 0x63677270 {
        return Err(unsupported());
    }
    Ok(())
}
fn directory_identity(dir: &File) -> io::Result<String> {
    let metadata = dir.metadata()?;
    Ok(format!("{}:{}", metadata.dev(), metadata.ino()))
}
fn read_control(dir: &File, name: &CStr) -> io::Result<String> {
    let mut value = String::new();
    open_at(dir, name, OFlags::RDONLY)?
        .take(65536)
        .read_to_string(&mut value)?;
    Ok(value)
}
fn populated(value: &str) -> io::Result<bool> {
    match value
        .lines()
        .find_map(|line| line.strip_prefix("populated "))
    {
        Some("0") => Ok(false),
        Some("1") => Ok(true),
        _ => Err(io::Error::other("invalid cgroup.events")),
    }
}
fn remove_leaf(parent: &File, name: &CStr, leaf: &File) -> io::Result<()> {
    let current = open_at(parent, name, OFlags::RDONLY | OFlags::DIRECTORY)?;
    if directory_identity(&current)? != directory_identity(leaf)? {
        return Err(io::Error::other("cgroup identity changed"));
    }
    rx::unlinkat(parent, name, AtFlags::REMOVEDIR).map_err(io::Error::from)
}
fn wait_ready(out: File) -> io::Result<()> {
    let mut out = ParentPipe::new(out)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut bytes = [0; 6];
    let mut n = 0;
    while n < bytes.len() && Instant::now() < deadline {
        match out.read(&mut bytes[n..]) {
            Ok(0) => break,
            Ok(count) => n += count,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                ) => {}
            Err(e) => return Err(e),
        }
    }
    if n == bytes.len() && &bytes == b"READY\n" {
        Ok(())
    } else {
        Err(io::Error::other("custodian readiness failed"))
    }
}
struct Cgroup {
    parent: File,
    name: CString,
    lost: bool,
    leaf: File,
    kill: File,
    custodian: Child,
    handed_off: bool,
}
impl Cgroup {
    fn create(spec: &Spec) -> io::Result<(Self, File, File)> {
        let base = PathBuf::from(spec.cgroup_dir.as_ref().ok_or_else(unsupported)?);
        let parent = open_directory(&base)?;
        cgroup_fs(&parent)?;
        let _ = read_control(&parent, c"cgroup.controllers")?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let guardian_identity = identity(std::process::id())?;
        let name = format!(
            "sub-{}-{}-{}",
            std::process::id(),
            guardian_identity.rsplit(':').next().unwrap_or("unknown"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = base.join(&name);
        let name = CString::new(name).map_err(io::Error::other)?;
        rx::mkdirat(&parent, name.as_c_str(), Mode::RWXU)?;
        let leaf = open_at(&parent, &name, OFlags::RDONLY | OFlags::DIRECTORY)?;
        let setup = (|| {
            cgroup_fs(&leaf)?;
            if populated(&read_control(&leaf, c"cgroup.events")?)? {
                return Err(io::Error::other("new cgroup populated"));
            }
            for (k, v) in &spec.limits {
                let file = match k.as_str() {
                    "memory_bytes" => c"memory.max",
                    "pids" => c"pids.max",
                    "cpu_seconds" => continue,
                    _ => return Err(unsupported()),
                };
                open_at(&leaf, file, OFlags::WRONLY)?.write_all(v.to_string().as_bytes())?;
                // memory.max can be rounded to the system page size. Never
                // silently accept a weaker limit than the requested value.
                let actual = read_control(&leaf, file)?
                    .trim()
                    .parse::<u64>()
                    .map_err(io::Error::other)?;
                if actual > *v {
                    return Err(unsupported());
                }
            }
            let kill = open_at(&leaf, c"cgroup.kill", OFlags::WRONLY)?;
            let procs = open_at(&leaf, c"cgroup.procs", OFlags::WRONLY)?;
            let membership = open_at(&leaf, c"cgroup.procs", OFlags::RDONLY)?;
            let mut command = Command::new(std::env::current_exe()?);
            command
                .arg("custodian")
                .arg(&path)
                .arg(std::process::id().to_string())
                .arg(&guardian_identity)
                .arg(directory_identity(&leaf)?)
                .arg(directory_identity(&parent)?)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            detach(&mut command);
            let mut custodian = command.spawn()?;
            let ready = custodian
                .stdout
                .take()
                .ok_or_else(|| io::Error::other("custodian readiness unavailable"))
                .and_then(|out| wait_ready(File::from(OwnedFd::from(out))));
            if let Err(e) = ready {
                let _ = custodian.kill();
                let _ = custodian.wait();
                return Err(e);
            }
            Ok((kill, procs, membership, custodian))
        })();
        match setup {
            Ok((kill, procs, membership, custodian)) => Ok((
                Self {
                    parent,
                    name,
                    lost: false,
                    leaf,
                    kill,
                    custodian,
                    handed_off: false,
                },
                procs,
                membership,
            )),
            Err(e) => {
                let _ = remove_leaf(&parent, &name, &leaf);
                Err(e)
            }
        }
    }
    fn empty(&mut self) -> io::Result<bool> {
        if self.lost {
            if populated(&read_control(&self.leaf, c"cgroup.events")?)? {
                return Ok(false);
            }
            remove_leaf(&self.parent, &self.name, &self.leaf)?;
            self.hand_off();
            return Ok(true);
        }
        if !self.handed_off {
            if populated(&read_control(&self.leaf, c"cgroup.events")?)? {
                return Ok(false);
            }
            self.hand_off();
        }
        // Do not publish confirmed cleanup until the independent owner has
        // observed emptiness and removed this exact leaf successfully.
        match self.custodian.try_wait()? {
            Some(status) if status.success() => Ok(true),
            Some(_) => Err(io::Error::other("custodian cleanup failed")),
            None => Ok(false),
        }
    }
    fn kill(&mut self) -> io::Result<()> {
        if self.handed_off {
            return Ok(());
        }
        self.kill.seek(SeekFrom::Start(0))?;
        self.kill.write_all(b"1")
    }
    fn healthy(&mut self) -> io::Result<()> {
        if !self.handed_off && self.custodian.try_wait()?.is_some() {
            self.lost = true;
            return Err(io::Error::other("custodian lost"));
        }
        Ok(())
    }
    fn hand_off(&mut self) {
        // EOF on the exclusive noninherited pipe authorizes the custodian to
        // finish cleanup, even if the guardian remains alive serving results.
        drop(self.custodian.stdin.take());
        self.handed_off = true;
    }
}
impl Drop for Cgroup {
    fn drop(&mut self) {
        if !self.handed_off {
            let _ = self.kill();
            if self.lost
                && matches!(
                    read_control(&self.leaf, c"cgroup.events").and_then(|v| populated(&v)),
                    Ok(false)
                )
            {
                let _ = remove_leaf(&self.parent, &self.name, &self.leaf);
            }
            self.hand_off();
        }
        // Never terminate the independent cleanup owner while a leaf may be
        // populated. Reap if already done; otherwise it outlives the guardian.
        let _ = self.custodian.try_wait();
    }
}
// Runs before exec, with no allocation, using the just-created leaf's already
// opened membership file. A successful migration must also be observed there.
fn verify_membership(file: &File) -> io::Result<()> {
    let pid = unsafe { libc::getpid() } as u32;
    let mut bytes = [0u8; 256];
    let mut value = 0u32;
    let mut digits = false;
    loop {
        let n = unsafe { libc::read(file.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len()) };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        if n == 0 {
            return Err(io::Error::from_raw_os_error(libc::EPERM));
        }
        for &byte in &bytes[..n as usize] {
            if byte == b'\n' {
                if digits && value == pid {
                    return Ok(());
                }
                value = 0;
                digits = false;
            } else if byte.is_ascii_digit() {
                value = value
                    .saturating_mul(10)
                    .saturating_add(u32::from(byte - b'0'));
                digits = true;
            } else {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
        }
    }
}
struct Process {
    child: Child,
    root_fd: OwnedFd,
    pid: u32,
    root: Option<Value>,
    actual: &'static str,
    master: Option<File>,
    cgroup: Option<Cgroup>,
    reaped: bool,
    next_reap: Instant,
}
impl Process {
    fn reap_adopted(&self) -> io::Result<()> {
        // Keep root status/pid and the custodian's Child handle under their own
        // ownership. WNOHANG ensures an adopted live process never stalls us.
        let parent = std::process::id();
        for entry in fs::read_dir("/proc")? {
            let entry = entry?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<u32>().ok())
            else {
                continue;
            };
            if pid == self.pid
                || self
                    .cgroup
                    .as_ref()
                    .is_some_and(|c| pid == c.custodian.id())
            {
                continue;
            }
            let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
                continue;
            };
            let Some((_, tail)) = stat.rsplit_once(") ") else {
                continue;
            };
            let mut fields = tail.split_whitespace();
            if fields.next() == Some("Z")
                && fields.next().and_then(|s| s.parse::<u32>().ok()) == Some(parent)
            {
                match rp::waitpid(Some(checked_pid(pid)?), WaitOptions::NOHANG) {
                    Ok(_) | Err(Errno::CHILD) => (),
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(())
    }
}
impl ManagedChild for Process {
    fn maintain(&mut self) {
        let now = Instant::now();
        if now >= self.next_reap {
            self.next_reap = now + Duration::from_millis(250);
            let _ = self.reap_adopted();
            if let Some(c) = &mut self.cgroup
                && c.handed_off
            {
                let _ = c.custodian.try_wait();
            }
        }
    }
    fn health(&mut self) -> io::Result<()> {
        if let Some(c) = &mut self.cgroup {
            c.healthy()?;
        }
        Ok(())
    }
    fn pid(&self) -> u32 {
        self.pid
    }
    fn actual(&self) -> &'static str {
        self.actual
    }
    fn root_exit(&mut self) -> io::Result<Option<Value>> {
        if self.root.is_some() {
            return Ok(self.root.clone());
        }
        let Some(status) = rp::waitid(
            WaitId::Pid(checked_pid(self.pid)?),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        )?
        else {
            return Ok(None);
        };
        self.root = Some(if let Some(code) = status.exit_status() {
            json!(["code", code])
        } else if let Some(signal) = status.terminating_signal() {
            json!(["signal", signal, null, status.dumped()])
        } else {
            return Err(io::Error::other("unexpected nonterminal root observation"));
        });
        Ok(self.root.clone())
    }
    fn signal(&mut self, stage: &str, scope: &str) -> io::Result<()> {
        if stage == "kill"
            && scope == "containment"
            && let Some(c) = &mut self.cgroup
        {
            return c.kill();
        }
        if self.reaped {
            return Err(io::Error::other("root identity no longer pinned"));
        }
        let sig = match stage {
            "interrupt" => Signal::INT,
            "terminate" => Signal::TERM,
            "kill" => Signal::KILL,
            _ => return Err(unsupported()),
        };
        let result = if scope == "root" || self.actual == "root" {
            // The descriptor remains bound to this process even if the PID is reused.
            rp::pidfd_send_signal(&self.root_fd, sig).map_err(io::Error::from)
        } else {
            kill_group(self.pid, sig)
        };
        match result {
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            other => other,
        }
    }
    fn empty(&mut self) -> io::Result<bool> {
        self.reap_adopted()?;
        if let Some(c) = &mut self.cgroup {
            return c.empty();
        }
        if self.root_exit()?.is_none() {
            return Ok(false);
        }
        if self.actual == "root" {
            return Ok(true);
        } // Keep root zombie unreaped to pin the group ID. Scan is observational only.
        for e in fs::read_dir("/proc")? {
            let e = e?;
            let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
                continue;
            };
            if pid == self.pid {
                continue;
            }
            if let Ok(s) = fs::read_to_string(e.path().join("stat"))
                && let Some((_, tail)) = s.rsplit_once(") ")
            {
                let mut f = tail.split_whitespace();
                let state = f.next();
                let _ = f.next();
                let group = f.next().and_then(|v| v.parse::<u32>().ok());
                if group == Some(self.pid) && state != Some("Z") {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
    fn resize(&mut self, rows: u16, columns: u16) -> io::Result<()> {
        if rows == 0 || columns == 0 || rows > 32767 || columns > 32767 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "terminal size"));
        }
        let fd = self.master.as_ref().ok_or_else(unsupported)?.as_raw_fd();
        let sz = libc::winsize {
            ws_row: rows,
            ws_col: columns,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        cv(unsafe { libc::ioctl(fd, libc::TIOCSWINSZ, &sz) })
    }
    fn stats(&mut self) -> Value {
        let mut v = json!({"pid":self.pid,"source":"procfs","freshness":"sampled"});
        // waitid(WNOWAIT) keeps the root PID pinned until finish. Never read a
        // numeric PID's procfs record after releasing that creation identity.
        if !self.reaped
            && let Ok(stat) = fs::read_to_string(format!("/proc/{}/stat", self.pid))
            && let Some((_, tail)) = stat.rsplit_once(") ")
        {
            let fields: Vec<_> = tail.split_whitespace().collect();
            let number = |index: usize| fields.get(index).and_then(|s| s.parse::<u64>().ok());
            if let Some(ticks) = number(11)
                .zip(number(12))
                .and_then(|(a, b)| a.checked_add(b))
            {
                let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
                if hz > 0 {
                    v["root_cpu_ticks"] = json!(ticks);
                    v["root_cpu_tick_hz"] = json!(hz);
                }
            }
            let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            if page > 0
                && let Some(bytes) = number(21).and_then(|n| n.checked_mul(page as u64))
            {
                v["root_resident_bytes"] = json!(bytes);
            }
        }
        if let Some(c) = &self.cgroup {
            if let Ok(s) = read_control(&c.leaf, c"memory.current")
                && let Ok(n) = s.trim().parse::<u64>()
            {
                v["memory_bytes"] = json!(n)
            }
            for (file, field) in [
                (c"memory.peak", "memory_peak_bytes"),
                (c"pids.current", "pids_current"),
            ] {
                if let Ok(s) = read_control(&c.leaf, file)
                    && let Ok(n) = s.trim().parse::<u64>()
                {
                    v[field] = json!(n);
                }
            }
            if let Ok(s) = read_control(&c.leaf, c"cpu.stat") {
                for line in s.lines() {
                    if let Some(n) = line
                        .strip_prefix("usage_usec ")
                        .and_then(|n| n.parse::<u64>().ok())
                    {
                        v["cpu_usec"] = json!(n)
                    }
                }
            }
        }
        v
    }
    fn finish(&mut self) -> io::Result<()> {
        if !self.reaped && self.root_exit()?.is_some() {
            self.child.wait()?;
            self.reaped = true;
        }
        self.master.take();
        if let Some(c) = &mut self.cgroup {
            c.hand_off();
        }
        self.reap_adopted()?;
        Ok(())
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        if !self.reaped {
            let _ = self.signal("kill", "containment");
            let _ = self.child.wait();
            self.reaped = true;
        }
    }
}
pub fn spawn(spec: &Spec, mut start_reader: impl FnMut(u8, Reader)) -> io::Result<Launched> {
    let exe = spec.executable_path()?;
    // Each native guardian owns exactly one workload. Adopted children must
    // not become unreaped zombies under a long-lived direct guardian.
    cv(unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) })?;
    let mut cmd = Command::new(exe);
    cmd.args(&spec.args)
        .current_dir(&spec.cwd)
        .env_clear()
        .envs(&spec.env);
    if spec.on_root_exit == "wait_containment" && spec.containment == "group" {
        return Err(unsupported());
    }
    let (mut cgroup, procs) = if spec.containment == "strong" {
        let (c, p, membership) = Cgroup::create(spec)
            .map_err(|_| io::Error::new(io::ErrorKind::Unsupported, "containment_unavailable"))?;
        (Some(c), Some((p, membership)))
    } else {
        (None, None)
    };
    let mut limits = Vec::new();
    for (k, v) in &spec.limits {
        let r = match k.as_str() {
            "cpu_seconds" => libc::RLIMIT_CPU,
            "memory_bytes" if cgroup.is_none() => libc::RLIMIT_AS,
            "pids" if cgroup.is_none() => return Err(unsupported()),
            "memory_bytes" | "pids" => continue,
            _ => return Err(unsupported()),
        };
        limits.push((r, *v));
    }
    let credentials = if spec.credentials == json!("current") {
        None
    } else {
        if rp::geteuid().as_raw() != 0 || !configured_credentials().contains(&spec.credentials) {
            return Err(unsupported());
        }
        let uid = spec.credentials["uid"]
            .as_u64()
            .and_then(|x| u32::try_from(x).ok())
            .ok_or_else(unsupported)?;
        let gid = spec.credentials["gid"]
            .as_u64()
            .and_then(|x| u32::try_from(x).ok())
            .ok_or_else(unsupported)?;
        let groups = spec.credentials["groups"]
            .as_array()
            .ok_or_else(unsupported)?
            .iter()
            .map(|x| {
                x.as_u64()
                    .and_then(|x| u32::try_from(x).ok())
                    .ok_or_else(unsupported)
            })
            .collect::<io::Result<Vec<_>>>()?;
        Some((uid, gid, groups))
    };
    let mut readers: Vec<(u8, Reader)> = vec![];
    let mut input: Option<Writer> = None;
    let mut master = None;
    let mut slave_fd = None;
    if let Some(t) = &spec.terminal {
        let (m, s) = pty(t)?;
        slave_fd = Some(s.as_raw_fd());
        cmd.stdin(Stdio::from(s.try_clone()?))
            .stdout(Stdio::from(s.try_clone()?))
            .stderr(Stdio::from(s));
        readers.push((3, Box::new(PtyReader(ParentPipe::new(m.try_clone()?)?))));
        input = Some(Box::new(ParentPipe::new(m.try_clone()?)?));
        master = Some(m);
    } else {
        if spec.stdin == "pipe" {
            let (r, w) = pipe()?;
            cmd.stdin(Stdio::from(r));
            input = Some(Box::new(ParentPipe::new(w)?));
        } else {
            cmd.stdin(Stdio::null());
        }
        if spec.stdout == "capture" {
            let (r, w) = pipe()?;
            if spec.stderr == "merge" {
                cmd.stderr(Stdio::from(w.try_clone()?));
            }
            cmd.stdout(Stdio::from(w));
            readers.push((1, Box::new(ParentPipe::new(r)?)));
        } else {
            cmd.stdout(Stdio::null());
        }
        if spec.stderr == "capture" {
            let (r, w) = pipe()?;
            cmd.stderr(Stdio::from(w));
            readers.push((2, Box::new(ParentPipe::new(r)?)));
        } else if spec.stderr == "discard" {
            cmd.stderr(Stdio::null());
        }
    }
    let group = spec.containment != "root";
    let terminal = slave_fd.is_some();
    let guardian_pid = std::process::id() as libc::pid_t;
    #[cfg(test)]
    let launch_gate = crate::launch_tests::LinuxGate::new()?;
    // SAFETY: pre-exec path uses only async-signal-safe libc operations, preallocated data and static errors.
    unsafe {
        cmd.pre_exec(move || {
            #[cfg(test)]
            if let Some(gate) = &launch_gate {
                gate.wait(b"before_parent_guard")?;
            }
            // Establish the parent-death guard before any containment setup.
            cv(libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0))?;
            if libc::getppid() != guardian_pid {
                return Err(io::Error::from_raw_os_error(libc::ECHILD));
            }
            if terminal {
                cv(libc::setsid())?;
                cv(libc::ioctl(0, libc::TIOCSCTTY, 0))?;
            } else if group {
                cv(libc::setpgid(0, 0))?;
            }
            if (group || terminal) && libc::getpgrp() != libc::getpid() {
                return Err(io::Error::from_raw_os_error(libc::EPERM));
            }
            if let Some((p, membership)) = &procs {
                let b = b"0";
                if libc::write(p.as_raw_fd(), b.as_ptr().cast(), 1) != 1 {
                    return Err(io::Error::last_os_error());
                }
                verify_membership(membership)?;
                cv(libc::close(p.as_raw_fd()))?;
                cv(libc::close(membership.as_raw_fd()))?;
            }
            for (r, n) in &limits {
                let l = libc::rlimit {
                    rlim_cur: *n,
                    rlim_max: *n,
                };
                cv(libc::setrlimit(*r, &l))?;
                let mut observed: libc::rlimit = std::mem::zeroed();
                cv(libc::getrlimit(*r, &mut observed))?;
                if observed.rlim_cur != l.rlim_cur || observed.rlim_max != l.rlim_max {
                    return Err(io::Error::from_raw_os_error(libc::EPERM));
                }
            }
            if let Some((uid, gid, groups)) = &credentials {
                cv(libc::setgroups(groups.len(), groups.as_ptr()))?;
                cv(libc::setgid(*gid))?;
                cv(libc::setuid(*uid))?;
                if libc::getuid() != *uid
                    || libc::geteuid() != *uid
                    || libc::getgid() != *gid
                    || libc::getegid() != *gid
                {
                    return Err(io::Error::from_raw_os_error(libc::EPERM));
                }
            }
            // Credential changes may clear PDEATHSIG. Restore it and verify
            // that the exact parent still owns the pre-exec authorization.
            cv(libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0))?;
            if libc::getppid() != guardian_pid {
                return Err(io::Error::from_raw_os_error(libc::ECHILD));
            }
            #[cfg(test)]
            if let Some(gate) = &launch_gate {
                gate.wait(b"before_exec")?;
            }
            Ok(())
        });
    }
    let mut child = cmd.spawn()?;
    let pid = child.id();
    let root_fd = match pidfd(pid) {
        Ok(fd) => fd,
        Err(e) => {
            // The root is our unreaped child; its ID cannot be reused here.
            if group {
                let _ = kill_group(pid, Signal::KILL);
            }
            if let Some(cgroup) = &mut cgroup {
                let _ = cgroup.kill();
            }
            let _ = child.kill();
            let exited = child.wait().is_ok();
            let actual = match spec.containment.as_str() {
                "strong" => "strong",
                "group" => "group",
                _ => "root",
            };
            // Without the pinned identity, no further group observation can
            // safely prove absence of descendants. Preserve that uncertainty.
            return Err(LaunchFailure::wrap(
                e,
                Some(actual),
                (exited && actual == "root").then_some("root"),
            ));
        }
    };
    let actual = match spec.containment.as_str() {
        "strong" => "strong",
        "group" => "group",
        _ => "root",
    };
    for (channel, reader) in readers {
        start_reader(channel, reader);
    }
    Ok(Launched {
        child: Box::new(Process {
            child,
            root_fd,
            pid,
            root: None,
            actual,
            master,
            cgroup,
            reaped: false,
            next_reap: Instant::now(),
        }),
        stdin: input,
    })
}
pub fn custodian(
    path: &Path,
    pid: u32,
    guardian: &str,
    leaf_id: &str,
    parent_id: &str,
) -> io::Result<()> {
    let watch = pidfd(pid)?;
    if identity(pid)? != guardian {
        return Err(io::Error::other("guardian identity mismatch"));
    }
    let parent = open_directory(path.parent().ok_or_else(unsupported)?)?;
    let name = CString::new(path.file_name().ok_or_else(unsupported)?.as_bytes())
        .map_err(io::Error::other)?;
    let leaf = open_at(&parent, &name, OFlags::RDONLY | OFlags::DIRECTORY)?;
    cgroup_fs(&leaf)?;
    if directory_identity(&parent)? != parent_id || directory_identity(&leaf)? != leaf_id {
        return Err(io::Error::other("cgroup identity mismatch"));
    }
    let mut kill = open_at(&leaf, c"cgroup.kill", OFlags::WRONLY)?;
    let _ = populated(&read_control(&leaf, c"cgroup.events")?)?;
    println!("READY");
    io::stdout().flush()?;
    let stdin = io::stdin();
    let mut fds = [
        PollFd::new(&watch, PollFlags::IN),
        PollFd::new(&stdin, PollFlags::IN),
    ];
    loop {
        match poll(&mut fds, None) {
            Ok(n) if n > 0 => break,
            Ok(_) | Err(Errno::INTR) => (),
            Err(error) => return Err(error.into()),
        }
    }
    // Both guardian death and normal handoff require independent emptiness
    // confirmation. Continue to own cleanup if it takes longer than expected.
    loop {
        if !populated(&read_control(&leaf, c"cgroup.events")?)? {
            match remove_leaf(&parent, &name, &leaf) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    if !populated(&read_control(&leaf, c"cgroup.events")?)? {
                        return Err(e);
                    }
                }
            }
        }
        kill.seek(SeekFrom::Start(0))?;
        kill.write_all(b"1")?;
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(test)]
mod pidfd_tests {
    use super::*;

    #[test]
    fn pidfd_rejects_invalid_ids_and_preserves_native_error() {
        for pid in [0, i32::MAX as u32 + 1, u32::MAX] {
            assert_eq!(pidfd(pid).unwrap_err().raw_os_error(), Some(libc::EINVAL));
        }
        // Linux's maximum PID is below i32::MAX. Preserve the kernel's ESRCH
        // rather than classifying an absent process as an invalid argument.
        assert_eq!(
            pidfd(i32::MAX as u32).unwrap_err().raw_os_error(),
            Some(libc::ESRCH)
        );
    }

    #[test]
    fn group_signals_reject_wildcard_ids() {
        for pid in [0, 1, i32::MAX as u32 + 1, u32::MAX] {
            assert_eq!(
                checked_group(pid).unwrap_err().raw_os_error(),
                Some(libc::EINVAL)
            );
        }
    }

    #[test]
    fn typed_root_observation_preserves_exit_and_signal_until_reap() {
        use std::os::unix::process::ExitStatusExt;
        // An owned stdin pipe keeps the child alive until the test authorizes exit.
        for (script, kill, expected) in [
            ("read x; exit 124", false, json!(["code", 124])),
            ("read x", true, json!(["signal", 9, null, false])),
        ] {
            let mut child = Command::new("/bin/sh")
                .args(["-c", script])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let pid = child.id();
            let root_fd = match pidfd(pid) {
                Ok(fd) => fd,
                Err(e) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("pidfd: {e}");
                }
            };
            let mut process = Process {
                child,
                root_fd,
                pid,
                root: None,
                actual: "root",
                master: None,
                cgroup: None,
                reaped: false,
                next_reap: Instant::now(),
            };
            assert!(process.root_exit().unwrap().is_none());
            if kill {
                process.signal("kill", "root").unwrap();
            }
            drop(process.child.stdin.take());
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(exit) = process.root_exit().unwrap() {
                    assert_eq!(exit, expected);
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "root observation did not complete"
                );
                std::thread::yield_now();
            }
            assert_eq!(process.root_exit().unwrap(), Some(expected));
            // waitid NOWAIT must not consume Child's independent wait status.
            let status = process.child.wait().unwrap();
            process.reaped = true;
            if kill {
                assert_eq!(status.signal(), Some(libc::SIGKILL));
                assert!(!status.core_dumped());
            } else {
                assert_eq!(status.code(), Some(124));
            }
            assert!(process.signal("kill", "root").is_err());
        }
    }

    #[test]
    fn pidfd_watch_retains_exact_identity_through_exit_and_reap() {
        struct OwnedChild(Child);
        impl Drop for OwnedChild {
            fn drop(&mut self) {
                drop(self.0.stdin.take());
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        // Keep the fixture alive with an owned stdin pipe, not a timing guess.
        let mut child = OwnedChild(
            Command::new("/bin/cat")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id();
        let expected = identity(pid).unwrap();
        let fd = pidfd(pid).unwrap();
        // SAFETY: fcntl reads flags on the live owned descriptor.
        let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
        cv(flags).unwrap();
        assert_ne!(flags & libc::FD_CLOEXEC, 0);
        let direct = Watch(fd);
        let pinned = watch_identity(pid, &expected).unwrap();
        assert!(!direct.dead().unwrap());
        assert!(!pinned.dead().unwrap());
        assert!(watch_identity(pid, &format!("{expected}-mismatch")).is_err());

        drop(child.0.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            assert!(Instant::now() < deadline, "fixture did not exit after EOF");
            std::thread::yield_now();
        }
        // The same descriptors remain authoritative after the child is reaped.
        assert!(direct.dead().unwrap());
        assert!(pinned.dead().unwrap());
    }
}

#[cfg(test)]
mod parent_pipe_tests {
    use super::*;

    #[test]
    fn cgroup_control_paths_reject_symlinks_and_substituted_leaves() {
        use std::os::unix::fs::symlink;
        let name = format!("sub-cgroup-path-test-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());
        fs::create_dir(dir.join("leaf")).unwrap();
        let parent = open_directory(&dir).unwrap();
        let leaf = open_at(&parent, c"leaf", OFlags::RDONLY | OFlags::DIRECTORY).unwrap();
        fs::rename(dir.join("leaf"), dir.join("original")).unwrap();
        fs::create_dir(dir.join("leaf")).unwrap();
        assert!(remove_leaf(&parent, c"leaf", &leaf).is_err());
        assert!(dir.join("leaf").is_dir());
        assert!(dir.join("original").is_dir());
        symlink(dir.join("original"), dir.join("alias")).unwrap();
        assert!(open_directory(&dir.join("alias")).is_err());
        assert!(open_at(&parent, c"alias", OFlags::RDONLY | OFlags::DIRECTORY).is_err());
        remove_leaf(&parent, c"original", &leaf).unwrap();
        assert!(!dir.join("original").exists());
    }

    #[test]
    fn cgroup_events_require_explicit_empty_or_populated_state() {
        assert!(!populated("populated 0\nfrozen 0\n").unwrap());
        assert!(populated("frozen 0\npopulated 1\n").unwrap());
        for malformed in ["", "frozen 0", "populated 2", "populated unknown"] {
            assert!(populated(malformed).is_err());
        }
    }

    #[test]
    fn ordinary_pipe_preserves_cloexec_blocking_and_shared_writer_eof() {
        fn flags(file: &File, command: libc::c_int) -> libc::c_int {
            // SAFETY: the File owns a live descriptor and these commands read flags.
            let value = unsafe { libc::fcntl(file.as_raw_fd(), command) };
            cv(value).unwrap();
            value
        }

        let (read, mut write) = pipe().unwrap();
        for file in [&read, &write] {
            assert_ne!(flags(file, libc::F_GETFD) & libc::FD_CLOEXEC, 0);
            assert_eq!(flags(file, libc::F_GETFL) & libc::O_NONBLOCK, 0);
        }
        let mut merged = write.try_clone().unwrap();
        assert_ne!(flags(&merged, libc::F_GETFD) & libc::FD_CLOEXEC, 0);
        let mut parent = ParentPipe::new(read).unwrap();
        assert_ne!(flags(&parent.0, libc::F_GETFL) & libc::O_NONBLOCK, 0);
        for file in [&write, &merged] {
            assert_eq!(flags(file, libc::F_GETFL) & libc::O_NONBLOCK, 0);
        }
        write.write_all(b"out").unwrap();
        merged.write_all(b"err").unwrap();
        drop(write);
        let mut bytes = [0; 6];
        parent.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"outerr");
        assert_eq!(
            parent.read(&mut bytes).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(merged);
        assert_eq!(parent.read(&mut bytes).unwrap(), 0);

        let (child, write) = pipe().unwrap();
        let parent = ParentPipe::new(write).unwrap();
        assert_ne!(flags(&parent.0, libc::F_GETFL) & libc::O_NONBLOCK, 0);
        assert_eq!(flags(&child, libc::F_GETFL) & libc::O_NONBLOCK, 0);
        assert_ne!(flags(&child, libc::F_GETFD) & libc::FD_CLOEXEC, 0);
    }

    #[test]
    fn idle_and_saturated_parent_pipes_yield_then_report_eof() {
        let (read, write) = pipe().unwrap();
        let mut read = ParentPipe::new(read).unwrap();
        let mut write = ParentPipe::new(write).unwrap();
        let mut byte = [0; 1];
        assert_eq!(
            read.read(&mut byte).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let block = [1; 4096];
        let mut total = 0;
        loop {
            match write.write(&block) {
                Ok(n) => {
                    assert!(n > 0);
                    total += n;
                    assert!(total <= 4 * 1024 * 1024);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("pipe write: {e}"),
            }
        }
        assert!(total > 0);
        drop(write);
        let mut received = Vec::new();
        read.read_to_end(&mut received).unwrap();
        assert_eq!(received.len(), total);
        assert!(received.iter().all(|&b| b == 1));
    }
}
