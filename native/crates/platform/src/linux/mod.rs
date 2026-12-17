//! Linux process groups, pidfds, delegated cgroups, and controlling PTYs.
use super::*;
use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Seek, SeekFrom},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::process::CommandExt,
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
fn pidfd(pid: u32) -> io::Result<OwnedFd> {
    // SAFETY: syscall returns a new owned descriptor or -1.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}
struct Watch(OwnedFd);
impl VmWatch for Watch {
    fn dead(&self) -> io::Result<bool> {
        let mut p = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let n = unsafe { libc::poll(&mut p, 1, 0) };
        if n < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(n > 0)
        }
    }
}
pub fn watch(pid: u32) -> io::Result<Box<dyn VmWatch>> {
    Ok(Box::new(Watch(pidfd(pid)?)))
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
pub fn capabilities() -> Value {
    json!({"platform":"linux","supported":true,"pipe_binary":true,"independent_stderr":true,"stdin_half_close":true,"terminal":"unix_pty","terminal_resize":true,"containment_available":["root","group"],"cleanup_on_guardian_death":"best_effort","vm_death_watch":pidfd(std::process::id()).is_ok(),"recoverable":true,"interrupt_modes":["sigint"],"terminate_modes":["sigterm"],"resource_limits":["memory_bytes","cpu_seconds","pids"],"accounting_fields":["pid","cgroup_cpu","cgroup_memory"],"credentials":if unsafe{libc::geteuid()}==0{vec!["current","unix"]}else{vec!["current"]},"limitations":["process_group_escape","strong_requires_delegation"]})
}
fn pipe() -> io::Result<(File, File)> {
    let mut f = [-1; 2];
    cv(unsafe { libc::pipe2(f.as_mut_ptr(), libc::O_CLOEXEC) })?;
    Ok(unsafe { (File::from_raw_fd(f[0]), File::from_raw_fd(f[1])) })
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
        let fd = file.as_raw_fd();
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        cv(flags)?;
        cv(unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) })?;
        Ok(Self(file))
    }
    fn ready(&self, events: i16) -> io::Result<()> {
        let mut p = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events,
            revents: 0,
        };
        match unsafe { libc::poll(&mut p, 1, 25) } {
            n if n > 0 => Ok(()),
            0 => Err(io::ErrorKind::WouldBlock.into()),
            _ => Err(io::Error::last_os_error()),
        }
    }
}
impl Read for ParentPipe {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.ready(libc::POLLIN)?;
        self.0.read(b)
    }
}
impl Write for ParentPipe {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.ready(libc::POLLOUT)?;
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
struct Cgroup {
    path: PathBuf,
    kill: File,
    custodian: Child,
}
impl Cgroup {
    fn create(spec: &Spec) -> io::Result<(Self, File)> {
        let base = PathBuf::from(spec.cgroup_dir.as_ref().ok_or_else(unsupported)?);
        if !base.is_absolute() || !base.join("cgroup.controllers").is_file() {
            return Err(unsupported());
        }
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let p = base.join(format!(
            "sub-{}-{}-{}",
            std::process::id(),
            crate::backend::identity(std::process::id())?
                .rsplit(':')
                .next()
                .unwrap_or("unknown"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p)?;
        let setup = (|| {
            for (k, v) in &spec.limits {
                let file = match k.as_str() {
                    "memory_bytes" => "memory.max",
                    "pids" => "pids.max",
                    "cpu_seconds" => continue,
                    _ => return Err(unsupported()),
                };
                fs::write(p.join(file), v.to_string())?;
            }
            let kill = OpenOptions::new().write(true).open(p.join("cgroup.kill"))?;
            let procs = OpenOptions::new()
                .write(true)
                .open(p.join("cgroup.procs"))?;
            let mut command = Command::new(std::env::current_exe()?);
            command
                .arg("custodian")
                .arg(&p)
                .arg(std::process::id().to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            detach(&mut command);
            let mut custodian = command.spawn()?;
            let mut ready = String::new();
            let mut out = BufReader::new(
                custodian
                    .stdout
                    .take()
                    .ok_or_else(|| io::Error::other("custodian readiness unavailable"))?,
            );
            let fd = out.get_ref().as_raw_fd();
            let mut poll = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            if unsafe { libc::poll(&mut poll, 1, 5000) } <= 0
                || out.read_line(&mut ready).is_err()
                || ready != "READY\n"
            {
                let _ = custodian.kill();
                let _ = custodian.wait();
                return Err(io::Error::other("custodian readiness failed"));
            }
            Ok((
                Self {
                    path: p.clone(),
                    kill,
                    custodian,
                },
                procs,
            ))
        })();
        if setup.is_err() {
            let _ = fs::remove_dir(&p);
        }
        setup
    }
    fn empty(&self) -> io::Result<bool> {
        Ok(fs::read_to_string(self.path.join("cgroup.events"))?
            .lines()
            .any(|l| l == "populated 0"))
    }
    fn kill(&mut self) -> io::Result<()> {
        self.kill.seek(SeekFrom::Start(0))?;
        self.kill.write_all(b"1")
    }
}
impl Drop for Cgroup {
    fn drop(&mut self) {
        let _ = self.kill();
        let _ = self.custodian.kill();
        let _ = self.custodian.wait();
        let _ = fs::remove_dir(&self.path);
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
                let rc = unsafe { libc::waitpid(pid as i32, std::ptr::null_mut(), libc::WNOHANG) };
                if rc < 0 && io::Error::last_os_error().raw_os_error() != Some(libc::ECHILD) {
                    return Err(io::Error::last_os_error());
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
        }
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
        let mut info = unsafe { std::mem::zeroed::<libc::siginfo_t>() };
        cv(unsafe {
            libc::waitid(
                libc::P_PID,
                self.pid,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        })?;
        if unsafe { info.si_pid() } == 0 {
            return Ok(None);
        }
        let status = unsafe { info.si_status() };
        self.root = Some(if info.si_code == libc::CLD_EXITED {
            json!(["code", status])
        } else {
            json!(["signal", status, null, info.si_code == libc::CLD_DUMPED])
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
            "interrupt" => libc::SIGINT,
            "terminate" => libc::SIGTERM,
            "kill" => libc::SIGKILL,
            _ => return Err(unsupported()),
        };
        let r = if scope == "root" || self.actual == "root" {
            // The descriptor remains bound to this process even if the PID is reused.
            unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    self.root_fd.as_raw_fd(),
                    sig,
                    std::ptr::null::<libc::siginfo_t>(),
                    0,
                ) as i32
            }
        } else {
            unsafe { libc::kill(-(self.pid as i32), sig) }
        };
        if r == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            cv(r)
        }
    }
    fn empty(&mut self) -> io::Result<bool> {
        self.reap_adopted()?;
        if let Some(c) = &mut self.cgroup {
            if c.custodian.try_wait()?.is_some() {
                c.kill()?;
                return Err(io::Error::other("custodian lost"));
            }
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
        if let Some(c) = &self.cgroup {
            if let Ok(s) = fs::read_to_string(c.path.join("memory.current"))
                && let Ok(n) = s.trim().parse::<u64>()
            {
                v["memory_bytes"] = json!(n)
            }
            if let Ok(s) = fs::read_to_string(c.path.join("cpu.stat")) {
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
    let (cgroup, procs) = if spec.containment == "strong" {
        let (c, p) = Cgroup::create(spec)?;
        (Some(c), Some(p))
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
        if unsafe { libc::geteuid() } != 0 {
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
    // SAFETY: pre-exec path uses only async-signal-safe libc operations, preallocated data and static errors.
    unsafe {
        cmd.pre_exec(move || {
            if terminal {
                cv(libc::setsid())?;
                cv(libc::ioctl(0, libc::TIOCSCTTY, 0))?;
            } else if group {
                cv(libc::setpgid(0, 0))?;
            }
            if let Some(p) = &procs {
                let b = b"0";
                if libc::write(p.as_raw_fd(), b.as_ptr().cast(), 1) != 1 {
                    return Err(io::Error::last_os_error());
                }
            }
            for (r, n) in &limits {
                let l = libc::rlimit {
                    rlim_cur: *n,
                    rlim_max: *n,
                };
                cv(libc::setrlimit(*r, &l))?;
            }
            if let Some((uid, gid, groups)) = &credentials {
                cv(libc::setgroups(groups.len(), groups.as_ptr()))?;
                cv(libc::setgid(*gid))?;
                cv(libc::setuid(*uid))?;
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
                unsafe {
                    libc::kill(-(pid as i32), libc::SIGKILL);
                }
            }
            let _ = child.kill();
            let _ = child.wait();
            return Err(e);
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
pub fn custodian(path: &Path, pid: u32) -> io::Result<()> {
    let w = watch(pid)?;
    let mut kill = OpenOptions::new()
        .write(true)
        .open(path.join("cgroup.kill"))?;
    println!("READY");
    io::stdout().flush()?;
    while !w.dead()? {
        std::thread::sleep(Duration::from_millis(50));
    }
    kill.write_all(b"1")?;
    for _ in 0..200 {
        if fs::read_to_string(path.join("cgroup.events"))?
            .lines()
            .any(|s| s == "populated 0")
        {
            fs::remove_dir(path)?;
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    Err(io::Error::other("cleanup unconfirmed"))
}

#[cfg(test)]
mod parent_pipe_tests {
    use super::*;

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
