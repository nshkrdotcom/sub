//! Linux process-group custody. A group cannot contain a descendant that leaves it.
use crate::lifecycle::Population;
use rustix::fs::{Mode, OFlags, fstatfs, openat};
use rustix::process::{self, Pid, Signal};
use std::os::fd::OwnedFd;
use std::{fs::File, io, os::unix::process::CommandExt, process::ExitStatus};
use tokio::process::{Child, Command};

struct Leaf {
    events: OwnedFd,
    kill: OwnedFd,
}

impl Leaf {
    fn population(&self) -> io::Result<Population> {
        let mut buf = [0; 256];
        let n = rustix::io::pread(&self.events, &mut buf, 0)?;
        for line in buf[..n].split_inclusive(|b| *b == b'\n') {
            match line {
                b"populated 1\n" => return Ok(Population::Populated),
                b"populated 0\n" => return Ok(Population::Empty),
                _ => {}
            }
        }
        Err(io::ErrorKind::InvalidData.into())
    }
}

pub struct Root {
    child: Child,
    leaf: Option<Leaf>,
}

impl Root {
    /// Spawn on the long-lived guardian thread. Linux arms the parent-death
    /// signal against the creating thread. It protects the root only.
    pub fn group(command: Command, stdio: [File; 3]) -> io::Result<Self> {
        Self::spawn(command, stdio, None, false)
    }

    /// The child becomes the session leader and acquires the blocking slave
    /// as its controlling terminal before exec. Group custody stays best effort.
    pub(crate) fn terminal(command: Command, stdio: [File; 3]) -> io::Result<Self> {
        Self::spawn(command, stdio, None, true)
    }

    /// The caller supplies a fresh, exclusively delegated cgroup v2 directory
    /// and a trusted command without earlier pre-exec hooks. Keep the external
    /// custodian alive. This does not prevent migration by privileged workloads.
    pub fn delegated(mut command: Command, stdio: [File; 3], dir: &File) -> io::Result<Self> {
        const CGROUP2_SUPER_MAGIC: u32 = 0x63677270;
        if fstatfs(dir)?.f_type as u32 != CGROUP2_SUPER_MAGIC {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let open = |name: &str, flags: OFlags| {
            openat(
                dir,
                name,
                flags | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            )
        };
        let leaf = Leaf {
            events: open("cgroup.events", OFlags::RDONLY)?,
            kill: open("cgroup.kill", OFlags::WRONLY)?,
        };
        if leaf.population()? != Population::Empty {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let fd = open("cgroup.procs", OFlags::WRONLY)?;
        // SAFETY: one direct write on a descriptor pinned before fork.
        unsafe {
            command.as_std_mut().pre_exec(move || {
                if rustix::io::write(&fd, b"0")? != 1 {
                    return Err(rustix::io::Errno::IO.into());
                }
                Ok(())
            });
        }
        Self::spawn(command, stdio, Some(leaf), false)
    }

    fn spawn(
        mut command: Command,
        [input, output, error]: [File; 3],
        leaf: Option<Leaf>,
        terminal: bool,
    ) -> io::Result<Self> {
        command
            .stdin(input)
            .stdout(output)
            .stderr(error)
            .kill_on_drop(true);
        if !terminal {
            command.process_group(0);
        }
        let owner = process::getpid();
        // SAFETY: only direct syscalls and stack values between fork and exec.
        unsafe {
            command.as_std_mut().pre_exec(move || {
                process::set_parent_process_death_signal(Some(Signal::KILL))?;
                if process::getppid() != Some(owner) {
                    return Err(rustix::io::Errno::SRCH.into());
                }
                // Stdio has already been installed by Command. A group
                // leader cannot setsid, so skip process_group above.
                if terminal && (libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0) {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        Ok(Self {
            child: command.spawn()?,
            leaf,
        })
    }

    pub(crate) fn pid(&self) -> io::Result<u32> {
        self.child.id().ok_or(io::ErrorKind::NotFound.into())
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child.wait().await
    }

    pub(crate) fn population(&self) -> io::Result<Population> {
        self.leaf
            .as_ref()
            .map_or(Ok(Population::Unverified), Leaf::population)
    }

    pub fn terminate(&self) -> io::Result<()> {
        if let Some(leaf) = &self.leaf {
            return match rustix::io::write(&leaf.kill, b"1")? {
                1 => Ok(()),
                _ => Err(io::ErrorKind::WriteZero.into()),
            };
        }
        self.signal_group(Signal::KILL)
    }

    // Only group mode uses these cooperative stages. Tokio retains the child
    // PID until its exit is observed; never signal a numeric group afterwards.
    pub(crate) fn grace_signal(&self, stage: &str) -> io::Result<()> {
        if self.leaf.is_some() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        self.signal_group(match stage {
            "interrupt" => Signal::INT,
            "terminate" => Signal::TERM,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        })
    }
    fn signal_group(&self, signal: Signal) -> io::Result<()> {
        let group = pid(self.child.id().ok_or(io::ErrorKind::NotFound)?)?;
        process::kill_process_group(group, signal)?;
        Ok(())
    }
}

/// Exact original VM identity, backed by a pidfd, never a numeric PID signal.
fn pid(value: u32) -> io::Result<Pid> {
    i32::try_from(value)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or(io::ErrorKind::InvalidInput.into())
}

pub fn vm_identity(value: u32) -> io::Result<String> {
    pid(value)?;
    let stat = std::fs::read_to_string(format!("/proc/{value}/stat"))?;
    let (_, tail) = stat.rsplit_once(") ").ok_or(io::ErrorKind::InvalidData)?;
    let mut fields = tail.split_whitespace();
    if matches!(fields.next(), Some("Z" | "X")) {
        return Err(io::ErrorKind::NotFound.into());
    }
    let start = fields.nth(18).ok_or(io::ErrorKind::InvalidData)?;
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    Ok(format!("{}:{start}", boot.trim()))
}

pub(crate) fn vm_watch_available() -> bool {
    process::pidfd_open(process::getpid(), process::PidfdFlags::empty()).is_ok()
}

pub(crate) struct VmWatch(tokio::io::unix::AsyncFd<OwnedFd>);
impl VmWatch {
    pub(crate) fn open(value: u32, expected: &str) -> io::Result<Self> {
        let fd = process::pidfd_open(pid(value)?, process::PidfdFlags::empty())?;
        // SAFETY: the owned pidfd remains open and refers to the same file
        // description until AsyncFd deregisters it; VmWatch never replaces it.
        let watch = Self(unsafe { tokio::io::unix::AsyncFd::register(fd)? });
        if vm_identity(value)? != expected || watch.dead()? {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(watch)
    }
    pub(crate) fn dead(&self) -> io::Result<bool> {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        Ok(poll(
            &mut [PollFd::new(self.0.get_ref(), PollFlags::IN)],
            Some(&Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )? != 0)
    }
    pub(crate) async fn wait(&self) -> io::Result<()> {
        let _ready = self.0.readable().await?;
        Ok(())
    }
}
