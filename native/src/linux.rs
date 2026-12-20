//! Root or pidfd-bound process group. A process that leaves the group is outside it.
use crate::lifecycle::Population;
use rustix::process::{self, Pid, Signal};
use std::process::{Child, Command};
use std::{ffi::CString, os::fd::OwnedFd, os::unix::ffi::OsStrExt};
use std::{fs::File, io, os::fd::AsRawFd, os::unix::process::CommandExt, process::ExitStatus};
use tokio::io::unix::AsyncFd;

// Linux PIDFD_SIGNAL_PROCESS_GROUP targets the pinned struct pid even after
// reaping the leader. Never fall back to a potentially recycled numeric PGID.
fn group_signal(fd: &OwnedFd, sig: i32) -> io::Result<()> {
    const GROUP: libc::c_uint = 1 << 2;
    // SAFETY: live borrowed pidfd, integer signal and no user siginfo.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            sig,
            std::ptr::null::<libc::siginfo_t>(),
            GROUP,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub(crate) fn group_available() -> bool {
    static AVAILABLE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *AVAILABLE.get_or_init(|| {
        let Ok(fd) = process::pidfd_open(process::getpid(), process::PidfdFlags::empty()) else {
            return false;
        };
        // This guardian need not itself be a process group leader.
        match group_signal(&fd, 0) {
            Ok(()) => true,
            Err(e) => e.raw_os_error() == Some(libc::ESRCH),
        }
    })
}

pub(crate) fn prepare_group() -> io::Result<()> {
    // One workload per guardian. Adopt orphaned members so a broken container
    // init cannot leave their zombies pinning the group forever.
    process::set_child_subreaper(Pid::from_raw(1))?;
    Ok(())
}

pub struct Root {
    child: Child,
    wait: Option<AsyncFd<OwnedFd>>,
    group: bool,
    reaped: bool,
    pin_failed: bool,
}

impl Root {
    /// Spawn on the long-lived guardian thread. PDEATHSIG protects this root
    /// only. A private process group avoids joining the controller's group.
    pub fn spawn(mut command: Command, [input, output, error]: [File; 3]) -> io::Result<Self> {
        command
            .stdin(input)
            .stdout(output)
            .stderr(error)
            .process_group(0);
        // execvp may run an unrecognized file through /bin/sh on ENOEXEC.
        // Supply the already resolved argv and complete explicit environment
        // to execve instead. Build all strings before fork.
        let cmd = &command;
        let args = std::iter::once(cmd.get_program())
            .chain(cmd.get_args())
            .map(|s| CString::new(s.as_bytes()))
            .collect::<Result<Vec<_>, _>>()?;
        let env = cmd
            .get_envs()
            .filter_map(|(key, value)| {
                value.map(|v| CString::new([key.as_bytes(), b"=", v.as_bytes()].concat()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if args.len() > 4097 || env.len() > 4096 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let owner = process::getpid();
        // SAFETY: only direct syscalls and stack values between fork and exec.
        unsafe {
            command.pre_exec(move || {
                process::set_parent_process_death_signal(Some(Signal::KILL))?;
                if process::getppid() != Some(owner) {
                    return Err(rustix::io::Errno::SRCH.into());
                }
                let mut argv = [std::ptr::null(); 4098];
                let mut envp = [std::ptr::null(); 4097];
                for (p, s) in argv.iter_mut().zip(&args) {
                    *p = s.as_ptr();
                }
                for (p, s) in envp.iter_mut().zip(&env) {
                    *p = s.as_ptr();
                }
                // Both arrays are NUL-terminated and borrow live CStrings.
                libc::execve(argv[0], argv.as_ptr(), envp.as_ptr());
                Err(io::Error::last_os_error())
            });
        }
        // std returns the raw child directly. No fallible runtime registration
        // can separate successful exec from this owner's kill/reap guard.
        Ok(Self {
            child: command.spawn()?,
            wait: None,
            group: false,
            reaped: false,
            pin_failed: false,
        })
    }

    pub(crate) fn register(&mut self, group: bool) -> io::Result<()> {
        self.group = group;
        let leader = pid(self.pid()?)?;
        self.pin_failed = group;
        let registration = process::pidfd_open(leader, process::PidfdFlags::empty())
            .map_err(io::Error::from)
            .and_then(|fd| {
                // SAFETY: this registration owns the pidfd until deregistration.
                unsafe { AsyncFd::register(fd) }.map_err(io::Error::from)
            });
        match registration {
            Ok(fd) => {
                self.wait = Some(fd);
                self.pin_failed = false;
                Ok(())
            }
            Err(err) => {
                // Only while unreaped, the leader pins this group number.
                if group {
                    let _ = process::kill_process_group(leader, Signal::KILL);
                }
                let _ = self.child.kill();
                Err(err)
            }
        }
    }

    pub(crate) fn pid(&self) -> io::Result<u32> {
        if self.reaped {
            Err(io::ErrorKind::NotFound.into())
        } else {
            Ok(self.child.id())
        }
    }
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = self.child.try_wait()?;
        self.reaped = status.is_some();
        Ok(status)
    }
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.try_wait()? {
            return Ok(status);
        }
        if self.wait.is_none() {
            if self.pin_failed {
                return Err(io::Error::other("unverified group"));
            }
            self.register(false)?;
        }
        let wait = self.wait.as_ref().unwrap();
        loop {
            let mut ready = wait.readable().await?;
            if let Some(status) = self.child.try_wait()? {
                self.reaped = true;
                return Ok(status);
            }
            ready.clear_ready();
        }
    }
    fn group_fd(&self) -> Option<&OwnedFd> {
        self.wait
            .as_ref()
            .filter(|_| self.group)
            .map(AsyncFd::get_ref)
    }
    pub(crate) fn population(&self) -> io::Result<Population> {
        if self.pin_failed {
            return Err(io::ErrorKind::Other.into());
        }
        if let Some(fd) = self.group_fd() {
            if self.reaped {
                // Only after the owner collected the root. Bound each reactor turn.
                for _ in 0..64 {
                    // SAFETY: no status pointer, only this guardian's children.
                    let reaped = unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) };
                    if reaped <= 0 {
                        break;
                    }
                }
            }
            return match group_signal(fd, 0) {
                Ok(()) => Ok(Population::Populated),
                Err(e) if e.raw_os_error() == Some(libc::ESRCH) && self.reaped => {
                    Ok(Population::Empty)
                }
                Err(e) => Err(e),
            };
        }
        Ok(if !self.reaped {
            Population::Populated
        } else {
            Population::Empty
        })
    }
    pub fn terminate(&self) -> io::Result<()> {
        if let Some(fd) = self.group_fd() {
            let result = group_signal(fd, libc::SIGKILL);
            // An unreaped leader may have moved out of its original group.
            if !self.reaped {
                let _ = self.signal(Signal::KILL);
            }
            return match result {
                Err(e) if e.raw_os_error() == Some(libc::ESRCH) => Ok(()),
                other => other,
            };
        }
        self.signal(Signal::KILL)
    }
    pub(crate) fn grace_signal(&self, stage: &str) -> io::Result<()> {
        if let Some(fd) = self.group_fd() {
            return group_signal(
                fd,
                match stage {
                    "interrupt" => libc::SIGINT,
                    "terminate" => libc::SIGTERM,
                    _ => return Err(io::ErrorKind::Unsupported.into()),
                },
            );
        }
        self.signal(match stage {
            "interrupt" => Signal::INT,
            "terminate" => Signal::TERM,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        })
    }
    fn signal(&self, signal: Signal) -> io::Result<()> {
        // The owner retains the unreaped child identity. Never signal after wait.
        let root = pid(self.pid()?)?;
        process::kill_process(root, signal)?;
        Ok(())
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        if !self.reaped {
            let _ = self.terminate();
            let _ = self.child.try_wait();
        }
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
