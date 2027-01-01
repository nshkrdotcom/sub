//! Root or pidfd-bound process group. A process that leaves the group is outside it.
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use rustix::process::{self, Pid, Signal};
use std::process::{Child, Command};
use std::{ffi::CString, os::fd::OwnedFd, os::unix::ffi::OsStrExt};
use std::{fs::File, io, os::fd::AsRawFd, os::unix::process::CommandExt, process::ExitStatus};
use std::{
    io::{IoSlice, IoSliceMut},
    mem::MaybeUninit,
    os::{fd::AsFd, unix::net::UnixDatagram},
};
use sub_core::lifecycle::Population;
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

/// In the forked child, mark all inherited descriptors except stdio for
/// closure on exec. Keep the exec-error pipe available until exec itself.
///
/// # Safety
/// Call only between fork and exec, before allowing the bootstrap reader.
pub unsafe fn close_unrelated_on_exec() -> io::Result<()> {
    if unsafe {
        libc::syscall(
            libc::SYS_close_range,
            3u32,
            u32::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn group_available() -> bool {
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

pub fn prepare_group() -> io::Result<()> {
    // One workload per guardian. Adopt orphaned members so a broken container
    // init cannot leave their zombies pinning the group forever.
    process::set_child_subreaper(Pid::from_raw(1))?;
    Ok(())
}

// The private datagram queues a kernel reference to the exact group leader
// before exec. Neither side waits for the other side of Command::spawn.
// No heap, runtime registration or blocking send in the forked child.
fn pin_group(socket: &UnixDatagram) -> io::Result<()> {
    let fd = process::pidfd_open(process::getpid(), process::PidfdFlags::empty())?;
    let rights = [fd.as_fd()];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut msg = SendAncillaryBuffer::new(&mut space);
    if !msg.push(SendAncillaryMessage::ScmRights(&rights))
        || sendmsg(
            socket,
            &[IoSlice::new(&[1])],
            &mut msg,
            SendFlags::DONTWAIT | SendFlags::NOSIGNAL,
        )? != 1
    {
        return Err(io::Error::from_raw_os_error(libc::EIO));
    }
    Ok(())
}

fn take_pin(socket: UnixDatagram) -> io::Result<OwnedFd> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut msg = RecvAncillaryBuffer::new(&mut space);
    let mut data = [0];
    let received = recvmsg(
        socket,
        &mut [IoSliceMut::new(&mut data)],
        &mut msg,
        RecvFlags::DONTWAIT | RecvFlags::CMSG_CLOEXEC,
    )?;
    if received.bytes == 1
        && data == [1]
        && let Some(RecvAncillaryMessage::ScmRights(mut rights)) = msg.drain().next()
        && let Some(fd) = rights.next()
    {
        return Ok(fd);
    }
    Err(io::ErrorKind::InvalidData.into())
}

pub struct Root {
    child: Child,
    wait: Option<AsyncFd<OwnedFd>>,
    group: bool,
    reaped: bool,
    handoff: Option<UnixDatagram>,
    unregistered: Option<OwnedFd>,
}

/// All child strings, inheritance and group handoff exist before launch.
pub struct Prepared {
    command: Command,
    group: bool,
    handoff: Option<UnixDatagram>,
}
impl Prepared {
    /// Spawn on the long-lived guardian thread. PDEATHSIG protects this root
    /// only. A private process group avoids joining the controller's group.
    pub fn new(
        mut command: Command,
        [input, output, error]: [File; 3],
        group: bool,
        bootstrap: Option<crate::bootstrap::BootstrapReader>,
    ) -> io::Result<Self> {
        if let Some(reader) = &bootstrap {
            command.env(crate::bootstrap::FD_ENV, reader.descriptor().to_string());
        }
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
        if args.len() > 4097 || env.len() > 4097 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let (handoff, sender) = if group {
            let (rx, tx) = UnixDatagram::pair()?;
            (Some(rx), Some(tx))
        } else {
            (None, None)
        };
        let owner = process::getpid();
        // SAFETY: only direct syscalls and stack values between fork and exec.
        unsafe {
            command.pre_exec(move || {
                process::set_parent_process_death_signal(Some(Signal::KILL))?;
                if process::getppid() != Some(owner) {
                    return Err(rustix::io::Errno::SRCH.into());
                }
                if let Some(socket) = &sender {
                    pin_group(socket)?;
                }
                close_unrelated_on_exec()?;
                if let Some(reader) = &bootstrap {
                    // Only the child copy becomes inheritable. The owned fd
                    // was normalized >=3 before stdio installation and stays
                    // retained by this closure through Command's status pipe.
                    let fd = reader.descriptor();
                    let flags = libc::fcntl(fd, libc::F_GETFD);
                    if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                let mut argv = [std::ptr::null(); 4098];
                let mut envp = [std::ptr::null(); 4098];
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
        Ok(Self {
            command,
            group,
            handoff,
        })
    }
    pub fn launch(mut self) -> io::Result<Root> {
        // std returns the raw child directly. No fallible runtime registration
        // separates successful exec from this owner's kill/reap guard.
        Ok(Root {
            child: self.command.spawn()?,
            wait: None,
            group: self.group,
            reaped: false,
            handoff: self.handoff,
            unregistered: None,
        })
    }
}

impl Root {
    pub fn register(&mut self) -> io::Result<()> {
        let leader = pid(self.pid()?)?;
        let acquired = match (self.unregistered.take(), self.handoff.take()) {
            (Some(fd), _) => Ok(fd),
            (_, Some(socket)) => take_pin(socket),
            _ => process::pidfd_open(leader, process::PidfdFlags::empty()).map_err(io::Error::from),
        };
        let result = acquired.and_then(|fd| {
            // SAFETY: AsyncFd has exclusive ownership through deregistration.
            unsafe { AsyncFd::register(fd) }.map_err(|error| {
                let (fd, cause) = error.into_parts();
                self.unregistered = Some(fd);
                cause
            })
        });
        match result {
            Ok(fd) => {
                self.wait = Some(fd);
                Ok(())
            }
            Err(err) => {
                if self.group && self.group_fd().is_none() {
                    // The exact unreaped leader still pins its numeric group.
                    let _ = process::kill_process_group(leader, Signal::KILL);
                }
                let _ = self.terminate();
                Err(err)
            }
        }
    }

    pub fn pid(&self) -> io::Result<u32> {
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
            self.register()?;
        }
        loop {
            self.reap_adopted()?;
            // Orphan exits need not make the original root pidfd readable.
            // A bounded tick keeps reaping live even while the root is idle.
            let ready = tokio::time::timeout(
                std::time::Duration::from_millis(25),
                self.wait.as_ref().unwrap().readable(),
            )
            .await;
            if let Ok(ready) = ready {
                ready?.clear_ready();
            }
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
        }
    }

    fn reap_adopted(&self) -> io::Result<()> {
        if !self.group {
            return Ok(());
        }
        for _ in 0..64 {
            // SAFETY: waitid initializes this POD siginfo. WNOWAIT leaves the
            // status owned until the selected child identity is classified.
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            let result = unsafe {
                libc::waitid(
                    libc::P_ALL,
                    0,
                    &mut info,
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if result < 0 {
                let error = io::Error::last_os_error();
                match error.raw_os_error() {
                    Some(libc::ECHILD) => break,
                    Some(libc::EINTR) => continue,
                    _ => return Err(error),
                }
            }
            // SAFETY: successful waitid supplies the child PID union field.
            let child = unsafe { info.si_pid() };
            if child == 0 || child == self.child.id() as libc::pid_t {
                // The original root status belongs exclusively to Child.
                break;
            }
            // SAFETY: selected unreaped child pins this PID; no other thread
            // waits for guardian children. Never use broad consuming wait.
            let result = unsafe { libc::waitpid(child, std::ptr::null_mut(), libc::WNOHANG) };
            if result < 0 {
                let error = io::Error::last_os_error();
                if !matches!(error.raw_os_error(), Some(libc::EINTR | libc::ECHILD)) {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn group_fd(&self) -> Option<&OwnedFd> {
        if !self.group {
            return None;
        }
        self.wait
            .as_ref()
            .map(AsyncFd::get_ref)
            .or(self.unregistered.as_ref())
    }
    pub fn population(&self) -> io::Result<Population> {
        if self.group && self.group_fd().is_none() {
            return Err(io::ErrorKind::Other.into());
        }
        if let Some(fd) = self.group_fd() {
            self.reap_adopted()?;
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
    pub fn grace_signal(&self, stage: &str) -> io::Result<()> {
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

#[cfg(feature = "direct-watch")]
mod watch {
    use super::*;
    pub fn vm_watch_available() -> bool {
        process::pidfd_open(process::getpid(), process::PidfdFlags::empty()).is_ok()
    }

    pub struct VmWatch(tokio::io::unix::AsyncFd<OwnedFd>);
    impl VmWatch {
        pub fn open(value: u32, expected: &str) -> io::Result<Self> {
            let fd = process::pidfd_open(pid(value)?, process::PidfdFlags::empty())?;
            // SAFETY: the owned pidfd remains open and refers to the same file
            // description until AsyncFd deregisters it; VmWatch never replaces it.
            let watch = Self(unsafe { tokio::io::unix::AsyncFd::register(fd)? });
            if vm_identity(value)? != expected || watch.dead()? {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(watch)
        }
        pub fn dead(&self) -> io::Result<bool> {
            use rustix::event::{PollFd, PollFlags, Timespec, poll};
            Ok(poll(
                &mut [PollFd::new(self.0.get_ref(), PollFlags::IN)],
                Some(&Timespec {
                    tv_sec: 0,
                    tv_nsec: 0,
                }),
            )? != 0)
        }
        pub async fn wait(&self) -> io::Result<()> {
            let _ready = self.0.readable().await?;
            Ok(())
        }
    }
}
#[cfg(feature = "direct-watch")]
pub use watch::*;

#[cfg(all(test, feature = "direct-watch"))]
#[path = "linux_tests.rs"]
mod tests;
