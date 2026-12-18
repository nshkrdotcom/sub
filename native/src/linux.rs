//! Linux root-only custody. Descendants are outside this guarantee.
use crate::lifecycle::Population;
use rustix::process::{self, Pid, Signal};
use std::os::fd::OwnedFd;
use std::{fs::File, io, os::unix::process::CommandExt, process::ExitStatus};
use tokio::process::{Child, Command};

pub struct Root {
    child: Child,
}

impl Root {
    /// Spawn on the long-lived guardian thread. PDEATHSIG protects this root
    /// only. A private process group avoids joining the controller's group.
    pub fn spawn(mut command: Command, [input, output, error]: [File; 3]) -> io::Result<Self> {
        command
            .stdin(input)
            .stdout(output)
            .stderr(error)
            .process_group(0)
            .kill_on_drop(true);
        let owner = process::getpid();
        // SAFETY: only direct syscalls and stack values between fork and exec.
        unsafe {
            command.as_std_mut().pre_exec(move || {
                process::set_parent_process_death_signal(Some(Signal::KILL))?;
                if process::getppid() != Some(owner) {
                    return Err(rustix::io::Errno::SRCH.into());
                }
                Ok(())
            });
        }
        Ok(Self {
            child: command.spawn()?,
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
        Ok(if self.child.id().is_some() {
            Population::Populated
        } else {
            Population::Empty
        })
    }
    pub fn terminate(&self) -> io::Result<()> {
        self.signal(Signal::KILL)
    }
    pub(crate) fn grace_signal(&self, stage: &str) -> io::Result<()> {
        self.signal(match stage {
            "interrupt" => Signal::INT,
            "terminate" => Signal::TERM,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        })
    }
    fn signal(&self, signal: Signal) -> io::Result<()> {
        // Tokio retains the unreaped child identity. Never signal after wait.
        let root = pid(self.pid()?)?;
        process::kill_process(root, signal)?;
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
