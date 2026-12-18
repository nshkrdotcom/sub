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
        Self::spawn(command, stdio, None)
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
        Self::spawn(command, stdio, Some(leaf))
    }

    fn spawn(
        mut command: Command,
        [input, output, error]: [File; 3],
        leaf: Option<Leaf>,
    ) -> io::Result<Self> {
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
            leaf,
        })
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
        // Never signal a numeric group after reaping the leader.
        let pid = self
            .child
            .id()
            .and_then(|id| Pid::from_raw(id as i32))
            .ok_or(io::ErrorKind::NotFound)?;
        process::kill_process_group(pid, Signal::KILL)?;
        Ok(())
    }
}
