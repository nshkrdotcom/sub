//! Linux process-group custody. A group cannot contain a descendant that leaves it.
use rustix::process::{self, Pid, Signal};
use std::{fs::File, io, os::unix::process::CommandExt, process::ExitStatus};
use tokio::process::{Child, Command};

pub struct Root(Child);

impl Root {
    /// Spawn on the long-lived guardian thread. Linux arms the parent-death
    /// signal against the creating thread. It protects the root only.
    pub fn group(mut command: Command, [input, output, error]: [File; 3]) -> io::Result<Self> {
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
        command.spawn().map(Self)
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.0.try_wait()
    }
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.0.wait().await
    }

    pub fn terminate(&self) -> io::Result<()> {
        // Never signal a numeric group after reaping the leader.
        let pid = self
            .0
            .id()
            .and_then(|id| Pid::from_raw(id as i32))
            .ok_or(io::ErrorKind::NotFound)?;
        process::kill_process_group(pid, Signal::KILL)?;
        Ok(())
    }
}
