use rustix::process::{self, Pid, Signal};
use std::{env, fs::File, io, os::unix::process::CommandExt};
use tokio::process::{Child, Command};

pub(super) struct Root(Child);
impl Root {
    pub(super) fn launch(mode: &str, [input, out, err]: [File; 3]) -> io::Result<Self> {
        let mut cmd = Command::new(env::current_exe()?);
        cmd.arg(mode)
            .stdin(input)
            .stdout(out)
            .stderr(err)
            .process_group(0)
            .kill_on_drop(true);
        let owner = process::getpid();
        // SAFETY: between fork and exec use only direct syscalls and stack values.
        // Check for loss of the creating process before the death signal was armed.
        unsafe {
            cmd.as_std_mut().pre_exec(move || {
                process::set_parent_process_death_signal(Some(Signal::KILL))?;
                if process::getppid() != Some(owner) {
                    return Err(io::Error::from_raw_os_error(3));
                }
                Ok(())
            });
        }
        cmd.spawn().map(Self)
    }
    pub(super) async fn success(&mut self) -> io::Result<bool> {
        Ok(self.0.wait().await?.success())
    }
    pub(super) fn terminate(&self) -> io::Result<()> {
        // This sole owner may signal only before reaping its group leader.
        let pid = self
            .0
            .id()
            .and_then(|id| Pid::from_raw(id as i32))
            .ok_or(io::ErrorKind::NotFound)?;
        process::kill_process_group(pid, Signal::KILL)?;
        Ok(())
    }
}
