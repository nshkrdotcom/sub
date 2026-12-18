use rustix::process::{self, Pid, Signal};
use std::{env, fs::File, io, os::unix::process::CommandExt};
use tokio::process::{Child, Command};

pub(super) struct Root(Child);
impl Root {
    pub(super) fn launch(mode: &str, [input, out, err]: [File; 3]) -> io::Result<Self> {
        let mut cmd = Command::new(super::image(mode)?);
        cmd.arg(mode)
            .stdin(input)
            .stdout(out)
            .stderr(err)
            .process_group(0)
            .kill_on_drop(true);
        let owner = process::getpid();
        cmd.env_remove("SUB_TEST_ESCAPE_SESSION");
        let membership = if mode == "tree" {
            match env::args().nth(2).as_deref() {
                Some("delegated") => Some(leaf_path(
                    process::getppid().ok_or(io::ErrorKind::NotFound)?,
                )?),
                Some("service") => {
                    let leaf = leaf_path(owner)?;
                    fs::create_dir(&leaf)?;
                    cmd.env("SUB_TEST_ESCAPE_SESSION", "1");
                    Some(leaf)
                }
                _ => None,
            }
        } else {
            None
        };
        let membership = membership
            .map(|dir| File::options().write(true).open(dir.join("cgroup.procs")))
            .transpose()?;
        // SAFETY: between fork and exec use only direct syscalls and stack values.
        // Check for loss of the creating process before the death signal was armed.
        unsafe {
            cmd.as_std_mut().pre_exec(move || {
                if let Some(fd) = &membership
                    && rustix::io::write(fd, b"0")? != 1
                {
                    return Err(rustix::io::Errno::IO.into());
                }
                process::set_parent_process_death_signal(Some(Signal::KILL))?;
                if process::getppid() != Some(owner) {
                    return Err(rustix::io::Errno::SRCH.into());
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
use rustix::process::{WaitOptions, waitpid};
use std::{
    fs,
    path::{Path, PathBuf},
};

fn leaf_path(pid: Pid) -> io::Result<PathBuf> {
    let current = fs::read_to_string("/proc/self/cgroup")?;
    let relative = current
        .trim()
        .strip_prefix("0::/")
        .ok_or(io::ErrorKind::Unsupported)?;
    if !relative
        .split('/')
        .all(|s| !s.is_empty() && s != ".." && s != ".")
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(Path::new("/sys/fs/cgroup")
        .join(relative)
        .join(format!("custody-{}", pid.as_raw_pid())))
}

pub(super) fn prepare(
    cmd: &mut std::process::Command,
    delegated: bool,
) -> io::Result<Option<PathBuf>> {
    // This harness is its own process. Only adopt descendants of the test launcher.
    process::set_child_subreaper(Pid::from_raw(1))?;
    if !delegated {
        return Ok(None);
    }
    let leaf = leaf_path(process::getpid())?;
    fs::create_dir(&leaf)?;
    cmd.arg("delegated");
    Ok(Some(leaf))
}

pub(super) fn verify(root: u32, child: u32, leaf: Option<&Path>) -> io::Result<()> {
    for id in [root, child] {
        assert_eq!(
            process::getpgid(Pid::from_raw(id as i32))?.as_raw_pid() as u32,
            root
        );
        if let Some(dir) = leaf {
            assert!(
                fs::read_to_string(dir.join("cgroup.procs"))?
                    .lines()
                    .any(|s| s == id.to_string())
            );
        }
    }
    Ok(())
}

fn reap(pid: Pid) -> io::Result<()> {
    let (_, status) = waitpid(Some(pid), WaitOptions::empty())?.unwrap();
    assert_eq!(status.terminating_signal(), Some(Signal::KILL.as_raw()));
    Ok(())
}

pub(super) fn cleanup(root: u32, child: u32, leaf: Option<PathBuf>) -> io::Result<()> {
    let root = Pid::from_raw(root as i32).unwrap();
    let child = Pid::from_raw(child as i32).unwrap();
    reap(root)?;
    // PDEATHSIG is not inherited. Only the adopted, still-live child pins this group.
    assert!(waitpid(Some(child), WaitOptions::NOHANG)?.is_none());
    if let Some(dir) = leaf {
        fs::write(dir.join("cgroup.kill"), b"1")?;
        reap(child)?;
        assert!(
            fs::read_to_string(dir.join("cgroup.events"))?
                .lines()
                .any(|line| line == "populated 0")
        );
        fs::remove_dir(dir)?;
        println!("external witness killed delegated cgroup, reaped orphan and verified empty");
    } else {
        assert_eq!(process::getpgid(Some(child))?, root);
        process::kill_process_group(root, Signal::KILL)?;
        reap(child)?;
        println!(
            "parent death killed root only; external witness terminated remaining group and reaped orphan"
        );
    }
    Ok(())
}
pub(super) fn reap_tail(id: u32) -> io::Result<()> {
    let (_, status) = waitpid(
        Some(Pid::from_raw(id as i32).unwrap()),
        WaitOptions::empty(),
    )?
    .unwrap();
    assert_eq!(status.exit_status(), Some(0));
    Ok(())
}

// Test-only startup gate before any workload exists. The independent requester
// checks the actual service properties, even when an undelegated dir is writable.
pub(super) async fn authorize_service()
-> io::Result<impl futures_util::Sink<bytes::Bytes, Error = io::Error> + Unpin> {
    use futures_util::{SinkExt, TryStreamExt};
    let (mut input, mut output) = sub_native::open()?;
    output
        .send(std::process::id().to_le_bytes().to_vec().into())
        .await?;
    if input.try_next().await?.as_deref() != Some(&[1][..]) {
        output
            .send(bytes::Bytes::from_static(b"unsupported"))
            .await?;
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(output)
}
