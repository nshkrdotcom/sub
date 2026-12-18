use rustix::process::{self, Pid, Signal};
use std::{env, fs::File, io};
use tokio::process::Command;

use sub_native::linux::Root;
pub(super) fn launch(mode: &str, stdio: [File; 3]) -> io::Result<Root> {
    let mut cmd = Command::new(super::image(mode)?);
    cmd.arg(mode);
    if mode == "invalid" {
        return Root::delegated(cmd, stdio, &File::open(".")?);
    }
    if mode == "tree" && env::args().nth(2).as_deref() == Some("delegated") {
        let parent = process::getppid().ok_or(io::ErrorKind::NotFound)?;
        return Root::delegated(cmd, stdio, &File::open(leaf_path(parent)?)?);
    }
    if mode == "force" {
        let path = leaf_path(process::getpid())?;
        fs::create_dir(&path)?;
        return Root::delegated(cmd, stdio, &File::open(path)?);
    }
    Root::group(cmd, stdio)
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
pub(super) fn reap_tail(id: u32, forced: bool) -> io::Result<()> {
    if forced {
        reap(Pid::from_raw(id as i32).unwrap())?;
        return Ok(());
    }
    let (_, status) = waitpid(
        Some(Pid::from_raw(id as i32).unwrap()),
        WaitOptions::empty(),
    )?
    .unwrap();
    assert_eq!(status.exit_status(), Some(0));
    Ok(())
}

pub(super) fn remove_leaf() -> io::Result<()> {
    fs::remove_dir(leaf_path(process::getpid())?)
}
