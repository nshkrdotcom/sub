use rustix::process::{self, Pid, Signal, WaitOptions, waitpid};
use std::process::Command;
use std::{fs::File, io};
use sub_custody::linux::{Prepared, Root};

pub(super) fn launch(mode: &str, stdio: [File; 3]) -> io::Result<Root> {
    let mut cmd = Command::new(super::image(mode)?);
    cmd.arg(mode);
    Prepared::new(cmd, stdio, false, None)?.launch()
}

pub(super) fn prepare() -> io::Result<()> {
    process::set_child_subreaper(Pid::from_raw(1))?;
    Ok(())
}

pub(super) fn verify(root: u32, child: u32) -> io::Result<()> {
    for id in [root, child] {
        assert_eq!(
            process::getpgid(Pid::from_raw(id as i32))?.as_raw_pid() as u32,
            root
        );
    }
    Ok(())
}

fn reap(pid: Pid) -> io::Result<()> {
    let (_, status) = waitpid(Some(pid), WaitOptions::empty())?.unwrap();
    assert_eq!(status.terminating_signal(), Some(Signal::KILL.as_raw()));
    Ok(())
}

pub(super) fn cleanup(root: u32, child: u32) -> io::Result<()> {
    let root = Pid::from_raw(root as i32).unwrap();
    let child = Pid::from_raw(child as i32).unwrap();
    reap(root)?;
    // Only the independent witness owns this adopted child. Root-only
    // custody deliberately makes no claim about it.
    assert!(waitpid(Some(child), WaitOptions::NOHANG)?.is_none());
    assert_eq!(process::getpgid(Some(child))?, root);
    process::kill_process(child, Signal::KILL)?;
    reap(child)?;
    println!("abrupt owner death killed root; independent witness reaped surviving descendant");
    Ok(())
}

pub(super) fn reap_tail(id: u32, forced: bool) -> io::Result<()> {
    if forced {
        return reap(Pid::from_raw(id as i32).unwrap());
    }
    let (_, status) = waitpid(
        Some(Pid::from_raw(id as i32).unwrap()),
        WaitOptions::empty(),
    )?
    .unwrap();
    assert_eq!(status.exit_status(), Some(0));
    Ok(())
}
