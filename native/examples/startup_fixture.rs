//! Independent bounded startup witness, never installed as the Sub helper.
use std::{
    env,
    fs::OpenOptions,
    io::{self, Read, Write},
    time::Duration,
};
fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if let [mode, pid] = args.as_slice()
        && mode == "watch"
    {
        let pid = pid.parse::<u32>().map_err(io::Error::other)?;
        return watch(pid);
    }
    if args == ["vm"] {
        io::stdout().write_all(b"ready\n")?;
        io::stdout().flush()?;
        io::stdin().read_exact(&mut [0])?;
        return Ok(());
    }
    let [mode, marker] = args.as_slice() else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    let mut out = OpenOptions::new().create(true).append(true).open(marker)?;
    writeln!(
        out,
        "{} {}",
        std::process::id(),
        env::var("SUB_STARTUP_TOKEN").map_err(io::Error::other)?
    )?;
    out.flush()?;
    drop(out);
    if mode == "linger" {
        // Finite independent witness: inherited output held after root exit.
        std::thread::sleep(Duration::from_secs(3));
        return Ok(());
    }
    if mode == "descendant" {
        let ready = format!("{marker}.descendant");
        let mut child = std::process::Command::new(env::current_exe()?)
            .args(["linger", &ready])
            .spawn()?;
        for _ in 0..200 {
            if std::path::Path::new(&ready).is_file() {
                // Intentionally exit before the child, as the drain witness.
                std::process::exit(42);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill()?;
        child.wait()?;
        return Err(io::Error::other("descendant did not become ready"));
    }
    if mode == "pulse" {
        for _ in 0..5 {
            io::stdout().write_all(b"p")?;
            io::stdout().flush()?;
            std::thread::sleep(Duration::from_millis(100));
        }
        std::thread::sleep(Duration::from_secs(20));
        return Ok(());
    }
    if mode == "echo" {
        let mut data = Vec::new();
        io::stdin().take(128 * 1024).read_to_end(&mut data)?;
        io::stdout().write_all(&data)?;
        io::stdout().flush()?;
        io::stderr().write_all(b"\x00\xff\r\nerr")?;
        io::stderr().flush()?;
        std::process::exit(42);
    }
    if mode == "burst" || mode == "flood" || mode == "small_burst" {
        let chunk = [0xa5; 16 * 1024];
        for _ in 0..if mode == "small_burst" { 1 } else { 128 } {
            io::stdout().write_all(&chunk)?;
        }
        io::stdout().flush()?;
        if mode != "flood" {
            std::process::exit(42);
        }
        std::thread::sleep(Duration::from_secs(20));
        return Ok(());
    }
    if mode == "exit" {
        std::process::exit(42);
    }
    if mode != "hold" {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // Bound even an orphaned test workload if the harness itself fails.
    std::thread::sleep(Duration::from_secs(20));
    Ok(())
}

// Independent death witness. Pin identity before allowing the test to inject
// a failure, and require a real OS wait result rather than a missing PID.
#[cfg(target_os = "linux")]
fn watch(pid: u32) -> io::Result<()> {
    use rustix::{
        event::{PollFd, PollFlags, Timespec, poll},
        process::{Pid, PidfdFlags, pidfd_open},
    };
    let pid = i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or(io::ErrorKind::InvalidInput)?;
    let fd = pidfd_open(pid, PidfdFlags::empty())?;
    let zero = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let limit = Timespec {
        tv_sec: 8,
        tv_nsec: 0,
    };
    if poll(&mut [PollFd::new(&fd, PollFlags::IN)], Some(&zero))? != 0 {
        return Err(io::Error::other("root already exited"));
    }
    witness_ready()?;
    let mut fds = [PollFd::new(&fd, PollFlags::IN)];
    if poll(&mut fds, Some(&limit))? == 0 || !fds[0].revents().contains(PollFlags::IN) {
        return Err(io::ErrorKind::TimedOut.into());
    }
    witness_exited()
}

#[cfg(windows)]
fn watch(pid: u32) -> io::Result<()> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::{
        Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT},
        System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject},
    };
    // SAFETY: retain a non-inheritable wait-only handle; never signal by PID.
    let handle = unsafe {
        let raw = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        OwnedHandle::from_raw_handle(raw)
    };
    // SAFETY: the owned handle stays live through each wait.
    if unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) } != WAIT_TIMEOUT {
        return Err(io::Error::other("root already exited or wait failed"));
    }
    witness_ready()?;
    if unsafe { WaitForSingleObject(handle.as_raw_handle(), 8000) } != WAIT_OBJECT_0 {
        return Err(io::Error::other("root exit was not observed"));
    }
    witness_exited()
}

fn witness_ready() -> io::Result<()> {
    io::stdout().write_all(b"ready\n")?;
    io::stdout().flush()
}

fn witness_exited() -> io::Result<()> {
    io::stdout().write_all(b"exited\n")?;
    io::stdout().flush()?;
    // Keep the witness alive until the controller receives its stdout on Windows.
    io::stdin().read_exact(&mut [0])
}
