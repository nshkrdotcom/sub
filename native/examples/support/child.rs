//! Bounded test subprocesses. Keep the original Child through rollback.
use std::{
    io::{self, Read},
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};
const ROLLBACK_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 8192;

fn read_pipe(pipe: impl Read) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    pipe.take((MAX_BYTES + 1) as u64).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "fixture child output exceeded bound",
        ));
    }
    Ok(bytes)
}

fn child_timeout() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "bounded fixture child timed out")
}

pub(super) fn wait(child: &mut Child, timeout: Duration) -> io::Result<std::process::ExitStatus> {
    if let Some(status) = child.try_wait()? {
        return Ok(status);
    }
    #[cfg(target_os = "linux")]
    {
        use rustix::{
            event::{PollFd, PollFlags, poll},
            process::{Pid, PidfdFlags, pidfd_open},
        };
        // The unreaped Child pins its PID until this sole waiter collects it.
        let pid = Pid::from_raw(child.id() as i32).ok_or(io::ErrorKind::InvalidInput)?;
        let fd = pidfd_open(pid, PidfdFlags::empty())?;
        let limit = timeout.try_into().map_err(io::Error::other)?;
        if poll(&mut [PollFd::new(&fd, PollFlags::IN)], Some(&limit))? == 0 {
            return Err(child_timeout());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::{
            Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT},
            System::Threading::WaitForSingleObject,
        };
        // SAFETY: the borrowed Child retains the original process handle.
        match unsafe { WaitForSingleObject(child.as_raw_handle(), timeout.as_millis() as u32) } {
            WAIT_OBJECT_0 => (),
            WAIT_TIMEOUT => return Err(child_timeout()),
            _ => return Err(io::Error::last_os_error()),
        }
    }
    child
        .try_wait()?
        .ok_or_else(|| io::Error::other("child signaled without exit status"))
}

pub(super) fn terminate_owned_child(child: &mut Child) -> io::Result<()> {
    // A kill can race natural exit. Only the owned child's status settles it.
    let _ = child.kill();
    wait(child, ROLLBACK_TIMEOUT).map(|_| ()).map_err(|e| {
        io::Error::other(format!(
            "fixture child termination rollback unconfirmed: {e}"
        ))
    })
}

fn collect_bounded_output(child: &mut Child, deadline: Instant) -> io::Result<Output> {
    let out = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("missing fixture stdout pipe"))?;
    let err = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("missing fixture stderr pipe"))?;
    // A reader result is not its thread's termination. Scoped joins retain both
    // original pipe owners through every error and forbid a later fixture case
    // while a descendant still holds either original pipe open. The enclosing
    // command owner keeps its original deadline and reports unresolved cleanup
    // if this actual join cannot complete; no detached reader is discharged.
    thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel(2);
        let stdout = tx.clone();
        let result = (|| {
            thread::Builder::new().spawn_scoped(scope, move || {
                let _ = stdout.send((0, read_pipe(out)));
            })?;
            thread::Builder::new().spawn_scoped(scope, move || {
                let _ = tx.send((1, read_pipe(err)));
            })?;
            let mut streams = [Vec::new(), Vec::new()];
            for _ in 0..2 {
                let (index, bytes) = rx
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .map_err(|e| match e {
                        std::sync::mpsc::RecvTimeoutError::Timeout => child_timeout(),
                        std::sync::mpsc::RecvTimeoutError::Disconnected => {
                            io::Error::other("fixture pipe reader disconnected")
                        }
                    })?;
                streams[index] = bytes?;
            }
            let [stdout, stderr] = streams;
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or_else(child_timeout)?;
            Ok(Output {
                status: wait(child, remaining)?,
                stdout,
                stderr,
            })
        })();
        match result {
            Ok(output) => Ok(output),
            Err(error) => {
                // This runs before the scope joins: a blocked reader must not
                // prevent termination of the exact original Child.
                terminate_owned_child(child)
                    .map_err(|cleanup| io::Error::other(format!("{error}; {cleanup}")))?;
                Err(error)
            }
        }
    })
}

pub(super) fn run(command: &mut Command, timeout: Duration) -> io::Result<Output> {
    let deadline = Instant::now() + timeout;
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // Every error after spawn, including reader startup, I/O or wait
    // failure, must settle the exact child before returning. JSON decoding
    // occurs only after successful exit observation and bounded pipe drains.
    match collect_bounded_output(&mut child, deadline) {
        Ok(output) => Ok(output),
        Err(error) => {
            if let Err(cleanup) = terminate_owned_child(&mut child) {
                return Err(io::Error::other(format!("{error}; {cleanup}")));
            }
            Err(error)
        }
    }
}
