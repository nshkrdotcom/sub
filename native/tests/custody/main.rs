use futures_util::future::{try_join, try_join3};
use std::{
    env,
    fs::File,
    future::{pending, ready},
    io::{self, Read, Write},
    time::{Duration, Instant},
};
use sub_native::{
    drain::{Drain, drain_until},
    lifecycle::{Event, Execution, Population, Stop},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::timeout,
};
#[cfg(target_os = "linux")]
mod linux;
#[cfg(windows)]
mod windows;
#[cfg(target_os = "linux")]
use linux::launch;
#[cfg(windows)]
use windows::launch;
type E = io::Result<()>;
const WAIT: Duration = Duration::from_millis(100);
const BLOCK: usize = 64 * 1024;
#[cfg(windows)]
async fn pair(read: bool) -> io::Result<(tokio::net::windows::named_pipe::NamedPipeServer, File)> {
    use std::{
        fs::OpenOptions,
        hash::{BuildHasher, RandomState},
    };
    let path = format!(
        r"\\.\pipe\sub-custody-{:016x}",
        RandomState::new().hash_one(std::process::id())
    );
    let a = tokio::net::windows::named_pipe::ServerOptions::new()
        .first_pipe_instance(true)
        .max_instances(1)
        .access_inbound(read)
        .access_outbound(!read)
        .reject_remote_clients(true)
        .create(&path)?;
    let b = OpenOptions::new().read(!read).write(read).open(path)?;
    a.connect().await?;
    // Reject any other client, including a local connection racing this one.
    use std::os::windows::io::AsRawHandle;
    let mut pid = 0;
    // SAFETY: the connected server stays alive and pid is writable.
    if unsafe {
        windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId(a.as_raw_handle(), &mut pid)
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    if pid != std::process::id() {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok((a, b))
}
#[cfg(windows)]
async fn output() -> io::Result<(impl AsyncRead + Unpin, File)> {
    pair(true).await
}
#[cfg(windows)]
async fn input() -> io::Result<(impl AsyncWrite + Unpin, File)> {
    pair(false).await
}
#[cfg(unix)]
async fn output() -> io::Result<(impl AsyncRead + Unpin, File)> {
    let (w, r) = tokio::net::unix::pipe::pipe()?;
    Ok((r, w.into_blocking_fd()?.into()))
}
#[cfg(unix)]
async fn input() -> io::Result<(impl AsyncWrite + Unpin, File)> {
    let (w, r) = tokio::net::unix::pipe::pipe()?;
    Ok((w, r.into_blocking_fd()?.into()))
}
fn image(mode: &str) -> io::Result<std::path::PathBuf> {
    let mut path = env::current_exe()?;
    if mode == "missing" {
        path.push("impossible-child");
    }
    Ok(path)
}
fn child(mode: &str) -> E {
    if matches!(mode, "gate" | "code" | "idle") {
        io::stdout().write_all(b"!")?;
        io::stdout().flush()?;
        io::stdin().read_exact(&mut [0])?;
        std::process::exit(if mode == "code" { 124 } else { 0 });
    }
    if mode == "tail" {
        #[cfg(target_os = "linux")]
        if env::args().nth(2).as_deref() == Some("force") {
            rustix::process::setsid()?;
        }
        io::stdout().write_all(&std::process::id().to_le_bytes())?;
        io::stdout().flush()?;
        let mut token = [0];
        io::stdin().read_exact(&mut token)?;
        assert_eq!(token, [42]);
        return io::stdout().write_all(b"!");
    }
    if mode == "tree" || mode == "leaf" {
        io::stdout().write_all(&std::process::id().to_le_bytes())?;
        io::stdout().flush()?;
        if mode == "tree" {
            std::process::Command::new(env::current_exe()?)
                .arg("leaf")
                .status()?;
        } else {
            std::thread::sleep(Duration::from_secs(8));
        }
    } else if matches!(mode, "flood" | "force") {
        #[cfg(windows)]
        {
            assert!(
                env::args()
                    .skip(2)
                    .eq(["", "two words", "a\"b\\", "\u{3bb}"])
            );
            assert_eq!(env::var("SUB_LAUNCH_TEST").unwrap(), "x=y");
        }
        io::stdout().write_all(&vec![1; 16 * BLOCK])?;
        io::stderr().write_all(&vec![2; 16 * BLOCK])?;
        let mut bytes = vec![0; 16 * BLOCK];
        io::stdin().read_exact(&mut bytes)?;
        assert!(bytes.iter().all(|b| *b == 3));
        // Deliberate orphan. The independent subreaper or Job owns its remaining lifetime.
        let _tail = std::process::Command::new(env::current_exe()?)
            .args(["tail", mode])
            .spawn()?;
        std::process::exit(0);
    } else {
        io::stdout().write_all(b"!")?;
        io::stdout().flush()?;
        std::thread::sleep(Duration::from_secs(8));
    }
    Ok(())
}
async fn exercise(mode: &str) -> E {
    let (mut input, r) = input().await?;
    let (mut out, w) = output().await?;
    let (mut err, e) = output().await?;
    #[cfg(windows)]
    let (mut sentinel, extra) = output().await?;
    #[cfg(windows)]
    windows::inherit(&extra)?;
    #[cfg(target_os = "linux")]
    if mode == "invalid" {
        assert!(matches!(launch(mode,[r,w,e]),Err(e) if e.kind()==io::ErrorKind::Unsupported));
        return Ok(());
    }
    if mode == "missing" {
        assert!(launch(mode, [r, w, e]).is_err());
        assert_eq!(out.read(&mut [0; 1]).await?, 0);
        assert_eq!(err.read(&mut [0; 1]).await?, 0);
        return Ok(());
    }
    let start = Instant::now();
    let mut root = launch(mode, [r, w, e])?;
    #[cfg(windows)]
    {
        drop(extra);
        assert_eq!(sentinel.read(&mut [0; 1]).await?, 0);
    }
    if mode == "code" {
        assert_eq!(out.read_u8().await?, b'!');
        input.write_u8(42).await?;
        // Both observations ready on the first poll. Status 124 is a real exit.
        assert_eq!(root.wait().await?.code(), Some(124));
        let mut child = Execution::new(root, start);
        let exit = child.next(ready(Stop::TotalDeadline)).await?;
        let Event::Exited {
            status, stop: None, ..
        } = exit
        else {
            panic!("{exit:?}")
        };
        assert_eq!(status.code(), Some(124));
        return Ok(());
    }
    let mut child = Execution::new(root, start);
    if mode == "gate" || mode == "idle" {
        assert_eq!(out.read_u8().await?, b'!');
        let reason = if mode == "gate" {
            Stop::Cancel
        } else {
            Stop::IdleDeadline
        };
        assert_eq!(child.next(ready(reason)).await?, Event::Stopping(reason));
        assert!(
            timeout(WAIT, child.next(ready(Stop::TotalDeadline)))
                .await
                .is_err()
        );
        assert_eq!(child.current(), Some(Event::Stopping(reason)));
        input.write_u8(42).await?;
        let exit = child.next(pending()).await?;
        let Event::Exited { status, stop, .. } = exit else {
            panic!("{exit:?}")
        };
        assert!(status.success());
        assert_eq!(stop, Some(reason));
    } else if matches!(mode, "flood" | "force") {
        let mut a = vec![0; 16 * BLOCK];
        let mut b = vec![0; 16 * BLOCK];
        let feed = async {
            for _ in 0..16 {
                input.write_all(&[3; BLOCK]).await?;
            }
            E::Ok(())
        };
        let (exit, _) = try_join(
            child.next(pending()),
            try_join3(feed, out.read_exact(&mut a), err.read_exact(&mut b)),
        )
        .await?;
        assert!(a.iter().all(|b| *b == 1) && b.iter().all(|b| *b == 2));
        println!("exchange complete");
        let Event::Exited {
            status,
            stop: None,
            elapsed,
        } = exit
        else {
            panic!("{exit:?}")
        };
        assert!(status.success());
        let tail = out.read_u32_le().await?;
        #[cfg(windows)]
        let witness = windows::observe(tail)?;
        let forced = mode == "force";
        let verified = cfg!(windows) || forced;
        assert_eq!(
            child.population()?,
            if verified {
                Population::Populated
            } else {
                Population::Unverified
            }
        );
        let mut buf = Vec::with_capacity(2);
        let deadline = tokio::time::Instant::now() + WAIT;
        assert_eq!(
            drain_until(&mut out, &mut buf, deadline).await?,
            Drain::Expired
        );
        assert!(buf.is_empty());
        assert!(start.elapsed() > elapsed);
        for late in [Stop::Cancel, Stop::TotalDeadline] {
            assert_eq!(child.next(ready(late)).await?, exit);
        }
        if forced {
            child.terminate()?;
        } else {
            input.write_u8(42).await?;
        }
        // Separate teardown observation. EOF here cannot erase the drain expiry.
        let until = tokio::time::Instant::now() + Duration::from_secs(2);
        assert_eq!(drain_until(&mut out, &mut buf, until).await?, Drain::Eof);
        assert_eq!(buf.as_slice(), if forced { &b""[..] } else { b"!" });
        #[cfg(windows)]
        windows::wait(&[witness])?;
        #[cfg(target_os = "linux")]
        linux::reap_tail(tail, forced)?;
        assert_eq!(
            child.population()?,
            if verified {
                Population::Empty
            } else {
                Population::Unverified
            }
        );
        assert_eq!(child.current(), Some(exit));
        #[cfg(target_os = "linux")]
        if forced {
            linux::remove_leaf()?;
            assert!(child.population().is_err());
            assert_eq!(child.current(), Some(exit));
        }
        println!("1 MiB per stream, drain expiry then EOF, forced={forced}, verified={verified}");
    } else {
        assert_eq!(out.read_u8().await?, b'!');
        assert!(timeout(WAIT, child.next(pending())).await.is_err());
        assert_eq!(child.current(), None);
        assert_eq!(
            child.terminate().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let mut count = 0;
        let fill = async {
            for _ in 0..256 {
                input.write_all(&[4; BLOCK]).await?;
                count += 1;
            }
            E::Ok(())
        };
        let quiet = async {
            err.read_u8().await?;
            E::Ok(())
        };
        let held_read = async {
            out.read_u8().await?;
            E::Ok(())
        };
        let (a, b, c) = futures_util::future::join3(
            timeout(WAIT, fill),
            timeout(WAIT, quiet),
            timeout(WAIT, held_read),
        )
        .await;
        assert!(a.is_err() && b.is_err() && c.is_err());
        assert!(count < 256);
        let deadline = async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            Stop::TotalDeadline
        };
        assert_eq!(
            child.next(deadline).await?,
            Event::Stopping(Stop::TotalDeadline)
        );
        child.terminate()?;
        let exit = child.next(ready(Stop::Cancel)).await?;
        let Event::Exited {
            status,
            stop: Some(Stop::TotalDeadline),
            ..
        } = exit
        else {
            panic!("{exit:?}")
        };
        assert!(!status.success());
        assert_eq!(child.next(pending()).await?, exit);

        println!(
            "blocked stdin after {count} accepted chunks, both reads idle; timer and root kill/wait progressed"
        );
    }
    Ok(())
}
// A separate witness kills the launcher without running any of its destructors.
// The root and descendant announce themselves using their actual workload stdout.
fn witness(delegated: bool) -> E {
    use std::process::{Command, Stdio};
    let mut cmd = Command::new(env::current_exe()?);
    cmd.arg("owner").stdout(Stdio::piped());
    #[cfg(target_os = "linux")]
    let leaf = linux::prepare(&mut cmd, delegated)?;
    #[cfg(windows)]
    assert!(!delegated);
    let mut owner = cmd.spawn()?;
    let mut data = [0; 8];
    owner.stdout.take().unwrap().read_exact(&mut data)?;
    let [root, leaf_pid] = [0, 4].map(|i| u32::from_le_bytes(data[i..i + 4].try_into().unwrap()));
    #[cfg(windows)]
    let witnesses = [windows::observe(root)?, windows::observe(leaf_pid)?];
    #[cfg(target_os = "linux")]
    linux::verify(root, leaf_pid, leaf.as_deref())?;
    owner.kill()?;
    assert!(!owner.wait()?.success());
    #[cfg(windows)]
    {
        windows::wait(&witnesses)?;
        println!("abrupt launcher death closed the Job and both processes exited");
    }
    #[cfg(target_os = "linux")]
    linux::cleanup(root, leaf_pid, leaf)?;
    Ok(())
}

async fn owner() -> E {
    let (_input, r) = input().await?;
    let (mut out, w) = output().await?;
    let (_err, e) = output().await?;
    let mut tree = launch("tree", [r, w, e])?;
    let mut data = [0; 8];
    out.read_exact(&mut data).await?;
    io::stdout().write_all(&data)?;
    io::stdout().flush()?;
    tree.wait().await?;
    Err(io::Error::other("owner survived the witness"))
}
fn main() -> E {
    let arg = env::args().nth(1);
    match arg.as_deref() {
        Some("gate" | "idle" | "code" | "tail" | "leaf" | "tree" | "stall" | "flood" | "force") => {
            return child(&arg.unwrap());
        }
        Some("owner") => (),
        _ => witness(arg.as_deref() == Some("--delegated"))?,
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            if arg.as_deref() == Some("owner") {
                return timeout(Duration::from_secs(6), owner()).await?;
            }
            #[cfg(target_os = "linux")]
            exercise("invalid").await?;
            if cfg!(windows) || arg.as_deref() == Some("--delegated") {
                timeout(Duration::from_secs(5), exercise("force")).await??;
            }
            for mode in ["missing", "gate", "idle", "code", "flood", "stall"] {
                timeout(Duration::from_secs(5), exercise(mode)).await??;
            }
            Ok(())
        })
}
