use futures_util::future::try_join3;
use std::{
    env,
    fs::File,
    io::{self, Read, Write},
    time::Duration,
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
use linux::Root;
#[cfg(windows)]
use windows::Root;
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
    #[cfg(target_os = "linux")]
    if mode == "leaf" && env::var_os("SUB_TEST_ESCAPE_SESSION").is_some() {
        rustix::process::setsid()?;
    }
    if mode == "tail" {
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
    } else if mode == "flood" {
        io::stdout().write_all(&vec![1; 16 * BLOCK])?;
        io::stderr().write_all(&vec![2; 16 * BLOCK])?;
        let mut bytes = vec![0; 16 * BLOCK];
        io::stdin().read_exact(&mut bytes)?;
        assert!(bytes.iter().all(|b| *b == 3));
        // Deliberate orphan. The independent subreaper or Job owns its remaining lifetime.
        let _tail = std::process::Command::new(env::current_exe()?)
            .arg("tail")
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
    if mode == "missing" {
        assert!(Root::launch(mode, [r, w, e]).is_err());
        assert_eq!(out.read(&mut [0; 1]).await?, 0);
        assert_eq!(err.read(&mut [0; 1]).await?, 0);
        return Ok(());
    }
    let mut child = Root::launch(mode, [r, w, e])?;
    #[cfg(windows)]
    {
        drop(extra);
        assert_eq!(sentinel.read(&mut [0; 1]).await?, 0);
    }
    if mode == "flood" {
        let mut a = vec![0; 16 * BLOCK];
        let mut b = vec![0; 16 * BLOCK];
        let feed = async {
            for _ in 0..16 {
                input.write_all(&[3; BLOCK]).await?;
            }
            E::Ok(())
        };
        try_join3(feed, out.read_exact(&mut a), err.read_exact(&mut b)).await?;
        assert!(a.iter().all(|b| *b == 1) && b.iter().all(|b| *b == 2));
        println!("exchange complete");
        assert!(child.success().await?);
        let tail = out.read_u32_le().await?;
        #[cfg(windows)]
        let witness = windows::observe(tail)?;
        assert!(timeout(WAIT, out.read_u8()).await.is_err());
        input.write_u8(42).await?;
        assert_eq!(out.read_u8().await?, b'!');
        #[cfg(windows)]
        windows::wait(&[witness])?;
        #[cfg(target_os = "linux")]
        linux::reap_tail(tail)?;
        assert_eq!(out.read(&mut [0; 1]).await?, 0);
        println!("1 MiB per stream verified; root observed before descendant reply and EOF");
    } else {
        assert_eq!(out.read_u8().await?, b'!');
        assert!(timeout(WAIT, child.success()).await.is_err());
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
        child.terminate()?;
        assert!(!child.success().await?);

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

fn report(data: [u8; 8]) -> E {
    io::stdout().write_all(&data)?;
    io::stdout().flush()
}

async fn owner() -> E {
    #[cfg(target_os = "linux")]
    let mut service = if env::args().nth(2).as_deref() == Some("service") {
        Some(linux::authorize_service().await?)
    } else {
        None
    };
    let (_input, r) = input().await?;
    let (mut out, w) = output().await?;
    let (_err, e) = output().await?;
    let mut tree = Root::launch("tree", [r, w, e])?;
    let mut data = [0; 8];
    out.read_exact(&mut data).await?;
    #[cfg(target_os = "linux")]
    if let Some(output) = service.as_mut() {
        use futures_util::SinkExt;
        output.send(data.to_vec().into()).await?;
    } else {
        report(data)?;
    }
    #[cfg(windows)]
    report(data)?;
    tree.success().await?;
    Err(io::Error::other("owner survived the witness"))
}
fn main() -> E {
    let arg = env::args().nth(1);
    match arg.as_deref() {
        Some("tail" | "leaf" | "tree" | "stall" | "flood") => return child(&arg.unwrap()),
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
            for mode in ["missing", "flood", "stall"] {
                timeout(Duration::from_secs(5), exercise(mode)).await??;
            }
            Ok(())
        })
}
