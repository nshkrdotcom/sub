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
fn child(mode: &str) -> E {
    if mode == "flood" {
        io::stdout().write_all(&vec![1; 16 * BLOCK])?;
        io::stderr().write_all(&vec![2; 16 * BLOCK])?;
        let mut bytes = vec![0; 16 * BLOCK];
        io::stdin().read_exact(&mut bytes)?;
        assert!(bytes.iter().all(|b| *b == 3));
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
    let held = w.try_clone()?;
    let mut child = Root::launch(mode, [r, w, e])?;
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
        assert!(timeout(WAIT, out.read_u8()).await.is_err());
        drop(held);
        assert_eq!(out.read(&mut [0; 1]).await?, 0);
        println!("1 MiB per stream verified; root observed before held stdout EOF");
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
        drop(held);
        println!(
            "blocked stdin after {count} accepted chunks, both reads idle; timer and root kill/wait progressed"
        );
    }
    Ok(())
}
fn main() -> E {
    if let Some(mode) = env::args().nth(1) {
        return child(&mode);
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            for mode in ["flood", "stall"] {
                timeout(Duration::from_secs(5), exercise(mode)).await??;
            }
            Ok(())
        })
}
