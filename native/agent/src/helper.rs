//! One separately installed helper, exact process wait, inherited control only.
//! No workload engine or data collector is linked into the agent.
use super::*;
pub type Reader = Box<dyn tokio::io::AsyncRead + Unpin + Send>;
pub type Writer = Box<dyn tokio::io::AsyncWrite + Unpin + Send>;

impl Child {
    /// OS creation, handle duplication and peer-identity reads belong to one
    /// finite charged creator. The control runtime never executes those
    /// synchronous operations, and a caller deadline does not detach the job.
    pub async fn spawn(
        path: &std::path::Path,
        args: &[String],
        end: Instant,
        permit: tokio::sync::OwnedSemaphorePermit,
        route: admission::RouteCharge,
    ) -> io::Result<(Self, Reader, Writer)> {
        let path = path.to_owned();
        let args = args.to_vec();
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _route = route;
            runtime.block_on(Self::spawn_owned(&path, &args, end))
        })
        .await
        .map_err(io::Error::other)?
    }
}

#[cfg(target_os = "linux")]
pub struct Child(tokio::process::Child);
#[cfg(target_os = "linux")]
impl Child {
    async fn spawn_owned(
        path: &std::path::Path,
        args: &[String],
        end: Instant,
    ) -> io::Result<(Self, Reader, Writer)> {
        use std::process::Stdio;
        if Instant::now() >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let mut child = tokio::process::Command::new(path)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let input = child
            .stdout
            .take()
            .expect("configured helper stdout is piped");
        let output = child
            .stdin
            .take()
            .expect("configured helper stdin is piped");
        Ok((Self(child), Box::new(input), Box::new(output)))
    }
    pub async fn wait(&mut self) -> io::Result<()> {
        self.0.wait().await.map(|_| ())
    }
}

#[cfg(windows)]
type Shared = Arc<std::sync::Mutex<sub_custody::windows_io::Pipe>>;
#[cfg(windows)]
struct End(Shared);
#[cfg(windows)]
impl tokio::io::AsyncRead for End {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let mut pipe = self.0.lock().map_err(|_| invalid())?;
        std::pin::Pin::new(&mut *pipe).poll_read(cx, buffer)
    }
}
#[cfg(windows)]
impl tokio::io::AsyncWrite for End {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let mut pipe = self.0.lock().map_err(|_| invalid())?;
        std::pin::Pin::new(&mut *pipe).poll_write(cx, bytes)
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let mut pipe = self.0.lock().map_err(|_| invalid())?;
        std::pin::Pin::new(&mut *pipe).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let mut pipe = self.0.lock().map_err(|_| invalid())?;
        pipe.begin_retirement();
        pipe.poll_retired(cx)
    }
}
#[cfg(windows)]
pub struct Child {
    process: sub_custody::windows::ChildWait,
    parents: [Shared; 2],
}
#[cfg(windows)]
impl Child {
    async fn spawn_owned(
        path: &std::path::Path,
        args: &[String],
        end: Instant,
    ) -> io::Result<(Self, Reader, Writer)> {
        use std::{fs::OpenOptions, os::windows::io::AsRawHandle};
        use sub_custody::windows_io::Pipe;
        if Instant::now() >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        // Allocate the wait context and child ends before OS create. Owning
        // the returned exact helper precedes any subsequent fallible work.
        let wait = sub_custody::windows::PreparedWait::new()?;
        let nonce = hex::encode(sub_custody::random()?);
        let input_name = format!(r"\\.\pipe\sub-v3-control-{nonce}-in");
        let output_name = format!(r"\\.\pipe\sub-v3-control-{nonce}-out");
        let child_input = Pipe::server_file(&input_name, true, false, true, 1)?;
        let parent_output = Pipe::new(Pipe::client_file(&input_name, false, true)?, false, true)?;
        let mut peer = 0;
        if unsafe {
            windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId(
                child_input.as_raw_handle(),
                &mut peer,
            )
        } == 0
            || peer != std::process::id()
        {
            return Err(denied());
        }
        // The exact local client is already connected. Child ends are both
        // OVERLAPPED and neither joins the parent's I/O completion port.
        let mut parent_input = Pipe::new(
            Pipe::server_file(&output_name, true, false, true, 1)?,
            true,
            false,
        )?;
        let child_output = Pipe::client_file(&output_name, false, true)?;
        if let Err(error) = timeout_at(end, parent_input.connected())
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
        {
            parent_input.retire().await?;
            return Err(error);
        }
        if Instant::now() >= end {
            parent_input.retire().await?;
            return Err(io::ErrorKind::TimedOut.into());
        }
        let mut command = windows_spawn::Command::new(path);
        command
            .args(args)
            .stdin(child_input)
            .stdout(child_output)
            .stderr(OpenOptions::new().write(true).open("NUL")?);
        let process = wait.own(
            command.spawn_with(
                windows_spawn::SpawnOptions::new()
                    .creation_flags(windows_spawn::CreationFlags::DETACHED_PROCESS),
            )?,
        );
        let parents = [
            Arc::new(std::sync::Mutex::new(parent_input)),
            Arc::new(std::sync::Mutex::new(parent_output)),
        ];
        Ok((
            Self {
                process,
                parents: parents.clone(),
            },
            Box::new(End(parents[0].clone())),
            Box::new(End(parents[1].clone())),
        ))
    }
    pub async fn wait(&mut self) -> io::Result<()> {
        for parent in &self.parents {
            parent.lock().map_err(|_| invalid())?.begin_retirement();
        }
        std::future::poll_fn(|cx| {
            let mut pending = false;
            for parent in &self.parents {
                match parent.lock().map_err(|_| invalid())?.poll_retired(cx) {
                    std::task::Poll::Pending => pending = true,
                    std::task::Poll::Ready(result) => result?,
                }
            }
            if pending {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(io::Result::Ok(()))
            }
        })
        .await?;
        self.process.wait().await.map(|_| ())
    }
}
