//! Low-level protected local carriers. No launch policy or managed retention.
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};

#[cfg(target_os = "linux")]
mod endpoint {
    use super::*;
    use std::{
        ffi::CString,
        os::fd::{AsRawFd, FromRawFd, OwnedFd},
        path::Path,
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::io::ReadBuf;

    fn cstring(text: &[u8]) -> io::Result<CString> {
        CString::new(text).map_err(|_| io::ErrorKind::InvalidInput.into())
    }
    fn stat_at(fd: i32, name: &CString) -> io::Result<libc::stat> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        if unsafe {
            libc::fstatat(
                fd,
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { stat.assume_init() })
    }
    fn same(a: &libc::stat, b: &libc::stat) -> bool {
        a.st_dev == b.st_dev && a.st_ino == b.st_ino
    }
    pub struct Listener {
        listener: Option<tokio::net::UnixListener>,
        root: OwnedFd,
        directory: OwnedFd,
        name: CString,
        directory_stat: libc::stat,
        socket_stat: libc::stat,
        endpoint: String,
        remove_directory: bool,
    }
    impl Listener {
        pub fn begin_retirement(&mut self) {
            self.listener = None;
        }
        pub fn poll_retired(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.listener.is_none() {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }

        pub fn bind(incarnation: &str, configured: Option<&Path>) -> io::Result<Self> {
            if incarnation.len() != 32
                || !incarnation
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let root_path = configured.unwrap_or(Path::new("/tmp"));
            if !root_path.is_absolute() {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            use std::os::unix::ffi::OsStrExt;
            let root_name = cstring(root_path.as_os_str().as_bytes())?;
            let raw = unsafe {
                libc::open(
                    root_name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if raw < 0 {
                return Err(io::Error::last_os_error());
            }
            let root = unsafe { OwnedFd::from_raw_fd(raw) };
            let root_stat = stat_at(root.as_raw_fd(), &cstring(b".")?)?;
            let uid = unsafe { libc::geteuid() };
            let protected_user = root_stat.st_uid == uid && root_stat.st_mode & 0o022 == 0;
            let sticky_system = root_stat.st_uid == 0 && root_stat.st_mode & libc::S_ISVTX != 0;
            if !protected_user && !sticky_system {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let random = crate::random()?;
            let suffix: String = random[..16]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let name_text = format!("sub-v3-{incarnation}-{suffix}");
            let endpoint_path = root_path.join(&name_text).join("data");
            let endpoint = endpoint_path
                .to_str()
                .ok_or(io::ErrorKind::InvalidInput)?
                .to_owned();
            // Linux sockaddr_un includes a trailing NUL. Validate the offered
            // pathname before reserving the directory or creating a workload.
            if endpoint.len() > 107 {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let name = cstring(name_text.as_bytes())?;
            if unsafe { libc::mkdirat(root.as_raw_fd(), name.as_ptr(), 0o700) } != 0 {
                return Err(io::Error::last_os_error());
            }
            let opened = unsafe {
                libc::openat(
                    root.as_raw_fd(),
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if opened < 0 {
                let error = io::Error::last_os_error();
                unsafe {
                    libc::unlinkat(root.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
                }
                return Err(error);
            }
            let directory = unsafe { OwnedFd::from_raw_fd(opened) };
            let directory_stat = stat_at(directory.as_raw_fd(), &cstring(b".")?)?;
            if directory_stat.st_uid != uid || directory_stat.st_mode & 0o777 != 0o700 {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let relative = format!("/proc/self/fd/{}/data", directory.as_raw_fd());
            let listener = match tokio::net::UnixListener::bind(&relative) {
                Ok(listener) => listener,
                Err(error) => {
                    unsafe {
                        libc::unlinkat(root.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
                    }
                    return Err(error);
                }
            };
            let data = cstring(b"data")?;
            if unsafe { libc::fchmodat(directory.as_raw_fd(), data.as_ptr(), 0o600, 0) } != 0 {
                let error = io::Error::last_os_error();
                drop(listener);
                unsafe {
                    libc::unlinkat(directory.as_raw_fd(), data.as_ptr(), 0);
                    libc::unlinkat(root.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
                }
                return Err(error);
            }
            let socket_stat = stat_at(directory.as_raw_fd(), &data)?;
            if socket_stat.st_mode & libc::S_IFMT != libc::S_IFSOCK
                || socket_stat.st_uid != uid
                || socket_stat.st_mode & 0o777 != 0o600
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(Self {
                listener: Some(listener),
                root,
                directory,
                name,
                directory_stat,
                socket_stat,
                endpoint,
                remove_directory: true,
            })
        }
        pub fn bind_independent(path: &Path, _incarnation: &str) -> io::Result<Self> {
            use std::os::unix::ffi::OsStrExt;
            if !path.is_absolute() {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let endpoint = path
                .join("data")
                .to_str()
                .ok_or(io::ErrorKind::InvalidInput)?
                .to_owned();
            if endpoint.len() > 107 {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let text = cstring(path.as_os_str().as_bytes())?;
            let raw = unsafe {
                libc::open(
                    text.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if raw < 0 {
                return Err(io::Error::last_os_error());
            }
            let directory = unsafe { OwnedFd::from_raw_fd(raw) };
            let name = cstring(b".")?;
            let directory_stat = stat_at(directory.as_raw_fd(), &name)?;
            if directory_stat.st_uid != unsafe { libc::geteuid() }
                || directory_stat.st_mode & 0o777 != 0o700
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let root = directory.try_clone()?;
            let data = cstring(b"data")?;
            // Existing data belongs to its original installation/obligation.
            // Never unlink it just to make the replacement bind succeed.
            match stat_at(directory.as_raw_fd(), &data) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                _ => return Err(io::ErrorKind::AlreadyExists.into()),
            }
            let listener = tokio::net::UnixListener::bind(format!(
                "/proc/self/fd/{}/data",
                directory.as_raw_fd()
            ))?;
            if unsafe { libc::fchmodat(directory.as_raw_fd(), data.as_ptr(), 0o600, 0) } != 0 {
                let error = io::Error::last_os_error();
                drop(listener);
                unsafe {
                    libc::unlinkat(directory.as_raw_fd(), data.as_ptr(), 0);
                }
                return Err(error);
            }
            let socket_stat = stat_at(directory.as_raw_fd(), &data)?;
            Ok(Self {
                listener: Some(listener),
                root,
                directory,
                name,
                directory_stat,
                socket_stat,
                endpoint,
                remove_directory: false,
            })
        }
        pub fn endpoint(&self) -> &str {
            &self.endpoint
        }
        pub fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Peer>> {
            let (stream, _) = std::task::ready!(
                self.listener
                    .as_ref()
                    .ok_or(io::ErrorKind::NotConnected)?
                    .poll_accept(cx)
            )?;
            if stream.peer_cred()?.uid() != unsafe { libc::geteuid() } {
                return Poll::Ready(Err(io::ErrorKind::PermissionDenied.into()));
            }
            Poll::Ready(Ok(Peer {
                stream: Some(stream),
            }))
        }
    }
    impl Drop for Listener {
        fn drop(&mut self) {
            self.listener = None;
            if let Ok(data) = cstring(b"data")
                && stat_at(self.directory.as_raw_fd(), &data)
                    .is_ok_and(|now| same(&now, &self.socket_stat))
            {
                unsafe {
                    libc::unlinkat(self.directory.as_raw_fd(), data.as_ptr(), 0);
                }
            }
            if self.remove_directory
                && stat_at(self.root.as_raw_fd(), &self.name)
                    .is_ok_and(|now| same(&now, &self.directory_stat))
            {
                unsafe {
                    libc::unlinkat(
                        self.root.as_raw_fd(),
                        self.name.as_ptr(),
                        libc::AT_REMOVEDIR,
                    );
                }
            }
        }
    }
    pub struct Peer {
        stream: Option<tokio::net::UnixStream>,
    }
    impl Peer {
        pub async fn connect(endpoint: &str, end: tokio::time::Instant) -> io::Result<Self> {
            let stream =
                tokio::time::timeout_at(end, tokio::net::UnixStream::connect(endpoint)).await??;
            if stream.peer_cred()?.uid() != unsafe { libc::geteuid() } {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(Self {
                stream: Some(stream),
            })
        }
        pub fn begin_retirement(&mut self) {
            self.stream = None;
        }
        pub fn poll_retired(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.stream.is_none() {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }
    }
    impl AsyncRead for Peer {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            match self.stream.as_mut() {
                Some(stream) => Pin::new(stream).poll_read(cx, buf),
                None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
            }
        }
    }
    impl AsyncWrite for Peer {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            match self.stream.as_mut() {
                Some(stream) => Pin::new(stream).poll_write(cx, bytes),
                None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
            }
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.stream.as_mut() {
                Some(stream) => Pin::new(stream).poll_flush(cx),
                None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
            }
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.stream.as_mut() {
                Some(stream) => Pin::new(stream).poll_shutdown(cx),
                None => Poll::Ready(Ok(())),
            }
        }
    }
}

#[cfg(windows)]
mod endpoint {
    use super::*;
    use crate::windows_io::Pipe;
    use std::{
        os::windows::io::AsRawHandle,
        path::Path,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll},
    };
    use tokio::io::ReadBuf;
    pub struct Listener {
        name: String,
        waiting: Option<Pipe>,
        charges: Arc<AtomicUsize>,
        retiring: bool,
    }
    impl Listener {
        pub fn bind(incarnation: &str, _root: Option<&Path>) -> io::Result<Self> {
            if incarnation.len() != 32
                || !incarnation
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let random = crate::random()?;
            let suffix: String = random[..16]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let name = format!(r"\\.\pipe\sub-v3-{incarnation}-{suffix}-data");
            let waiting = Self::create(&name, true)?;
            Ok(Self {
                name,
                waiting: Some(waiting),
                charges: Arc::new(AtomicUsize::new(1)),
                retiring: false,
            })
        }
        fn create(name: &str, first: bool) -> io::Result<Pipe> {
            Pipe::new(Pipe::server_file(name, true, true, first, 3)?, true, false)
        }
        pub fn endpoint(&self) -> &str {
            &self.name
        }
        pub fn bind_independent(path: &Path, incarnation: &str) -> io::Result<Self> {
            Self::bind(incarnation, Some(path))
        }
        pub fn charged_instances(&self) -> usize {
            self.charges.load(Ordering::Acquire)
        }
        pub fn begin_retirement(&mut self) {
            self.retiring = true;
            if let Some(pipe) = &mut self.waiting {
                pipe.begin_retirement();
            }
        }
        pub fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if !self.retiring {
                return Poll::Pending;
            }
            if let Some(pipe) = &mut self.waiting {
                match pipe.poll_retired(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(result) => result?,
                }
                self.waiting = None;
                self.charges.fetch_sub(1, Ordering::AcqRel);
            }
            Poll::Ready(Ok(()))
        }
        pub fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Peer>> {
            if self.retiring {
                return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
            }
            if self.waiting.is_none() {
                if self
                    .charges
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                        (n < 3).then_some(n + 1)
                    })
                    .is_err()
                {
                    return Poll::Ready(Err(io::ErrorKind::WouldBlock.into()));
                }
                match Self::create(&self.name, false) {
                    Ok(pipe) => self.waiting = Some(pipe),
                    Err(error) => {
                        self.charges.fetch_sub(1, Ordering::AcqRel);
                        return Poll::Ready(Err(error));
                    }
                }
            }
            std::task::ready!(self.waiting.as_mut().unwrap().poll_connected(cx))?;
            Poll::Ready(Ok(Peer {
                stream: self.waiting.take(),
                charges: self.charges.clone(),
                released: false,
            }))
        }
    }
    // Pending accept belongs to this original listener. Abrupt destruction
    // retains its charge and the low-level outstanding operation allocation.
    impl Drop for Listener {
        fn drop(&mut self) {
            self.begin_retirement();
        }
    }
    pub struct Peer {
        stream: Option<Pipe>,
        charges: Arc<AtomicUsize>,
        released: bool,
    }
    impl Peer {
        pub async fn connect(endpoint: &str, end: tokio::time::Instant) -> io::Result<Self> {
            if !endpoint.starts_with(r"\\.\pipe\sub-v3-")
                || !endpoint.ends_with("-data")
                || endpoint.len() > 256
                || endpoint.as_bytes().contains(&0)
                || tokio::time::Instant::now() >= end
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let file = Pipe::client_file(endpoint, true, true)?;
            let mut server = 0;
            let valid = unsafe {
                windows_sys::Win32::System::Pipes::GetNamedPipeServerProcessId(
                    file.as_raw_handle(),
                    &mut server,
                )
            } != 0
                && server != 0
                && tokio::time::Instant::now() < end;
            if !valid {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(Self {
                stream: Some(Pipe::new(file, false, true)?),
                charges: Arc::new(AtomicUsize::new(1)),
                released: false,
            })
        }
        pub fn begin_retirement(&mut self) {
            if let Some(pipe) = self.stream.as_mut() {
                pipe.begin_retirement();
            }
        }
        pub fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.released {
                return Poll::Ready(Ok(()));
            }
            let Some(pipe) = self.stream.as_mut() else {
                return Poll::Pending;
            };
            match pipe.poll_retired(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(result) => {
                    result?;
                    self.stream = None;
                    self.charges.fetch_sub(1, Ordering::AcqRel);
                    self.released = true;
                    Poll::Ready(Ok(()))
                }
            }
        }
    }
    impl Drop for Peer {
        fn drop(&mut self) {
            self.begin_retirement();
        }
    }
    impl AsyncRead for Peer {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            match self.get_mut().stream.as_mut() {
                Some(pipe) => Pin::new(pipe).poll_read(cx, buffer),
                None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
            }
        }
    }
    impl AsyncWrite for Peer {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            match self.get_mut().stream.as_mut() {
                Some(pipe) => Pin::new(pipe).poll_write(cx, bytes),
                None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
            }
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.get_mut().stream.as_mut() {
                Some(pipe) => Pin::new(pipe).poll_flush(cx),
                None => Poll::Ready(Ok(())),
            }
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            this.begin_retirement();
            this.poll_retired(cx)
        }
    }
}

#[cfg(any(target_os = "linux", windows))]
pub use endpoint::{Listener, Peer};

#[cfg(target_os = "linux")]
pub fn inherited() -> io::Result<(impl AsyncRead + Unpin, impl AsyncWrite + Unpin)> {
    use std::os::fd::AsFd;
    use tokio::net::unix::pipe::{Receiver, Sender};
    Ok((
        Receiver::from_owned_fd(io::stdin().as_fd().try_clone_to_owned()?)?,
        Sender::from_owned_fd(io::stdout().as_fd().try_clone_to_owned()?)?,
    ))
}

#[cfg(windows)]
pub fn inherited() -> io::Result<(crate::windows_io::Pipe, crate::windows_io::Pipe)> {
    use std::{fs::File, os::windows::io::AsHandle};
    // Child control ends were explicitly created OVERLAPPED and were never
    // registered with the parent's completion port. Clone only these exact
    // inherited ends; standard handles are not reused by another reader.
    let input = File::from(io::stdin().as_handle().try_clone_to_owned()?);
    let output = File::from(io::stdout().as_handle().try_clone_to_owned()?);
    Ok((
        crate::windows_io::Pipe::new(input, true, true)?,
        crate::windows_io::Pipe::new(output, false, true)?,
    ))
}

#[cfg(windows)]
pub async fn private_pipe_pair(
    read: bool,
    end: tokio::time::Instant,
) -> io::Result<(crate::windows_io::Pipe, std::fs::File)> {
    use crate::windows_io::Pipe;
    use std::{fs::OpenOptions, os::windows::io::AsRawHandle};
    if tokio::time::Instant::now() >= end {
        return Err(io::ErrorKind::TimedOut.into());
    }
    let random = crate::random()?;
    let nonce = u128::from_le_bytes(random[..16].try_into().expect("nonce"));
    let name = format!(r"\\.\pipe\sub-v3-bootstrap-{nonce:032x}");
    let mut server = Pipe::new(Pipe::server_file(&name, read, !read, true, 1)?, true, false)?;
    let result = async {
        // A workload bootstrap end is deliberately synchronous; only its
        // product owner endpoint issues asynchronous operations.
        let child = OpenOptions::new().read(!read).write(read).open(&name)?;
        tokio::time::timeout_at(end, server.connected()).await??;
        let mut peer = 0;
        if unsafe {
            windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId(
                server.as_raw_handle(),
                &mut peer,
            )
        } == 0
            || peer != std::process::id()
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(child)
    }
    .await;
    match result {
        Ok(child) => Ok((server, child)),
        Err(error) => {
            server.retire().await?;
            Err(error)
        }
    }
}

/// Windows data-only adapter. It never receives START, a reservation key,
/// launch parameters or a parent-created inherited workload handle.
#[cfg(windows)]
pub async fn data_bridge(endpoint: &str, connect_ms: u64) -> io::Result<()> {
    if !(1..=10_000).contains(&connect_ms) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(connect_ms);
    let mut pipe = Peer::connect(endpoint, deadline).await?;
    let (mut input, mut output) = inherited()?;
    let result = {
        let (mut native_read, mut native_write) = tokio::io::split(&mut pipe);
        let mut upstream = std::pin::pin!(tokio::io::copy(&mut input, &mut native_write));
        let mut downstream = std::pin::pin!(tokio::io::copy(&mut native_read, &mut output));
        std::future::poll_fn(|cx| {
            use std::{future::Future, task::Poll};
            if let Poll::Ready(result) = upstream.as_mut().poll(cx) {
                return Poll::Ready(
                    result
                        .map(|_| ())
                        .map_err(|e| io::Error::new(e.kind(), format!("data to owner: {e}"))),
                );
            }
            if let Poll::Ready(result) = downstream.as_mut().poll(cx) {
                return Poll::Ready(
                    result
                        .map(|_| ())
                        .map_err(|e| io::Error::new(e.kind(), format!("data to client: {e}"))),
                );
            }
            Poll::Pending
        })
        .await
    };
    input.begin_retirement();
    output.begin_retirement();
    pipe.begin_retirement();
    // No bridge exit receipt precedes actual completion of original I/O. A
    // stalled cancellation retains this exact finite charged process.
    std::future::poll_fn(|cx| {
        use std::task::Poll;
        let mut pending = false;
        for result in [
            input.poll_retired(cx),
            output.poll_retired(cx),
            pipe.poll_retired(cx),
        ] {
            match result {
                Poll::Pending => pending = true,
                Poll::Ready(result) => result?,
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(io::Result::Ok(()))
        }
    })
    .await?;
    result
}
