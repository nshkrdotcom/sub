//! Low-level protected local carriers. No launch policy or managed retention.
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};

#[cfg(target_os = "linux")]
mod endpoint {
    use super::*;
    use std::{ffi::CString, os::fd::{AsRawFd, FromRawFd, OwnedFd}, path::Path,
        pin::Pin, task::{Context, Poll}};
    use tokio::io::ReadBuf;

    fn cstring(text: &[u8]) -> io::Result<CString> {
        CString::new(text).map_err(|_| io::ErrorKind::InvalidInput.into())
    }
    fn stat_at(fd: i32, name: &CString) -> io::Result<libc::stat> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        if unsafe { libc::fstatat(fd, name.as_ptr(), stat.as_mut_ptr(), libc::AT_SYMLINK_NOFOLLOW) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { stat.assume_init() })
    }
    fn same(a: &libc::stat, b: &libc::stat) -> bool { a.st_dev == b.st_dev && a.st_ino == b.st_ino }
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
        pub fn bind(incarnation: &str, configured: Option<&Path>) -> io::Result<Self> {
            if incarnation.len() != 32 || !incarnation.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let root_path = configured.unwrap_or(Path::new("/tmp"));
            if !root_path.is_absolute() { return Err(io::ErrorKind::InvalidInput.into()); }
            use std::os::unix::ffi::OsStrExt;
            let root_name = cstring(root_path.as_os_str().as_bytes())?;
            let raw = unsafe { libc::open(root_name.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
            if raw < 0 { return Err(io::Error::last_os_error()); }
            let root = unsafe { OwnedFd::from_raw_fd(raw) };
            let root_stat = stat_at(root.as_raw_fd(), &cstring(b".")?)?;
            let uid = unsafe { libc::geteuid() };
            let protected_user = root_stat.st_uid == uid && root_stat.st_mode & 0o022 == 0;
            let sticky_system = root_stat.st_uid == 0 && root_stat.st_mode & libc::S_ISVTX != 0;
            if !protected_user && !sticky_system { return Err(io::ErrorKind::PermissionDenied.into()); }
            let random = crate::random()?;
            let suffix: String = random[..16].iter().map(|byte| format!("{byte:02x}")).collect();
            let name_text = format!("sub-v3-{incarnation}-{suffix}");
            let endpoint_path = root_path.join(&name_text).join("data");
            let endpoint = endpoint_path.to_str().ok_or(io::ErrorKind::InvalidInput)?.to_owned();
            // Linux sockaddr_un includes a trailing NUL. Validate the offered
            // pathname before reserving the directory or creating a workload.
            if endpoint.as_bytes().len() > 107 { return Err(io::ErrorKind::InvalidInput.into()); }
            let name = cstring(name_text.as_bytes())?;
            if unsafe { libc::mkdirat(root.as_raw_fd(), name.as_ptr(), 0o700) } != 0 { return Err(io::Error::last_os_error()); }
            let opened = unsafe { libc::openat(root.as_raw_fd(), name.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
            if opened < 0 {
                let error = io::Error::last_os_error();
                unsafe { libc::unlinkat(root.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR); }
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
                    unsafe { libc::unlinkat(root.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR); }
                    return Err(error);
                }
            };
            let data = cstring(b"data")?;
            if unsafe { libc::fchmodat(directory.as_raw_fd(), data.as_ptr(), 0o600, 0) } != 0 {
                let error = io::Error::last_os_error();
                drop(listener);
                unsafe { libc::unlinkat(directory.as_raw_fd(), data.as_ptr(), 0); libc::unlinkat(root.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR); }
                return Err(error);
            }
            let socket_stat = stat_at(directory.as_raw_fd(), &data)?;
            if socket_stat.st_mode & libc::S_IFMT != libc::S_IFSOCK || socket_stat.st_uid != uid || socket_stat.st_mode & 0o777 != 0o600 {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(Self { listener: Some(listener), root, directory, name, directory_stat, socket_stat, endpoint, remove_directory: true })
        }
        pub fn bind_independent(path: &Path, _incarnation: &str) -> io::Result<Self> {
            use std::os::unix::ffi::OsStrExt;
            if !path.is_absolute() { return Err(io::ErrorKind::InvalidInput.into()); }
            let endpoint = path.join("data").to_str().ok_or(io::ErrorKind::InvalidInput)?.to_owned();
            if endpoint.len() > 107 { return Err(io::ErrorKind::InvalidInput.into()); }
            let text = cstring(path.as_os_str().as_bytes())?;
            let raw = unsafe { libc::open(text.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
            if raw < 0 { return Err(io::Error::last_os_error()); }
            let directory = unsafe { OwnedFd::from_raw_fd(raw) };
            let name = cstring(b".")?;
            let directory_stat = stat_at(directory.as_raw_fd(), &name)?;
            if directory_stat.st_uid != unsafe { libc::geteuid() } || directory_stat.st_mode & 0o777 != 0o700 {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let root = directory.try_clone()?;
            let data = cstring(b"data")?;
            // Existing data belongs to its original installation/obligation.
            // Never unlink it just to make the replacement bind succeed.
            match stat_at(directory.as_raw_fd(), &data) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {},
                _ => return Err(io::ErrorKind::AlreadyExists.into()),
            }
            let listener = tokio::net::UnixListener::bind(format!("/proc/self/fd/{}/data", directory.as_raw_fd()))?;
            if unsafe { libc::fchmodat(directory.as_raw_fd(), data.as_ptr(), 0o600, 0) } != 0 {
                let error = io::Error::last_os_error(); drop(listener);
                unsafe { libc::unlinkat(directory.as_raw_fd(), data.as_ptr(), 0); }
                return Err(error);
            }
            let socket_stat = stat_at(directory.as_raw_fd(), &data)?;
            Ok(Self { listener: Some(listener), root, directory, name, directory_stat, socket_stat, endpoint, remove_directory: false })
        }
        pub fn endpoint(&self) -> &str { &self.endpoint }
        pub async fn accept(&mut self) -> io::Result<Peer> {
            let (stream, _) = self.listener.as_ref().ok_or(io::ErrorKind::NotConnected)?.accept().await?;
            if stream.peer_cred()?.uid() != unsafe { libc::geteuid() } { return Err(io::ErrorKind::PermissionDenied.into()); }
            Ok(Peer { stream: Some(stream) })
        }
    }
    impl Drop for Listener {
        fn drop(&mut self) {
            self.listener = None;
            if let Ok(data) = cstring(b"data") {
                if stat_at(self.directory.as_raw_fd(), &data).is_ok_and(|now| same(&now, &self.socket_stat)) {
                    unsafe { libc::unlinkat(self.directory.as_raw_fd(), data.as_ptr(), 0); }
                }
            }
            if self.remove_directory && stat_at(self.root.as_raw_fd(), &self.name).is_ok_and(|now| same(&now, &self.directory_stat)) {
                unsafe { libc::unlinkat(self.root.as_raw_fd(), self.name.as_ptr(), libc::AT_REMOVEDIR); }
            }
        }
    }
    pub struct Peer { stream: Option<tokio::net::UnixStream> }
    impl Peer {
        pub fn begin_retirement(&mut self) { self.stream = None; }
        pub fn poll_retired(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.stream.is_none() { Poll::Ready(Ok(())) } else { Poll::Pending }
        }
    }
    impl AsyncRead for Peer {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            match self.stream.as_mut() { Some(stream) => Pin::new(stream).poll_read(cx, buf), None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())) }
        }
    }
    impl AsyncWrite for Peer {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
            match self.stream.as_mut() { Some(stream) => Pin::new(stream).poll_write(cx, bytes), None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())) }
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.stream.as_mut() { Some(stream) => Pin::new(stream).poll_flush(cx), None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())) }
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.stream.as_mut() { Some(stream) => Pin::new(stream).poll_shutdown(cx), None => Poll::Ready(Ok(())) }
        }
    }
}

#[cfg(windows)]
mod endpoint {
    use super::*;
    use std::{path::Path, pin::Pin, sync::{Arc, atomic::{AtomicUsize, Ordering}}, task::{Context, Poll}, os::windows::io::AsRawHandle};
    use tokio::{io::ReadBuf, net::windows::named_pipe::{NamedPipeServer, ServerOptions}};
    pub struct Listener { name: String, waiting: Option<NamedPipeServer>, charges: Arc<AtomicUsize> }
    impl Listener {
        pub fn bind(incarnation: &str, _root: Option<&Path>) -> io::Result<Self> {
            if incarnation.len() != 32 || !incarnation.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let random = crate::random()?;
            let suffix: String = random[..16].iter().map(|byte| format!("{byte:02x}")).collect();
            let name = format!(r"\\.\pipe\sub-v3-{incarnation}-{suffix}-data");
            let waiting = Self::create(&name, true)?;
            Ok(Self { name, waiting: Some(waiting), charges: Arc::new(AtomicUsize::new(1)) })
        }
        fn create(name: &str, first: bool) -> io::Result<NamedPipeServer> {
            crate::windows_create::with_private_security(|attributes| unsafe {
                ServerOptions::new().first_pipe_instance(first).max_instances(3)
                    .access_inbound(true).access_outbound(true).reject_remote_clients(true)
                    .create_with_security_attributes_raw(name, (attributes as *mut windows_sys::Win32::Security::SECURITY_ATTRIBUTES).cast())
            })
        }
        pub fn endpoint(&self) -> &str { &self.name }
        pub fn bind_independent(path: &Path, incarnation: &str) -> io::Result<Self> { Self::bind(incarnation, Some(path)) }
        pub fn charged_instances(&self) -> usize { self.charges.load(Ordering::Acquire) }
        pub async fn accept(&mut self) -> io::Result<Peer> {
            if self.waiting.is_none() {
                if self.charges.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| (n < 3).then_some(n + 1)).is_err() {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                match Self::create(&self.name, false) {
                    Ok(server) => self.waiting = Some(server),
                    Err(error) => { self.charges.fetch_sub(1, Ordering::AcqRel); return Err(error); }
                }
            }
            self.waiting.as_ref().unwrap().connect().await?;
            Ok(Peer { stream: self.waiting.take(), charges: Arc::clone(&self.charges), retiring: false,
                read_pending: false, dirty: false, released: false })
        }
    }
    impl Drop for Listener {
        fn drop(&mut self) {
            if let Some(server) = self.waiting.take() {
                unsafe { windows_sys::Win32::System::IO::CancelIoEx(server.as_raw_handle(), std::ptr::null()); }
                let _ = server.disconnect();
                // A cancelled connect is not a physical completion receipt.
                // No future listener can reuse this generation's charge.
                drop(server);
            }
        }
    }
    pub struct Peer {
        stream: Option<NamedPipeServer>, charges: Arc<AtomicUsize>, retiring: bool,
        read_pending: bool, dirty: bool, released: bool,
    }
    impl Peer {
        pub fn begin_retirement(&mut self) {
            if self.retiring { return; }
            self.retiring = true;
            if let Some(server) = &self.stream {
                unsafe { windows_sys::Win32::System::IO::CancelIoEx(server.as_raw_handle(), std::ptr::null()); }
                let _ = server.disconnect();
            }
        }
        pub fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.released { return Poll::Ready(Ok(())); }
            if !self.retiring { return Poll::Pending; }
            if self.read_pending {
                let mut byte = [0];
                let mut buffer = ReadBuf::new(&mut byte);
                match Pin::new(self.stream.as_mut().unwrap()).poll_read(cx, &mut buffer) {
                    Poll::Ready(_) => self.read_pending = false,
                    Poll::Pending => {}
                }
            }
            if self.dirty && Pin::new(self.stream.as_mut().unwrap()).poll_flush(cx).is_ready() { self.dirty = false; }
            if self.read_pending || self.dirty { return Poll::Pending; }
            self.stream = None;
            self.charges.fetch_sub(1, Ordering::AcqRel);
            self.released = true;
            Poll::Ready(Ok(()))
        }
    }
    impl Drop for Peer {
        fn drop(&mut self) {
            self.begin_retirement();
            // Unexpected owner destruction leaves an unresolved counted
            // instance. The native generation cannot over-admit replacements.
            // Tokio/Mio retain their pending OVERLAPPED buffers until disposal.
        }
    }
    impl AsyncRead for Peer {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            if self.retiring { return Poll::Ready(Err(io::ErrorKind::NotConnected.into())); }
            let result = Pin::new(self.stream.as_mut().unwrap()).poll_read(cx, buf);
            self.read_pending = result.is_pending(); result
        }
    }
    impl AsyncWrite for Peer {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
            if self.retiring { return Poll::Ready(Err(io::ErrorKind::NotConnected.into())); }
            let result = Pin::new(self.stream.as_mut().unwrap()).poll_write(cx, bytes);
            if matches!(result, Poll::Ready(Ok(n)) if n > 0) { self.dirty = true; }
            result
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let result = Pin::new(self.stream.as_mut().unwrap()).poll_flush(cx);
            if result.is_ready() { self.dirty = false; } result
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.begin_retirement(); self.poll_retired(cx)
        }
    }
}

#[cfg(any(target_os = "linux", windows))]
pub use endpoint::{Listener, Peer};

#[cfg(target_os = "linux")]
pub fn inherited() -> io::Result<(impl AsyncRead + Unpin, impl AsyncWrite + Unpin)> {
    use std::os::fd::AsFd;
    use tokio::net::unix::pipe::{Receiver, Sender};
    Ok((Receiver::from_owned_fd(io::stdin().as_fd().try_clone_to_owned()?)?,
        Sender::from_owned_fd(io::stdout().as_fd().try_clone_to_owned()?)?))
}

#[cfg(windows)]
pub fn inherited() -> io::Result<(impl AsyncRead + Unpin, impl AsyncWrite + Unpin)> {
    use std::os::windows::io::{AsHandle, AsRawHandle, IntoRawHandle, OwnedHandle};
    use tokio::net::windows::named_pipe::{NamedPipeClient, NamedPipeServer};
    use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_PIPE, GetFileType};
    fn pipe(stream: impl AsHandle) -> io::Result<OwnedHandle> {
        let handle = stream.as_handle().try_clone_to_owned()?;
        if unsafe { GetFileType(handle.as_raw_handle()) } != FILE_TYPE_PIPE {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(handle)
    }
    let input = pipe(io::stdin())?;
    let output = pipe(io::stdout())?;
    // OTP creates an inbound overlapped server and outbound client. Ownership
    // transfers exactly once; neither original stdio descriptor is used again.
    unsafe { Ok((NamedPipeServer::from_raw_handle(input.into_raw_handle())?,
        NamedPipeClient::from_raw_handle(output.into_raw_handle())?)) }
}

#[cfg(windows)]
pub async fn private_pipe_pair(read: bool, end: tokio::time::Instant)
    -> io::Result<(tokio::net::windows::named_pipe::NamedPipeServer, std::fs::File)>
{
    use std::{fs::OpenOptions, os::windows::io::AsRawHandle};
    let random = crate::random()?;
    let nonce = u128::from_le_bytes(random[..16].try_into().expect("nonce"));
    let name = format!(r"\\.\pipe\sub-v3-bootstrap-{nonce:032x}");
    let server = crate::windows_create::with_private_security(|attributes| unsafe {
        tokio::net::windows::named_pipe::ServerOptions::new()
            .first_pipe_instance(true).max_instances(1)
            .access_inbound(read).access_outbound(!read).reject_remote_clients(true)
            .create_with_security_attributes_raw(&name, (attributes as *mut windows_sys::Win32::Security::SECURITY_ATTRIBUTES).cast())
    })?;
    let child = OpenOptions::new().read(!read).write(read).open(&name)?;
    tokio::time::timeout_at(end, server.connect()).await??;
    let mut peer = 0;
    if unsafe { windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId(
        server.as_raw_handle(), &mut peer) } == 0 { return Err(io::Error::last_os_error()); }
    if peer != std::process::id() { return Err(io::ErrorKind::PermissionDenied.into()); }
    Ok((server, child))
}

/// Windows data-only adapter. It never receives START, a reservation key,
/// launch parameters or a parent-created inherited workload handle.
#[cfg(windows)]
pub async fn data_bridge(endpoint: &str, connect_ms: u64) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use tokio::net::windows::named_pipe::ClientOptions;
    if !(1..=10_000).contains(&connect_ms) || endpoint.len() > 256
        || !endpoint.starts_with(r"\\.\pipe\sub-v3-") || !endpoint.ends_with("-data")
        || endpoint.as_bytes().contains(&0) { return Err(io::ErrorKind::InvalidInput.into()); }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(connect_ms);
    let pipe = ClientOptions::new().open(endpoint)?;
    let mut server = 0;
    if unsafe { windows_sys::Win32::System::Pipes::GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut server) } == 0 || server == 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    if tokio::time::Instant::now() >= deadline { return Err(io::ErrorKind::TimedOut.into()); }
    let (mut input, mut output) = inherited()?;
    let (mut native_read, mut native_write) = tokio::io::split(pipe);
    let mut upstream = std::pin::pin!(tokio::io::copy(&mut input, &mut native_write));
    let mut downstream = std::pin::pin!(tokio::io::copy(&mut native_read, &mut output));
    // Select without detached tasks; the opposite future and owned pipe are
    // dropped only as this same adapter process retires.
    std::future::poll_fn(|cx| {
        use std::{future::Future, task::Poll};
        if let Poll::Ready(result) = upstream.as_mut().poll(cx) { return Poll::Ready(result.map(|_| ())); }
        if let Poll::Ready(result) = downstream.as_mut().poll(cx) { return Poll::Ready(result.map(|_| ())); }
        Poll::Pending
    }).await
}
