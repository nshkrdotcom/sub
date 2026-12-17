//! Local-only byte streams. No network listener or process ownership.
use std::{
    io::{self, Read, Write},
    path::Path,
    time::Duration,
};
pub trait Connection: Read + Write + Send {
    fn read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()>;
    fn write_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()>;
}
pub type Stream = Box<dyn Connection>;
pub fn endpoint(dir: &Path, session: &str, incarnation: &str) -> String {
    backend::endpoint(dir, session, incarnation)
}
pub fn connect(endpoint: &str) -> io::Result<Stream> {
    connect_for(endpoint, Duration::from_secs(5))
}
pub fn connect_for(endpoint: &str, timeout: Duration) -> io::Result<Stream> {
    backend::connect(endpoint, timeout)
}
pub struct Listener(backend::Listener);
impl Listener {
    pub fn bind(endpoint: &str) -> io::Result<Self> {
        Ok(Self(backend::Listener::bind(endpoint)?))
    }
    pub fn accept(&mut self) -> io::Result<Stream> {
        self.0.accept()
    }
}
#[cfg(target_os = "linux")]
mod backend {
    use super::*;
    use rustix::{
        event::{PollFd, PollFlags, Timespec, poll},
        io::Errno,
        net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, socket_with, sockopt},
        process::geteuid,
    };
    use std::{
        fs,
        os::unix::{
            fs::{FileTypeExt, MetadataExt, PermissionsExt},
            net::{UnixListener, UnixStream},
        },
    };
    pub fn endpoint(dir: &Path, session: &str, incarnation: &str) -> String {
        let name =
            sub_protocol::digest(format!("{}:{session}:{incarnation}", dir.display()).as_bytes());
        dir.join(format!("{}.sock", &name[..24]))
            .to_string_lossy()
            .into_owned()
    }
    fn peer(s: &UnixStream) -> io::Result<()> {
        if sockopt::socket_peercred(s)?.uid != geteuid() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer owner mismatch",
            ));
        }
        s.set_write_timeout(Some(Duration::from_secs(5)))?;
        Ok(())
    }
    impl Connection for UnixStream {
        fn read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
            self.set_read_timeout(timeout)
        }
        fn write_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
            self.set_write_timeout(timeout)
        }
    }
    pub fn connect(e: &str, timeout: Duration) -> io::Result<Stream> {
        Ok(Box::new(connect_stream(e, timeout)?))
    }
    pub(super) fn connect_stream(e: &str, timeout: Duration) -> io::Result<UnixStream> {
        // The Linux filesystem socket address must fit with its NUL terminator.
        // Do not admit unnamed, abstract, or unterminated addresses.
        if e.is_empty() || e.as_bytes().contains(&0) || e.len() >= 108 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let addr = SocketAddrUnix::new(e)?;
        let s = UnixStream::from(socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
            None,
        )?);
        if let Err(error) = rustix::net::connect(&s, &addr) {
            // AF_UNIX returns EAGAIN for a full listen backlog; do not wait
            // indefinitely for admission to a saturated endpoint.
            if error != Errno::INPROGRESS {
                return Err(error.into());
            }
            let start = std::time::Instant::now();
            loop {
                let wait = timeout
                    .checked_sub(start.elapsed())
                    .ok_or(io::ErrorKind::TimedOut)?;
                let wait = Timespec::try_from(wait.min(Duration::from_millis(i32::MAX as u64)))
                    .map_err(|_| io::ErrorKind::InvalidInput)?;
                match poll(&mut [PollFd::new(&s, PollFlags::OUT)], Some(&wait)) {
                    Ok(0) => return Err(io::ErrorKind::TimedOut.into()),
                    Ok(_) => {
                        if let Some(error) = s.take_error()? {
                            return Err(error);
                        }
                        break;
                    }
                    Err(Errno::INTR) => continue,
                    Err(error) => return Err(error.into()),
                }
            }
        }
        s.set_nonblocking(false)?;
        peer(&s)?;
        Ok(s)
    }
    pub struct Listener {
        inner: UnixListener,
        path: String,
        identity: (u64, u64),
    }
    impl Listener {
        pub fn bind(e: &str) -> io::Result<Self> {
            let inner = UnixListener::bind(e)?;
            let m = fs::symlink_metadata(e)?;
            if !m.file_type().is_socket() || m.uid() != geteuid().as_raw() {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let listener = Self {
                inner,
                path: e.into(),
                identity: (m.dev(), m.ino()),
            };
            fs::set_permissions(e, fs::Permissions::from_mode(0o600))?;
            Ok(listener)
        }
        pub fn accept(&mut self) -> io::Result<Stream> {
            loop {
                let (s, _) = self.inner.accept()?;
                match peer(&s) {
                    Ok(()) => return Ok(Box::new(s)),
                    Err(e) if e.kind() == io::ErrorKind::PermissionDenied => continue,
                    Err(e) => return Err(e),
                }
            }
        }
    }
    impl Drop for Listener {
        fn drop(&mut self) {
            if fs::symlink_metadata(&self.path)
                .is_ok_and(|m| m.file_type().is_socket() && (m.dev(), m.ino()) == self.identity)
            {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}
#[cfg(windows)]
mod backend {
    use super::*;
    use std::{
        fs::File,
        os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::{
        Foundation::*,
        Storage::FileSystem::*,
        System::{IO::*, Pipes::*, Threading::*},
    };
    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(Some(0)).collect()
    }
    pub fn endpoint(dir: &Path, session: &str, incarnation: &str) -> String {
        format!(
            r"\\.\pipe\sub-{}",
            sub_protocol::digest(format!("{}:{session}:{incarnation}", dir.display()).as_bytes())
        )
    }
    fn file(h: HANDLE) -> io::Result<File> {
        if h == INVALID_HANDLE_VALUE || h.is_null() {
            Err(io::Error::last_os_error())
        } else {
            Ok(unsafe { File::from_raw_handle(h) })
        }
    }
    fn peer(pipe: &File, server: bool) -> io::Result<()> {
        let denied = || {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "pipe peer identity unavailable or mismatched",
            )
        };
        let pid = || -> io::Result<u32> {
            let mut p = 0;
            let ok = unsafe {
                if server {
                    GetNamedPipeClientProcessId(pipe.as_raw_handle(), &mut p)
                } else {
                    GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut p)
                }
            };
            if ok == 0 || p == 0 {
                Err(denied())
            } else {
                Ok(p)
            }
        };
        let original = pid()?;
        let h =
            unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, original) };
        if h.is_null() {
            return Err(denied());
        }
        let process = unsafe { OwnedHandle::from_raw_handle(h) };
        if !sub_platform::windows_security::same_user(&process).map_err(|_| denied())?
            || pid()? != original
            || unsafe { WaitForSingleObject(process.as_raw_handle(), 0) } != WAIT_TIMEOUT
        {
            return Err(denied());
        }
        Ok(())
    }
    fn event() -> io::Result<OwnedHandle> {
        let h = unsafe { CreateEventW(null(), 1, 0, null()) };
        if h.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { OwnedHandle::from_raw_handle(h) })
    }

    // Each operation has its own manual-reset event and stays on this thread
    // until completion. In particular, CancelIoEx is not itself completion:
    // the subsequent wait is essential before releasing the stack/buffer.
    fn operation(
        pipe: &File,
        timeout: Option<Duration>,
        begin: impl FnOnce(HANDLE, *mut OVERLAPPED, *mut u32) -> i32,
    ) -> io::Result<usize> {
        let event = event()?;
        let h = pipe.as_raw_handle();
        let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
        ov.hEvent = event.as_raw_handle();
        let mut n = 0;
        if begin(h, &mut ov, &mut n) != 0 {
            return Ok(n as usize);
        }
        let error = unsafe { GetLastError() };
        if error != ERROR_IO_PENDING {
            return Err(io::Error::from_raw_os_error(error as i32));
        }
        let ms = timeout.map_or(INFINITE, |d| {
            d.as_millis().clamp(1, u128::from(INFINITE - 1)) as u32
        });
        let result = unsafe { WaitForSingleObject(event.as_raw_handle(), ms) };
        if result == WAIT_OBJECT_0 {
            if unsafe { GetOverlappedResult(h, &ov, &mut n, 0) } != 0 {
                return Ok(n as usize);
            }
            return Err(io::Error::last_os_error());
        }
        let wait_error = io::Error::last_os_error();
        unsafe {
            CancelIoEx(h, &ov);
            // Completion may win the cancellation race. Report actual bytes
            // in that case, rather than allowing the caller to duplicate I/O.
            if GetOverlappedResult(h, &ov, &mut n, 1) != 0 {
                return Ok(n as usize);
            }
        }
        if result == WAIT_TIMEOUT {
            Err(io::ErrorKind::TimedOut.into())
        } else {
            Err(wait_error)
        }
    }

    struct PipeStream {
        file: File,
        read: Option<Duration>,
        write: Option<Duration>,
    }
    impl PipeStream {
        fn new(file: File) -> Self {
            Self {
                file,
                read: None,
                write: Some(Duration::from_secs(5)),
            }
        }
    }
    impl Connection for PipeStream {
        fn read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
            self.read = timeout;
            Ok(())
        }
        fn write_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
            self.write = timeout;
            Ok(())
        }
    }
    impl Read for PipeStream {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            if b.is_empty() {
                return Ok(0);
            }
            let len = b.len().min(u32::MAX as usize) as u32;
            match operation(&self.file, self.read, |h, ov, n| unsafe {
                ReadFile(h, b.as_mut_ptr(), len, n, ov)
            }) {
                Err(e) if matches!(e.raw_os_error(), Some(n) if n == ERROR_BROKEN_PIPE as i32 || n == ERROR_NO_DATA as i32 || n == ERROR_PIPE_NOT_CONNECTED as i32) => {
                    Ok(0)
                }
                result => result,
            }
        }
    }
    impl Write for PipeStream {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            if b.is_empty() {
                return Ok(0);
            }
            let len = b.len().min(u32::MAX as usize) as u32;
            operation(&self.file, self.write, |h, ov, n| unsafe {
                WriteFile(h, b.as_ptr(), len, n, ov)
            })
        }
        fn flush(&mut self) -> io::Result<()> {
            // Completed writes are already in the pipe. FlushFileBuffers
            // would wait indefinitely for a non-reading peer.
            Ok(())
        }
    }
    pub fn connect(e: &str, timeout: Duration) -> io::Result<Stream> {
        if !e.starts_with(r"\\.\pipe\sub-") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid endpoint",
            ));
        }
        let e = wide(e);
        let ms = timeout.as_millis().clamp(1, u128::from(INFINITE - 1)) as u32;
        if unsafe { WaitNamedPipeW(e.as_ptr(), ms) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let f = file(unsafe {
            CreateFileW(
                e.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                0,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_OVERLAPPED,
                null_mut(),
            )
        })?;
        peer(&f, false)?;
        Ok(Box::new(PipeStream::new(f)))
    }
    pub struct Listener {
        path: Vec<u16>,
        pending: Option<File>,
    }
    impl Listener {
        fn instance(p: &[u16], first: bool) -> io::Result<File> {
            let d = sub_platform::windows_security::private_descriptor(false)?;
            let sa = d.attributes();
            file(unsafe {
                CreateNamedPipeW(
                    p.as_ptr(),
                    PIPE_ACCESS_DUPLEX
                        | FILE_FLAG_OVERLAPPED
                        | if first {
                            FILE_FLAG_FIRST_PIPE_INSTANCE
                        } else {
                            0
                        },
                    PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                    5, // Four connections plus one pending listener.
                    262144,
                    262144,
                    5000,
                    &sa,
                )
            })
        }
        pub fn bind(e: &str) -> io::Result<Self> {
            let path = wide(e);
            let pending = Some(Self::instance(&path, true)?);
            Ok(Self { path, pending })
        }
        pub fn accept(&mut self) -> io::Result<Stream> {
            loop {
                let f = match self.pending.take() {
                    Some(f) => f,
                    None => Self::instance(&self.path, false)?,
                };
                if let Err(e) = operation(&f, None, |h, ov, _| unsafe { ConnectNamedPipe(h, ov) }) {
                    match e.raw_os_error() {
                        Some(n) if n == ERROR_PIPE_CONNECTED as i32 => {}
                        Some(n) if n == ERROR_NO_DATA as i32 || n == ERROR_BROKEN_PIPE as i32 => {
                            continue;
                        }
                        _ => return Err(e),
                    }
                }
                match peer(&f, true) {
                    Ok(()) => return Ok(Box::new(PipeStream::new(f))),
                    Err(e) if e.kind() == io::ErrorKind::PermissionDenied => continue,
                    Err(e) => return Err(e),
                }
            }
        }
    }
}
#[cfg(not(any(target_os = "linux", windows)))]
mod backend {
    use super::*;
    fn err() -> io::Error {
        io::Error::new(io::ErrorKind::Unsupported, "unsupported_platform")
    }
    pub fn endpoint(_: &Path, _: &str, _: &str) -> String {
        String::new()
    }
    pub fn connect(_: &str, _: Duration) -> io::Result<Stream> {
        Err(err())
    }
    pub struct Listener;
    impl Listener {
        pub fn bind(_: &str) -> io::Result<Self> {
            Err(err())
        }
        pub fn accept(&mut self) -> io::Result<Stream> {
            Err(err())
        }
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;
    use std::{fs, path::PathBuf, sync::mpsc, thread};

    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "sub-ipc-{}",
                &sub_protocol::digest(&sub_protocol::random::<32>())[..16]
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn timed_out(e: &io::Error) -> bool {
        matches!(
            e.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        )
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn dropping_a_listener_does_not_unlink_a_replacement_record() {
        let temp = Temp::new();
        let addr = endpoint(&temp.0, "replacement", "listener");
        let listener = Listener::bind(&addr).unwrap();
        fs::remove_file(&addr).unwrap();
        fs::write(&addr, b"preserve").unwrap();
        drop(listener);
        assert_eq!(fs::read(&addr).unwrap(), b"preserve");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_connect_rejects_invalid_paths_and_preserves_native_errors() {
        use rustix::io::Errno;
        let temp = Temp::new();
        let missing = endpoint(&temp.0, "missing", "socket");
        let long = "x".repeat(108);
        for path in ["", "a\0b", long.as_str()] {
            let error = connect_for(path, Duration::from_millis(100)).err().unwrap();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
        let error = connect_for(&missing, Duration::from_millis(100))
            .err()
            .unwrap();
        assert_eq!(error.raw_os_error(), Some(Errno::NOENT.raw_os_error()));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_socket_keeps_private_flags_and_peer_identity() {
        use rustix::{
            fs::{OFlags, fcntl_getfl},
            io::{FdFlags, fcntl_getfd},
            net::sockopt::socket_peercred,
            process::geteuid,
        };
        use std::os::unix::{fs::PermissionsExt, net::UnixStream};
        let temp = Temp::new();
        let addr = endpoint(&temp.0, "flags", "socket");
        let mut listener = Listener::bind(&addr).unwrap();
        assert_eq!(
            fs::metadata(&addr).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let mut client = backend::connect_stream(&addr, Duration::from_secs(1)).unwrap();
        assert!(fcntl_getfd(&client).unwrap().contains(FdFlags::CLOEXEC));
        assert!(!fcntl_getfl(&client).unwrap().contains(OFlags::NONBLOCK));
        assert_eq!(socket_peercred(&client).unwrap().uid, geteuid());
        assert_eq!(
            UnixStream::write_timeout(&client).unwrap(),
            Some(Duration::from_secs(5))
        );
        let mut server = listener.accept().unwrap();
        server.read_timeout(Some(Duration::from_secs(1))).unwrap();
        client.write_all(b"owned").unwrap();
        let mut received = [0; 5];
        server.read_exact(&mut received).unwrap();
        assert_eq!(&received, b"owned");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_saturated_listener_rejects_connect_without_waiting_for_accept() {
        use rustix::{
            io::Errno,
            net::{self, AddressFamily, SocketAddrUnix, SocketFlags, SocketType},
        };
        let temp = Temp::new();
        let addr = endpoint(&temp.0, "backlog", "socket");
        let listener = net::socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC,
            None,
        )
        .unwrap();
        net::bind(&listener, &SocketAddrUnix::new(addr.as_str()).unwrap()).unwrap();
        // Linux permits backlog + 1 pending connections. Never accept here.
        net::listen(&listener, 0).unwrap();
        // A watchdog owns the listener so a regression to blocking connect
        // fails the assertion instead of hanging the native test indefinitely.
        let (release, done) = mpsc::sync_channel::<()>(1);
        let owner = thread::spawn(move || {
            let _listener = listener;
            let _ = done.recv_timeout(Duration::from_secs(5));
        });
        let _pending = connect_for(&addr, Duration::from_millis(100)).unwrap();
        let start = std::time::Instant::now();
        let outcome = connect_for(&addr, Duration::from_millis(100));
        let elapsed = start.elapsed();
        let _ = release.send(());
        owner.join().unwrap();
        assert_eq!(
            outcome.err().unwrap().raw_os_error(),
            Some(Errno::AGAIN.raw_os_error())
        );
        assert!(elapsed < Duration::from_secs(2));
    }

    #[test]
    fn timed_out_read_leaves_no_pending_io_and_stream_can_be_reused() {
        let temp = Temp::new();
        let addr = endpoint(&temp.0, "read", "timeout");
        let mut listener = Listener::bind(&addr).unwrap();
        let (ready, wait) = mpsc::sync_channel(1);
        let server = thread::spawn(move || {
            let mut stream = listener.accept().unwrap();
            let mut bytes = [0; 5];
            stream
                .read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            assert!(timed_out(&stream.read(&mut bytes).unwrap_err()));
            ready.send(()).unwrap();
            stream.read_timeout(Some(Duration::from_secs(5))).unwrap();
            stream.read_exact(&mut bytes).unwrap();
            assert_eq!(&bytes, b"hello");
            stream.write_all(b"world").unwrap();
            // Do not close the server handle until the client has consumed
            // the reply, so the assertion covers I/O, not teardown semantics.
            stream.read_exact(&mut bytes[..1]).unwrap();
            assert_eq!(bytes[0], 1);
        });
        let mut client = connect(&addr).unwrap();
        client.read_timeout(Some(Duration::from_secs(5))).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        client.write_all(b"he").unwrap();
        client.write_all(b"llo").unwrap();
        let mut response = [0; 5];
        client.read_exact(&mut response).unwrap();
        assert_eq!(&response, b"world");
        client.write_all(&[1]).unwrap();
        server.join().unwrap();
    }

    #[test]
    fn non_reading_peer_cannot_block_a_write_forever() {
        let temp = Temp::new();
        let addr = endpoint(&temp.0, "write", "timeout");
        let mut listener = Listener::bind(&addr).unwrap();
        let (ready, wait) = mpsc::sync_channel(1);
        let (release, done) = mpsc::sync_channel(1);
        let server = thread::spawn(move || {
            let _stream = listener.accept().unwrap();
            ready.send(()).unwrap();
            done.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        let mut client = connect(&addr).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        client
            .write_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let block = vec![7u8; 262_144];
        let result = (0..64).find_map(|_| client.write_all(&block).err());
        release.send(()).unwrap();
        server.join().unwrap();
        assert!(result.is_some_and(|e| timed_out(&e)));
    }
}
