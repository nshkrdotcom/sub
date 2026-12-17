//! Local-only byte streams. No network listener or process ownership.
use std::{
    io::{self, Read, Write},
    path::Path,
};
pub trait Connection: Read + Write + Send {}
impl<T: Read + Write + Send> Connection for T {}
pub type Stream = Box<dyn Connection>;
pub fn endpoint(dir: &Path, session: &str, incarnation: &str) -> String {
    backend::endpoint(dir, session, incarnation)
}
pub fn connect(endpoint: &str) -> io::Result<Stream> {
    backend::connect(endpoint)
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
    use std::{
        fs,
        os::unix::{
            fs::PermissionsExt,
            io::AsRawFd,
            net::{UnixListener, UnixStream},
        },
        time::Duration,
    };
    pub fn endpoint(dir: &Path, session: &str, incarnation: &str) -> String {
        let name =
            sub_protocol::digest(format!("{}:{session}:{incarnation}", dir.display()).as_bytes());
        dir.join(format!("{}.sock", &name[..24]))
            .to_string_lossy()
            .into_owned()
    }
    fn peer(s: &UnixStream) -> io::Result<()> {
        let mut cred = unsafe { std::mem::zeroed::<libc::ucred>() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t; // SAFETY: buffer is correctly sized for SO_PEERCRED.
        if unsafe {
            libc::getsockopt(
                s.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut cred as *mut libc::ucred).cast(),
                &mut len,
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        if cred.uid != unsafe { libc::geteuid() } {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer owner mismatch",
            ));
        }
        s.set_write_timeout(Some(Duration::from_secs(5)))?;
        Ok(())
    }
    pub fn connect(e: &str) -> io::Result<Stream> {
        let s = UnixStream::connect(e)?;
        peer(&s)?;
        Ok(Box::new(s))
    }
    pub struct Listener {
        inner: UnixListener,
        path: String,
    }
    impl Listener {
        pub fn bind(e: &str) -> io::Result<Self> {
            let inner = UnixListener::bind(e)?;
            fs::set_permissions(e, fs::Permissions::from_mode(0o600))?;
            Ok(Self {
                inner,
                path: e.into(),
            })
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
            let _ = fs::remove_file(&self.path);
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
        System::{Pipes::*, Threading::*},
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
    pub fn connect(e: &str) -> io::Result<Stream> {
        if !e.starts_with(r"\\.\pipe\sub-") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid endpoint",
            ));
        }
        let e = wide(e);
        if unsafe { WaitNamedPipeW(e.as_ptr(), 5000) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let f = file(unsafe {
            CreateFileW(
                e.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                0,
                null(),
                OPEN_EXISTING,
                0,
                null_mut(),
            )
        })?;
        peer(&f, false)?;
        Ok(Box::new(f))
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
                let h = f.as_raw_handle();
                if unsafe { ConnectNamedPipe(h, null_mut()) } == 0
                    && unsafe { GetLastError() } != ERROR_PIPE_CONNECTED
                {
                    let e = io::Error::last_os_error();
                    // A client may disappear before ConnectNamedPipe runs.
                    if e.raw_os_error() == Some(ERROR_NO_DATA as i32) {
                        continue;
                    }
                    return Err(e);
                }
                match peer(&f, true) {
                    Ok(()) => return Ok(Box::new(f)),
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
    pub fn connect(_: &str) -> io::Result<Stream> {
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
