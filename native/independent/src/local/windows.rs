//! Finite original control-pipe ownership. The session's listener and each
//! client retain issued I/O through actual cancellation completion, not Drop.
use super::*;
use std::{
    future::poll_fn,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use sub_custody::windows_io::Pipe;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{OwnedSemaphorePermit, Semaphore},
};

struct Resource {
    pipe: Pipe,
    _slot: OwnedSemaphorePermit,
}
struct Pool {
    slots: Arc<Semaphore>,
    capacity: u32,
    retired: Mutex<Vec<Resource>>,
    wake: Mutex<Option<Waker>>,
}
impl Pool {
    fn new(capacity: u32) -> Arc<Self> {
        Arc::new(Self {
            slots: Arc::new(Semaphore::new(capacity as usize)),
            capacity,
            retired: Mutex::new(Vec::with_capacity(capacity as usize)),
            wake: Mutex::new(None),
        })
    }
    fn retire(&self, mut resource: Resource) {
        resource.pipe.begin_retirement();
        match self.retired.lock() {
            Ok(mut retired) => retired.push(resource),
            // Retain the exact pipe and permit if the owning state is poisoned.
            // There is no replacement capacity and no cleanup claim.
            Err(_) => std::mem::forget(resource),
        }
        if let Ok(mut wake) = self.wake.lock()
            && let Some(wake) = wake.take()
        {
            wake.wake();
        }
    }
    fn poll_retiring(&self, cx: &mut Context<'_>) {
        if let Ok(mut wake) = self.wake.lock() {
            *wake = Some(cx.waker().clone());
        }
        if let Ok(mut retired) = self.retired.lock() {
            let mut index = 0;
            while index < retired.len() {
                if matches!(retired[index].pipe.poll_retired(cx), Poll::Ready(Ok(()))) {
                    // The original callback/handle has completed before its
                    // permit is returned. Error/timeout cannot free this row.
                    retired.swap_remove(index);
                } else {
                    index += 1;
                }
            }
        }
    }
    async fn acquire(self: &Arc<Self>) -> io::Result<OwnedSemaphorePermit> {
        let mut admission = Box::pin(self.slots.clone().acquire_owned());
        poll_fn(|cx| {
            self.poll_retiring(cx);
            admission.as_mut().poll(cx)
        })
        .await
        .map_err(io::Error::other)
    }
    async fn finished(self: &Arc<Self>) -> io::Result<()> {
        let mut all = Box::pin(self.slots.clone().acquire_many_owned(self.capacity));
        let original = poll_fn(|cx| {
            self.poll_retiring(cx);
            all.as_mut().poll(cx)
        })
        .await
        .map_err(io::Error::other)?;
        drop(original);
        Ok(())
    }
}

pub(super) struct Peer {
    resource: Option<Resource>,
    pool: Arc<Pool>,
}
impl Drop for Peer {
    fn drop(&mut self) {
        if let Some(resource) = self.resource.take() {
            self.pool.retire(resource);
        }
    }
}
impl AsyncRead for Peer {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(
            &mut self
                .get_mut()
                .resource
                .as_mut()
                .ok_or(io::ErrorKind::NotConnected)?
                .pipe,
        )
        .poll_read(cx, out)
    }
}
impl AsyncWrite for Peer {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(
            &mut self
                .get_mut()
                .resource
                .as_mut()
                .ok_or(io::ErrorKind::NotConnected)?
                .pipe,
        )
        .poll_write(cx, bytes)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(
            &mut self
                .get_mut()
                .resource
                .as_mut()
                .ok_or(io::ErrorKind::NotConnected)?
                .pipe,
        )
        .poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(
            &mut self
                .get_mut()
                .resource
                .as_mut()
                .ok_or(io::ErrorKind::NotConnected)?
                .pipe,
        )
        .poll_shutdown(cx)
    }
}

pub(crate) struct Listener {
    pub(super) name: String,
    pub(super) dir: std::path::PathBuf,
    next: Option<Resource>,
    pool: Arc<Pool>,
}
impl Listener {
    pub(crate) fn bind(endpoint: &str, dir: &Path) -> io::Result<Self> {
        let pool = Pool::new(3);
        let slot = pool
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(io::Error::other)?;
        let next = Resource {
            pipe: pipe(endpoint, dir, true)?,
            _slot: slot,
        };
        Ok(Self {
            name: endpoint.into(),
            dir: dir.into(),
            next: Some(next),
            pool,
        })
    }
    pub(super) async fn accept(&mut self) -> io::Result<Peer> {
        loop {
            let waiting = &mut self.next.as_mut().ok_or_else(invalid)?.pipe;
            let pool = &self.pool;
            let connected = match poll_fn(|cx| {
                pool.poll_retiring(cx);
                waiting.poll_connected(cx)
            })
            .await
            {
                Ok(()) => true,
                Err(error) if matches!(error.raw_os_error(), Some(109 | 232 | 233)) => false,
                Err(error) => return Err(error),
            };
            // Replenishment is one charged OS creator. While it waits, the
            // product continues polling the existing control/stop/lease owner.
            let mut retry = Duration::from_millis(5);
            let next = loop {
                let slot = self.pool.acquire().await?;
                let name = self.name.clone();
                let dir = self.dir.clone();
                let result = tokio::task::spawn_blocking(move || {
                    pipe(&name, &dir, false).map(|pipe| Resource { pipe, _slot: slot })
                })
                .await
                .map_err(io::Error::other)?;
                match result {
                    Ok(next) => break next,
                    Err(error)
                        if error.raw_os_error()
                            == Some(windows_sys::Win32::Foundation::ERROR_PIPE_BUSY as i32) =>
                    {
                        // An externally held kernel instance is not a disposal
                        // receipt. Keep the accepted original peer and retry.
                        tokio::time::sleep(retry).await;
                        retry = (retry * 2).min(Duration::from_millis(50));
                    }
                    Err(error) => return Err(error),
                }
            };
            let old = self.next.replace(next).ok_or_else(invalid)?;
            if connected {
                return Ok(Peer {
                    resource: Some(old),
                    pool: self.pool.clone(),
                });
            }
            self.pool.retire(old);
        }
    }
    pub(crate) fn begin_retirement(&mut self) {
        if let Some(waiting) = self.next.take() {
            self.pool.retire(waiting);
        }
    }
    pub(crate) async fn retire(&mut self) -> io::Result<()> {
        self.begin_retirement();
        self.pool.finished().await
    }
}
impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(waiting) = self.next.take() {
            self.pool.retire(waiting);
        }
        // Normal finalization called retire(). An unexpected dropped owner cannot
        // silently turn its old callback storage or permits into fresh capacity.
        if self.pool.slots.available_permits() != self.pool.capacity as usize {
            std::mem::forget(self.pool.clone());
        }
    }
}

pub(super) async fn client<G: Send + 'static>(endpoint: &str, guard: G) -> io::Result<Peer> {
    let pool = Pool::new(1);
    let slot = pool.acquire().await?;
    let endpoint = endpoint.to_owned();
    let (resource, guard) = tokio::task::spawn_blocking(move || {
        let handle = Pipe::client_file(&endpoint, true, true)?;
        let pipe = Pipe::new(handle, false, true)?;
        Ok::<_, io::Error>((Resource { pipe, _slot: slot }, guard))
    })
    .await
    .map_err(io::Error::other)??;
    let retiring = pool.clone();
    // Exactly one disposal worker per charged original client, including
    // handshake failure/timeout. Agent passes its original route/job guard.
    tokio::spawn(async move {
        let _guard = guard;
        if retiring.finished().await.is_err() {
            std::future::pending::<()>().await;
        }
    });
    Ok(Peer {
        resource: Some(resource),
        pool,
    })
}

pub(super) fn pipe(name: &str, dir: &Path, first: bool) -> io::Result<Pipe> {
    use std::{
        fs::{File, OpenOptions},
        os::windows::{
            fs::OpenOptionsExt,
            io::{AsRawHandle, FromRawHandle},
        },
        ptr::null_mut,
    };
    use windows_sys::Win32::{
        Foundation::{INVALID_HANDLE_VALUE, LocalFree},
        Security::{
            Authorization::{GetSecurityInfo, SE_FILE_OBJECT},
            *,
        },
        Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_FIRST_PIPE_INSTANCE,
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX,
        },
        System::Pipes::{CreateNamedPipeW, PIPE_REJECT_REMOTE_CLIENTS},
    };
    crate::bootstrap::check_rendezvous_dir(dir)?;
    if !name.starts_with(r"\\.\pipe\sub-") || name.as_bytes().contains(&0) {
        return Err(invalid());
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(dir)?;
    let name: Vec<u16> = name.encode_utf16().chain([0]).collect();
    // SAFETY: descriptor and SECURITY_ATTRIBUTES remain alive through the
    // synchronous create; the returned exact handle transfers into owned I/O.
    let handle = unsafe {
        let mut sd = null_mut();
        let status = GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            null_mut(),
            null_mut(),
            &mut sd,
        );
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        let attributes = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd,
            bInheritHandle: 0,
        };
        let raw = CreateNamedPipeW(
            name.as_ptr(),
            PIPE_ACCESS_DUPLEX
                | FILE_FLAG_OVERLAPPED
                | if first {
                    FILE_FLAG_FIRST_PIPE_INSTANCE
                } else {
                    0
                },
            PIPE_REJECT_REMOTE_CLIENTS,
            3,
            65_536,
            65_536,
            0,
            &attributes,
        );
        let error = io::Error::last_os_error();
        LocalFree(sd);
        if raw == INVALID_HANDLE_VALUE {
            return Err(error);
        }
        File::from_raw_handle(raw)
    };
    Pipe::new(handle, true, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::windows::io::AsRawHandle;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[test]
    fn old_control_callback_keeps_exact_handle_and_capacity_until_actual_completion()
    -> io::Result<()> {
        let fixture =
            crate::bootstrap::tests::Fixture::new(&"11".repeat(16), &"22".repeat(32), 30_000)?;
        let mut reservation = fixture.reserve_and_claim()?;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let (mut listener, _) = reservation.listen()?;
                let client =
                    tokio::net::windows::named_pipe::ClientOptions::new().open(&listener.name)?;
                let mut original = timeout(AUTH_LIMIT, listener.accept()).await??;
                let pipe = &mut original.resource.as_mut().unwrap().pipe;
                let original_handle = pipe.as_raw_handle();
                let barrier = pipe.hold_read_completion()?;
                let mut byte = [0];
                {
                    let read = original.read_exact(&mut byte);
                    assert!(futures_util::FutureExt::now_or_never(read).is_none());
                }
                assert_eq!(original.resource.as_ref().unwrap().pipe.evidence()[0].0, 1);
                drop(original);
                barrier.entered(AUTH_LIMIT)?;
                {
                    let retired = listener.pool.retired.lock().unwrap();
                    assert_eq!(retired.len(), 1);
                    assert_eq!(retired[0].pipe.as_raw_handle(), original_handle);
                    let (entered, completed, cancelled, refused, active) =
                        retired[0].pipe.evidence()[0];
                    assert_eq!(
                        (entered, completed, cancelled, refused, active),
                        (1, 0, 1, 0, true)
                    );
                }
                // A different current peer progresses while the original callback
                // is causally held. No cancellation/timeout freed the old slot.
                let mut replacement =
                    tokio::net::windows::named_pipe::ClientOptions::new().open(&listener.name)?;
                let mut current = timeout(AUTH_LIMIT, listener.accept()).await??;
                assert_eq!(listener.pool.slots.available_permits(), 0);
                timeout(AUTH_LIMIT, current.write_all(b"p")).await??;
                timeout(AUTH_LIMIT, replacement.read_exact(&mut byte)).await??;
                assert_eq!(byte, [b'p']);
                barrier.release();
                drop(current);
                drop(replacement);
                drop(client);
                timeout(AUTH_LIMIT, listener.retire()).await??;
                assert_eq!(listener.pool.slots.available_permits(), 3);
                assert!(!barrier.failed());
                Ok(())
            })
    }
}
