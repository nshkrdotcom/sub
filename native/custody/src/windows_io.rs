//! Source-owned overlapped pipe operations. Original handle, OVERLAPPED,
//! buffer and generation stay owned through the actual Windows completion.
//! CancelIoEx accepts a request; it never establishes physical retirement.
use std::{
    cell::UnsafeCell,
    fs::{File, OpenOptions},
    io,
    os::windows::{
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, RawHandle},
    },
    pin::Pin,
    ptr::{null, null_mut},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use windows_sys::Win32::{
    Foundation::{ERROR_BROKEN_PIPE, ERROR_IO_PENDING, ERROR_PIPE_CONNECTED, INVALID_HANDLE_VALUE},
    Storage::FileSystem::{
        FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, FILE_TYPE_PIPE, GetFileType,
        PIPE_ACCESS_DUPLEX, PIPE_ACCESS_INBOUND, PIPE_ACCESS_OUTBOUND, ReadFile, WriteFile,
    },
    System::{
        IO::{CancelIoEx, OVERLAPPED},
        Pipes::{ConnectNamedPipe, CreateNamedPipeW, PIPE_REJECT_REMOTE_CLIENTS},
        Threading::{
            CancelThreadpoolIo, CloseThreadpoolIo, CreateThreadpoolIo, PTP_CALLBACK_INSTANCE,
            PTP_IO, StartThreadpoolIo, WaitForThreadpoolIoCallbacks,
        },
    },
};
const BUFFER: usize = 65_536;

#[repr(C)]
struct Operation {
    // First field: Windows returns this exact pointer to completed().
    overlapped: UnsafeCell<OVERLAPPED>,
    active: AtomicBool,
    result: AtomicU32,
    transferred: AtomicUsize,
    entered: AtomicU64,
    completed: AtomicU64,
    cancelled: AtomicU64,
    refused: AtomicU64,
    waker: Mutex<Option<Waker>>,
    buffer: UnsafeCell<Box<[u8]>>,
    #[cfg(any(test, feature = "test-probes"))]
    gate: Mutex<Option<std::sync::Arc<CompletionGate>>>,
}
// SAFETY: only the pipe's exclusive poll/start path accesses buffer/OVERLAPPED
// after Acquire observes actual completion. The stable Box stays owned while
// active. The callback touches only atomics and the bounded waker.
unsafe impl Send for Operation {}
impl Operation {
    fn new(bytes: usize) -> Box<Self> {
        Box::new(Self {
            overlapped: UnsafeCell::new(OVERLAPPED::default()),
            active: AtomicBool::new(false),
            result: AtomicU32::new(0),
            transferred: AtomicUsize::new(0),
            entered: AtomicU64::new(0),
            completed: AtomicU64::new(0),
            cancelled: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            waker: Mutex::new(None),
            buffer: UnsafeCell::new(vec![0; bytes].into_boxed_slice()),
            #[cfg(any(test, feature = "test-probes"))]
            gate: Mutex::new(None),
        })
    }
    fn prepare(&mut self, io: PTP_IO) -> io::Result<()> {
        if self.active.load(Ordering::Acquire) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        *self.overlapped.get_mut() = OVERLAPPED::default();
        self.result.store(ERROR_IO_PENDING, Ordering::Relaxed);
        self.transferred.store(0, Ordering::Relaxed);
        self.entered.fetch_add(1, Ordering::Relaxed);
        self.active.store(true, Ordering::Release);
        unsafe { StartThreadpoolIo(io) };
        Ok(())
    }
    fn refused(&self, io: PTP_IO) {
        // Only a non-pending initiating error has no queued completion.
        unsafe { CancelThreadpoolIo(io) };
        self.refused.fetch_add(1, Ordering::Relaxed);
        self.active.store(false, Ordering::Release);
    }
    fn poll(&self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        if self.active.load(Ordering::Acquire) {
            let mut waiter = self.waker.lock().unwrap_or_else(|p| p.into_inner());
            if self.active.load(Ordering::Acquire) {
                *waiter = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        let result = self.result.load(Ordering::Acquire);
        Poll::Ready(if result == 0 {
            Ok(self.transferred.load(Ordering::Acquire))
        } else {
            Err(io::Error::from_raw_os_error(result as i32))
        })
    }
    fn cancel(&self, handle: RawHandle) {
        if self.active.load(Ordering::Acquire) {
            self.cancelled.fetch_add(1, Ordering::Relaxed);
            // The original pointer remains owned even if cancellation loses.
            unsafe {
                CancelIoEx(handle, self.overlapped.get());
            }
        }
    }
}
unsafe extern "system" fn completed(
    _: PTP_CALLBACK_INSTANCE,
    _: *mut std::ffi::c_void,
    overlapped: *mut std::ffi::c_void,
    result: u32,
    transferred: usize,
    _: PTP_IO,
) {
    // SAFETY: repr(C) puts OVERLAPPED first in the original stable Box. Pipe
    // keeps that Box through callback completion/drain or retains it on Drop.
    let operation = unsafe { &*overlapped.cast::<Operation>() };
    #[cfg(any(test, feature = "test-probes"))]
    if let Some(gate) = operation
        .gate
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take()
    {
        let _ = gate.entered.try_send(());
        if gate
            .release
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .recv_timeout(std::time::Duration::from_secs(10))
            .is_err()
        {
            gate.failed.store(true, Ordering::Release);
        }
    }
    operation.result.store(result, Ordering::Relaxed);
    operation.transferred.store(transferred, Ordering::Relaxed);
    operation.completed.fetch_add(1, Ordering::Relaxed);
    // Publish completion before releasing the waiter slot. A concurrent poll
    // must either see the result or supply the waker that receives it.
    let wake = {
        let mut waiter = operation.waker.lock().unwrap_or_else(|p| p.into_inner());
        operation.active.store(false, Ordering::Release);
        waiter.take()
    };
    if let Some(wake) = wake {
        wake.wake();
    }
}
struct Inner {
    handle: File,
    completion: PTP_IO,
    read: Box<Operation>,
    write: Box<Operation>,
    connect: Box<Operation>,
    read_position: usize,
    read_length: usize,
    write_length: usize,
    write_waiting: bool,
    connect_waiting: bool,
    connected: bool,
    server: bool,
    retiring: bool,
}
impl Inner {
    fn pending(&self) -> bool {
        [&self.read, &self.write, &self.connect]
            .iter()
            .any(|op| op.active.load(Ordering::Acquire))
    }
    fn cancel(&mut self) {
        if self.retiring {
            return;
        }
        self.retiring = true;
        for op in [&self.read, &self.write, &self.connect] {
            op.cancel(self.handle.as_raw_handle());
        }
    }
}
impl Drop for Inner {
    fn drop(&mut self) {
        // All I/O is complete. Join only the bounded native callback tails
        // before their pointers and the exact handle can be deallocated.
        unsafe {
            WaitForThreadpoolIoCallbacks(self.completion, 0);
            CloseThreadpoolIo(self.completion);
        }
    }
}
#[cfg(any(test, feature = "test-probes"))]
type PipeEvidence = [(u64, u64, u64, u64, bool); 3];

pub struct Pipe {
    inner: Option<Box<Inner>>,
    #[cfg(any(test, feature = "test-probes"))]
    retired_evidence: Option<PipeEvidence>,
}
#[cfg(any(test, feature = "test-probes"))]
struct CompletionGate {
    entered: std::sync::mpsc::SyncSender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    failed: AtomicBool,
}
#[cfg(any(test, feature = "test-probes"))]
pub struct CompletionBarrier {
    entered: std::sync::mpsc::Receiver<()>,
    release: std::sync::mpsc::SyncSender<()>,
    gate: std::sync::Arc<CompletionGate>,
}
#[cfg(any(test, feature = "test-probes"))]
impl CompletionBarrier {
    pub fn entered(&self, limit: std::time::Duration) -> io::Result<()> {
        self.entered.recv_timeout(limit).map_err(io::Error::other)
    }
    pub fn release(&self) {
        let _ = self.release.try_send(());
    }
    pub fn failed(&self) -> bool {
        self.gate.failed.load(Ordering::Acquire)
    }
}
#[cfg(any(test, feature = "test-probes"))]
impl Drop for CompletionBarrier {
    fn drop(&mut self) {
        self.release();
    }
}
impl Pipe {
    #[cfg(any(test, feature = "test-probes"))]
    pub fn hold_read_completion(&mut self) -> io::Result<CompletionBarrier> {
        self.hold_completion(0)
    }
    #[cfg(any(test, feature = "test-probes"))]
    pub fn hold_write_completion(&mut self) -> io::Result<CompletionBarrier> {
        self.hold_completion(1)
    }
    #[cfg(any(test, feature = "test-probes"))]
    pub fn hold_connect_completion(&mut self) -> io::Result<CompletionBarrier> {
        self.hold_completion(2)
    }
    #[cfg(any(test, feature = "test-probes"))]
    fn hold_completion(&mut self, kind: usize) -> io::Result<CompletionBarrier> {
        let state = self.inner.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        let operation = match kind {
            0 => &state.read,
            1 => &state.write,
            2 => &state.connect,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        };
        if operation.active.load(Ordering::Acquire) || state.retiring {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut slot = operation.gate.lock().map_err(|_| io::ErrorKind::Other)?;
        if slot.is_some() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let (entered, observed) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let gate = std::sync::Arc::new(CompletionGate {
            entered,
            release: Mutex::new(released),
            failed: AtomicBool::new(false),
        });
        *slot = Some(gate.clone());
        Ok(CompletionBarrier {
            entered: observed,
            release,
            gate,
        })
    }
    pub fn new(handle: File, server: bool, connected: bool) -> io::Result<Self> {
        if unsafe { GetFileType(handle.as_raw_handle()) } != FILE_TYPE_PIPE {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let read = Operation::new(BUFFER);
        let write = Operation::new(BUFFER);
        let connect = Operation::new(0);
        let completion = unsafe {
            CreateThreadpoolIo(handle.as_raw_handle(), Some(completed), null_mut(), null())
        };
        if completion == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            #[cfg(any(test, feature = "test-probes"))]
            retired_evidence: None,
            inner: Some(Box::new(Inner {
                handle,
                completion,
                read,
                write,
                connect,
                read_position: 0,
                read_length: 0,
                write_length: 0,
                write_waiting: false,
                connect_waiting: false,
                connected,
                server,
                retiring: false,
            })),
        })
    }
    pub fn server_file(
        name: &str,
        read: bool,
        write: bool,
        first: bool,
        instances: u32,
    ) -> io::Result<File> {
        if name.as_bytes().contains(&0) || !name.starts_with(r"\\.\pipe\sub-") {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let name: Vec<u16> = name.encode_utf16().chain([0]).collect();
        let access = match (read, write) {
            (true, true) => PIPE_ACCESS_DUPLEX,
            (true, false) => PIPE_ACCESS_INBOUND,
            (false, true) => PIPE_ACCESS_OUTBOUND,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        };
        crate::windows_create::with_private_security(|attributes| unsafe {
            let raw = CreateNamedPipeW(
                name.as_ptr(),
                access
                    | FILE_FLAG_OVERLAPPED
                    | if first {
                        FILE_FLAG_FIRST_PIPE_INSTANCE
                    } else {
                        0
                    },
                PIPE_REJECT_REMOTE_CLIENTS,
                instances,
                BUFFER as u32,
                BUFFER as u32,
                0,
                attributes,
            );
            if raw == INVALID_HANDLE_VALUE {
                Err(io::Error::last_os_error())
            } else {
                Ok(File::from_raw_handle(raw))
            }
        })
    }
    pub fn client_file(name: &str, read: bool, write: bool) -> io::Result<File> {
        if name.as_bytes().contains(&0) || !name.starts_with(r"\\.\pipe\sub-") {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        OpenOptions::new()
            .read(read)
            .write(write)
            .custom_flags(FILE_FLAG_OVERLAPPED)
            .open(name)
    }
    /// One selected managed endpoint. The child receives a synchronous stdio
    /// handle; only this original parent's side owns overlapped operations.
    pub fn stdio_pair(read: bool) -> io::Result<(Self, File)> {
        let nonce: String = crate::random()?
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let name = format!(r"\\.\pipe\sub-v3-stdio-{nonce}");
        let parent = Self::server_file(&name, read, !read, true, 1)?;
        let child = OpenOptions::new().read(!read).write(read).open(&name)?;
        let mut pid = 0;
        if unsafe {
            windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId(
                parent.as_raw_handle(),
                &mut pid,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        if pid != std::process::id() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        // CreateFile connected this exact same-process client before any I/O
        // or inheritance. No blocking prefill and no kernel-owned buffer exist.
        Ok((Self::new(parent, true, true)?, child))
    }
    pub fn poll_connected(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let state = self.inner.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        if state.retiring || !state.server {
            return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
        }
        if state.connected {
            return Poll::Ready(Ok(()));
        }
        if !state.connect_waiting {
            state.connect.prepare(state.completion)?;
            let result = unsafe {
                ConnectNamedPipe(state.handle.as_raw_handle(), state.connect.overlapped.get())
            };
            if result == 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                    state.connect.refused(state.completion);
                    if error.raw_os_error() == Some(ERROR_PIPE_CONNECTED as i32) {
                        state.connected = true;
                        return Poll::Ready(Ok(()));
                    }
                    return Poll::Ready(Err(error));
                }
            }
            state.connect_waiting = true;
        }
        match state.connect.poll(cx) {
            Poll::Ready(result) => {
                state.connect_waiting = false;
                result?;
                state.connected = true;
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
    pub async fn connected(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| self.poll_connected(cx)).await
    }
    pub fn begin_retirement(&mut self) {
        if let Some(state) = self.inner.as_mut() {
            state.cancel();
        }
    }
    pub fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Some(state) = self.inner.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        if !state.retiring {
            return Poll::Pending;
        }
        let mut pending = false;
        for op in [&state.read, &state.write, &state.connect] {
            if op.active.load(Ordering::Acquire) && op.poll(cx).is_pending() {
                pending = true;
            }
        }
        if pending || state.pending() {
            return Poll::Pending;
        }
        // Each instance is single-use. Closing the last server handle
        // preserves queued bytes for the reader. DisconnectNamedPipe would
        // discard them, racing bootstrap and stdin against the child's read.
        #[cfg(any(test, feature = "test-probes"))]
        {
            self.retired_evidence = Some(self.evidence());
        }
        self.inner = None;
        Poll::Ready(Ok(()))
    }
    pub async fn retire(&mut self) -> io::Result<()> {
        self.begin_retirement();
        std::future::poll_fn(|cx| self.poll_retired(cx)).await
    }
    #[cfg(any(test, feature = "test-probes"))]
    pub fn evidence(&self) -> PipeEvidence {
        let Some(state) = self.inner.as_ref() else {
            return self.retired_evidence.expect("observed original retirement");
        };
        [&state.read, &state.write, &state.connect].map(|op| {
            (
                op.entered.load(Ordering::Acquire),
                op.completed.load(Ordering::Acquire),
                op.cancelled.load(Ordering::Acquire),
                op.refused.load(Ordering::Acquire),
                op.active.load(Ordering::Acquire),
            )
        })
    }
}
impl AsRawHandle for Pipe {
    fn as_raw_handle(&self) -> RawHandle {
        self.inner
            .as_ref()
            .expect("live owned pipe")
            .handle
            .as_raw_handle()
    }
}
impl Drop for Pipe {
    fn drop(&mut self) {
        if let Some(mut state) = self.inner.take() {
            state.cancel();
            if state.pending() {
                // Unexpected destruction retains bounded original physical
                // debt. It never frees kernel-owned pointers or makes the
                // owner's admission reusable. Normal paths await retire().
                let _ = Box::leak(state);
            }
        }
    }
}
impl Pipe {
    // Offer the completed read in place. A pending sink keeps the original
    // bytes and cursor until it reports the exact prefix it accepted.
    fn poll_drain(
        &mut self,
        cx: &mut Context<'_>,
        sink: impl FnOnce(&mut Context<'_>, &[u8]) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let state = self.inner.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        if state.retiring || !state.connected {
            return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
        }
        if state.read_position == state.read_length
            && !state.read.active.load(Ordering::Acquire)
            && state.read_length != usize::MAX
        {
            state.read.prepare(state.completion)?;
            state.read_length = usize::MAX;
            let buffer = state.read.buffer.get_mut();
            let result = unsafe {
                ReadFile(
                    state.handle.as_raw_handle(),
                    buffer.as_mut_ptr(),
                    BUFFER as u32,
                    null_mut(),
                    state.read.overlapped.get(),
                )
            };
            if result == 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                    state.read.refused(state.completion);
                    state.read_length = 0;
                    state.read_position = 0;
                    return Poll::Ready(
                        if error.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) {
                            Ok(0)
                        } else {
                            Err(error)
                        },
                    );
                }
            }
        }
        if state.read_length == usize::MAX {
            match state.read.poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => {
                    state.read_position = 0;
                    state.read_length = match result {
                        Ok(length) => length,
                        Err(error) => {
                            state.read_length = 0;
                            return Poll::Ready(
                                if error.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) {
                                    Ok(0)
                                } else {
                                    Err(error)
                                },
                            );
                        }
                    };
                }
            }
        }
        if state.read_position == state.read_length {
            return Poll::Ready(Ok(0));
        }
        let buffer = &state.read.buffer.get_mut()[state.read_position..state.read_length];
        let length = std::task::ready!(sink(cx, buffer))?;
        if length == 0 {
            return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
        }
        state.read_position += length;
        Poll::Ready(Ok(length))
    }

    pub(crate) fn poll_forward(
        &mut self,
        cx: &mut Context<'_>,
        output: &mut Pipe,
    ) -> Poll<io::Result<()>> {
        loop {
            let sent = std::task::ready!(self.poll_drain(cx, |cx, bytes| {
                Pin::new(&mut *output).poll_write(cx, bytes)
            }))?;
            if sent == 0 {
                return Poll::Ready(Ok(()));
            }
        }
    }
}
impl AsyncRead for Pipe {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if output.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        self.get_mut()
            .poll_drain(cx, |_, bytes| {
                let length = output.remaining().min(bytes.len());
                output.put_slice(&bytes[..length]);
                Poll::Ready(Ok(length))
            })
            .map_ok(|_| ())
    }
}
impl AsyncWrite for Pipe {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let state = self
            .get_mut()
            .inner
            .as_mut()
            .ok_or(io::ErrorKind::NotConnected)?;
        if state.retiring || !state.connected {
            return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
        }
        if !state.write_waiting {
            if bytes.is_empty() {
                return Poll::Ready(Ok(0));
            }
            let length = bytes.len().min(BUFFER);
            state.write.buffer.get_mut()[..length].copy_from_slice(&bytes[..length]);
            state.write.prepare(state.completion)?;
            state.write_length = length;
            state.write_waiting = true;
            let result = unsafe {
                WriteFile(
                    state.handle.as_raw_handle(),
                    state.write.buffer.get_mut().as_ptr(),
                    length as u32,
                    null_mut(),
                    state.write.overlapped.get(),
                )
            };
            if result == 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                    state.write.refused(state.completion);
                    state.write_waiting = false;
                    return Poll::Ready(Err(error));
                }
            }
        }
        // A cancelled poll may not replace bytes belonging to an issued write.
        if bytes.len() < state.write_length
            || &bytes[..state.write_length]
                != unsafe { &(&*state.write.buffer.get())[..state.write_length] }
        {
            return Poll::Ready(Err(io::ErrorKind::InvalidInput.into()));
        }
        match state.write.poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                state.write_waiting = false;
                Poll::Ready(result)
            }
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let state = self
            .get_mut()
            .inner
            .as_mut()
            .ok_or(io::ErrorKind::NotConnected)?;
        if state.write_waiting {
            match state.write.poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(result) => {
                    state.write_waiting = false;
                    Poll::Ready(result.map(|_| ()))
                }
            }
        } else {
            Poll::Ready(Ok(()))
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.begin_retirement();
        this.poll_retired(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::poll_fn,
        io::{Read, Write},
        sync::{Arc, mpsc::sync_channel},
        time::Duration,
    };

    #[test]
    fn forwarding_keeps_a_full_read_until_its_one_write_completes() -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let (mut input, mut source) = Pipe::stdio_pair(true)?;
                let (mut output, mut sink) = Pipe::stdio_pair(false)?;
                let held = output.hold_write_completion()?;
                let bytes: Vec<u8> = (0..BUFFER).map(|n| n as u8).collect();
                source.write_all(&bytes)?;
                drop(source);

                // Stop at a real pending write. Polling again must offer the
                // same bytes without advancing or starting another operation.
                poll_fn(|cx| {
                    assert!(input.poll_forward(cx, &mut output).is_pending());
                    if output.evidence()[1].0 == 1 {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                held.entered(Duration::from_secs(5))?;
                assert!(
                    input
                        .poll_forward(&mut Context::from_waker(Waker::noop()), &mut output)
                        .is_pending()
                );
                assert_eq!(input.evidence()[0].0, 1);
                assert_eq!(output.evidence()[1], (1, 0, 0, 0, true));
                held.release();
                poll_fn(|cx| input.poll_forward(cx, &mut output)).await?;
                assert_eq!(output.evidence()[1], (1, 1, 0, 0, false));
                input.retire().await?;
                output.retire().await?;
                let mut received = Vec::new();
                sink.read_to_end(&mut received)?;
                assert_eq!(bytes, received);
                Ok(())
            })
    }

    #[test]
    fn original_write_storage_survives_cancelled_future_until_callback_join() -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
            let (mut writer, reader) = Pipe::stdio_pair(false)?;
            let barrier = writer.hold_write_completion()?;
            let original_handle = writer.as_raw_handle();
            let original_buffer = writer.inner.as_ref().unwrap().write.buffer.get();
            let original_overlapped = writer.inner.as_ref().unwrap().write.overlapped.get();
            let bytes = vec![0x5a; 16];
            assert!(Pin::new(&mut writer).poll_write(&mut Context::from_waker(Waker::noop()), &bytes).is_pending());
            barrier.entered(Duration::from_secs(5))?;
            // The kernel may have completed successfully before cancellation.
            // Its original callback still owns the exact storage in either order.
            assert_eq!(writer.evidence()[1], (1, 0, 0, 0, true));
            let replacement = [0x31; 16];
            assert!(matches!(poll_fn(|cx| Poll::Ready(Pin::new(&mut writer).poll_write(cx, &replacement))).await,
                Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::InvalidInput));
            assert_eq!(writer.evidence()[1].0, 1);
            writer.begin_retirement();
            assert!(poll_fn(|cx| Poll::Ready(writer.poll_retired(cx).is_pending())).await);
            assert_eq!(writer.as_raw_handle(), original_handle);
            assert_eq!(writer.inner.as_ref().unwrap().write.buffer.get(), original_buffer);
            assert_eq!(writer.inner.as_ref().unwrap().write.overlapped.get(), original_overlapped);
            assert_eq!(writer.evidence()[1], (1, 0, 1, 0, true));
            struct Signal(tokio::sync::Notify);
            impl std::task::Wake for Signal {
                fn wake(self: Arc<Self>) { self.0.notify_one(); }
            }
            let signal = Arc::new(Signal(tokio::sync::Notify::new()));
            let waiter = Waker::from(signal.clone());
            assert!(writer.poll_retired(&mut Context::from_waker(&waiter)).is_pending());
            barrier.release();
            tokio::time::timeout(Duration::from_secs(5), signal.0.notified()).await?;
            assert!(matches!(writer.poll_retired(&mut Context::from_waker(&waiter)), Poll::Ready(Ok(()))));
            assert_eq!(writer.evidence()[1], (1, 1, 1, 0, false));
            assert!(!barrier.failed());
            assert!(writer.inner.is_none());
            drop(reader);
            Ok(())
        })
    }

    #[test]
    fn cancelled_connect_retains_original_listener_while_an_independent_peer_progresses()
    -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let nonce: String = crate::random()?
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect();
                let name = format!(r"\\.\pipe\sub-v3-held-connect-{nonce}");
                let mut server =
                    Pipe::new(Pipe::server_file(&name, true, true, true, 1)?, true, false)?;
                let barrier = server.hold_connect_completion()?;
                let original_handle = server.as_raw_handle();
                let original_overlapped = server.inner.as_ref().unwrap().connect.overlapped.get();
                assert!(poll_fn(|cx| Poll::Ready(server.poll_connected(cx).is_pending())).await);
                assert_eq!(server.evidence()[2], (1, 0, 0, 0, true));
                server.begin_retirement();
                barrier.entered(Duration::from_secs(5))?;
                assert!(poll_fn(|cx| Poll::Ready(server.poll_retired(cx).is_pending())).await);
                assert_eq!(server.as_raw_handle(), original_handle);
                assert_eq!(
                    server.inner.as_ref().unwrap().connect.overlapped.get(),
                    original_overlapped
                );
                assert_eq!(server.evidence()[2], (1, 0, 1, 0, true));

                // An independently owned endpoint proves progress before releasing
                // the held callback; a timeout is only a failure bound.
                let sibling = format!(r"\\.\pipe\sub-v3-sibling-connect-{nonce}");
                let mut listener = Pipe::new(
                    Pipe::server_file(&sibling, true, true, true, 1)?,
                    true,
                    false,
                )?;
                let mut client = Pipe::new(Pipe::client_file(&sibling, true, true)?, false, true)?;
                tokio::time::timeout(Duration::from_secs(5), listener.connected()).await??;
                listener.retire().await?;
                client.retire().await?;
                assert_eq!(server.evidence()[2], (1, 0, 1, 0, true));

                barrier.release();
                tokio::time::timeout(
                    Duration::from_secs(5),
                    poll_fn(|cx| server.poll_retired(cx)),
                )
                .await??;
                assert_eq!(server.evidence()[2], (1, 1, 1, 0, false));
                assert!(!barrier.failed());
                assert!(server.inner.is_none());
                Ok(())
            })
    }

    #[test]
    fn original_read_handle_buffer_and_completion_survive_cancel_until_callback_join()
    -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let nonce = crate::random()?;
                let name = format!(r"\\.\pipe\sub-v3-owned-{:02x?}", nonce);
                let mut server =
                    Pipe::new(Pipe::server_file(&name, true, true, true, 1)?, true, false)?;
                let mut client = Pipe::new(Pipe::client_file(&name, true, true)?, false, true)?;
                tokio::time::timeout(Duration::from_secs(5), server.connected()).await??;
                let (entered_tx, entered) = sync_channel(1);
                let (release, release_rx) = sync_channel(1);
                let gate = Arc::new(CompletionGate {
                    entered: entered_tx,
                    release: Mutex::new(release_rx),
                    failed: AtomicBool::new(false),
                });
                *server.inner.as_ref().unwrap().read.gate.lock().unwrap() = Some(gate.clone());
                let original_handle = server.as_raw_handle();
                let original_buffer = server.inner.as_ref().unwrap().read.buffer.get();
                let mut target = [0u8; 16];
                assert!(
                    poll_fn(|cx| Poll::Ready(
                        Pin::new(&mut server)
                            .poll_read(cx, &mut ReadBuf::new(&mut target))
                            .is_pending()
                    ))
                    .await
                );
                let initial = server.evidence()[0];
                assert_eq!(initial, (1, 0, 0, 0, true));
                server.begin_retirement();
                entered
                    .recv_timeout(Duration::from_secs(5))
                    .map_err(io::Error::other)?;
                // The real completion callback has entered, but owns the original
                // native pointers until its released tail and callback drain finish.
                assert_eq!(server.as_raw_handle(), original_handle);
                assert_eq!(
                    server.inner.as_ref().unwrap().read.buffer.get(),
                    original_buffer
                );
                assert!(poll_fn(|cx| Poll::Ready(server.poll_retired(cx).is_pending())).await);
                assert_eq!(server.evidence()[0], (1, 0, 1, 0, true));
                release.send(()).map_err(io::Error::other)?;
                tokio::time::timeout(
                    Duration::from_secs(5),
                    poll_fn(|cx| server.poll_retired(cx)),
                )
                .await??;
                assert_eq!(server.evidence()[0], (1, 1, 1, 0, false));
                assert!(!gate.failed.load(Ordering::Acquire));
                assert!(server.inner.is_none());
                client.retire().await?;
                Ok(())
            })
    }
}
