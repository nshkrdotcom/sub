//! One opaque post-acquisition record. This is launch I/O, never managed stdin.
use std::{
    fs::File,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::AsyncWrite,
    time::{Instant, Sleep},
};

pub const MAX_PAYLOAD: usize = 4096;
pub const FD_ENV: &str = "SUB_BOOTSTRAP_FD";
pub const HANDLE_ENV: &str = "SUB_BOOTSTRAP_HANDLE";

pub fn reserved_environment(key: &str) -> bool {
    if cfg!(windows) {
        key.eq_ignore_ascii_case(FD_ENV) || key.eq_ignore_ascii_case(HANDLE_ENV)
    } else {
        key == FD_ENV || key == HANDLE_ENV
    }
}

/// The retained reader cannot occupy stdin/stdout/stderr on Linux. It stays
/// CLOEXEC in the parent until the creation adapter clears only its child copy.
pub struct BootstrapReader(pub(crate) File);
#[cfg(target_os = "linux")]
impl BootstrapReader {
    pub(crate) fn descriptor(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self.0.as_raw_fd()
    }
}

#[cfg(target_os = "linux")]
type Parent = tokio::net::unix::pipe::Sender;
#[cfg(windows)]
type Parent = crate::windows_io::Pipe;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Deadline,
    Closed,
    Io,
    Cancelled,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Pending,
    Complete,
    Failed(Failure),
}

/// The creator owns this writer beside Root. No task or unbounded queue owns
/// its payload; each poll performs at most one write and never waits for reads.
pub struct BootstrapWriter {
    endpoint: Option<Parent>,
    record: Vec<u8>,
    payload_len: usize,
    written: usize,
    original_end: Instant,
    timer: Option<Pin<Box<Sleep>>>,
    outcome: Delivery,
    #[cfg(any(test, feature = "test-probes"))]
    delivery_gate: Option<std::sync::Arc<std::sync::Mutex<DeliveryGateState>>>,
}
#[cfg(any(test, feature = "test-probes"))]
#[derive(Default)]
struct DeliveryGateState {
    entered: bool,
    released: bool,
    waker: Option<std::task::Waker>,
}
/// An explicit fixture barrier before the original writer's first OS write.
/// Dropping the guard releases this writer; it never changes its outcome/end.
#[cfg(any(test, feature = "test-probes"))]
pub struct DeliveryGate(std::sync::Arc<std::sync::Mutex<DeliveryGateState>>);
#[cfg(any(test, feature = "test-probes"))]
impl DeliveryGate {
    pub fn entered(&self) -> bool {
        self.0.lock().expect("delivery fixture gate").entered
    }
    pub fn released(&self) -> bool {
        self.0.lock().expect("delivery fixture gate").released
    }
    pub fn release(&self) {
        let mut state = self.0.lock().expect("delivery fixture gate");
        state.released = true;
        if let Some(waker) = state.waker.take() {
            waker.wake();
        }
    }
}
#[cfg(any(test, feature = "test-probes"))]
impl Drop for DeliveryGate {
    fn drop(&mut self) {
        self.release();
    }
}
pub struct PreparedBootstrap {
    pub child: BootstrapReader,
    pub writer: BootstrapWriter,
}

pub async fn prepare(payload: &[u8], original_end: Instant) -> io::Result<PreparedBootstrap> {
    if payload.len() > MAX_PAYLOAD || Instant::now() >= original_end {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut record = Vec::with_capacity(4 + payload.len());
    record.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    record.extend_from_slice(payload);
    #[cfg(target_os = "linux")]
    let (endpoint, child) = {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        let (writer, reader) = tokio::net::unix::pipe::pipe()?;
        let original = reader.into_blocking_fd()?;
        // SAFETY: duplicate a live owned descriptor into a new descriptor >=3.
        // The original stays owned until duplication succeeds, and only the
        // returned descriptor is adopted. No inherited process state changes.
        let raw = unsafe { libc::fcntl(original.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        let normalized = unsafe { OwnedFd::from_raw_fd(raw) };
        drop(original);
        (writer, BootstrapReader(File::from(normalized)))
    };
    #[cfg(windows)]
    let (endpoint, child) = {
        let (writer, reader) = crate::local_channel::private_pipe_pair(false, original_end).await?;
        (writer, BootstrapReader(reader))
    };
    Ok(PreparedBootstrap {
        child,
        writer: BootstrapWriter {
            endpoint: Some(endpoint),
            record,
            payload_len: payload.len(),
            written: 0,
            original_end,
            timer: None,
            outcome: Delivery::Pending,
            #[cfg(any(test, feature = "test-probes"))]
            delivery_gate: None,
        },
    })
}

impl BootstrapWriter {
    #[cfg(any(test, feature = "test-probes"))]
    pub fn hold_delivery(&mut self) -> io::Result<DeliveryGate> {
        if self.delivery_gate.is_some() || self.written != 0 || self.outcome != Delivery::Pending {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let state = std::sync::Arc::new(std::sync::Mutex::new(DeliveryGateState::default()));
        self.delivery_gate = Some(state.clone());
        Ok(DeliveryGate(state))
    }
    /// Must follow immediate Root commit. Preparation never writes a prefix.
    pub fn acquired(&mut self, now: Instant) {
        if self.timer.is_none() && self.outcome == Delivery::Pending {
            let end = self.original_end.min(now + Duration::from_secs(10));
            self.timer = Some(Box::pin(tokio::time::sleep_until(end)));
        }
    }
    pub fn written(&self) -> usize {
        self.written
    }
    pub fn payload_len(&self) -> usize {
        self.payload_len
    }
    pub fn outcome(&self) -> Delivery {
        self.outcome
    }
    pub fn cancel(&mut self) {
        if self.outcome == Delivery::Pending {
            self.finish(Delivery::Failed(Failure::Cancelled));
        }
    }
    fn finish(&mut self, outcome: Delivery) {
        #[cfg(windows)]
        if let Some(endpoint) = self.endpoint.as_mut() {
            endpoint.begin_retirement();
        }
        #[cfg(target_os = "linux")]
        {
            self.endpoint = None;
        }
        self.timer = None;
        self.outcome = outcome;
        // Logical release only; arbitrary allocator/OS memory is not promised
        // to be physically zeroized by this operation.
        self.record.clear();
    }
    pub fn retiring(&self) -> bool {
        self.outcome != Delivery::Pending && self.endpoint.is_some()
    }
    pub fn poll_retired(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        #[cfg(windows)]
        if let Some(endpoint) = self.endpoint.as_mut() {
            match endpoint.poll_retired(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => {
                    result?;
                    self.endpoint = None;
                }
            }
        }
        #[cfg(target_os = "linux")]
        let _ = cx;
        Poll::Ready(Ok(()))
    }
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Delivery> {
        if self.outcome != Delivery::Pending {
            return Poll::Ready(self.outcome);
        }
        let Some(timer) = &mut self.timer else {
            return Poll::Pending;
        };
        if Instant::now() >= timer.deadline() || timer.as_mut().poll(cx).is_ready() {
            self.finish(Delivery::Failed(Failure::Deadline));
            return Poll::Ready(self.outcome);
        }
        #[cfg(any(test, feature = "test-probes"))]
        if let Some(gate) = &self.delivery_gate {
            let mut state = gate.lock().expect("delivery fixture gate");
            state.entered = true;
            if !state.released {
                state.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        if self.written == self.record.len() {
            // AsyncWrite admission alone is not the terminal flush receipt,
            // especially for Windows' owned overlapped named-pipe buffer.
            return match Pin::new(self.endpoint.as_mut().expect("pending endpoint")).poll_flush(cx)
            {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Ok(())) => {
                    self.finish(Delivery::Complete);
                    Poll::Ready(Delivery::Complete)
                }
                Poll::Ready(Err(_)) => {
                    self.finish(Delivery::Failed(Failure::Io));
                    Poll::Ready(self.outcome)
                }
            };
        }
        match Pin::new(self.endpoint.as_mut().expect("pending endpoint"))
            .poll_write(cx, &self.record[self.written..])
        {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(0)) => {
                self.finish(Delivery::Failed(Failure::Closed));
                Poll::Ready(self.outcome)
            }
            Poll::Ready(Ok(n)) => {
                self.written += n;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Ready(Err(_)) => {
                self.finish(Delivery::Failed(Failure::Io));
                Poll::Ready(self.outcome)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future::poll_fn, io::Read};

    #[test]
    fn exact_single_record_is_written_only_after_acquisition() -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                for payload in [vec![], vec![0, 255, 0], vec![123; MAX_PAYLOAD]] {
                    let end = Instant::now() + Duration::from_secs(5);
                    let PreparedBootstrap { child, mut writer } = prepare(&payload, end).await?;
                    assert_eq!(writer.outcome(), Delivery::Pending);
                    assert_eq!(writer.written(), 0);
                    let reader = std::thread::spawn(move || {
                        let mut bytes = Vec::new();
                        let mut child = child.0;
                        child.read_to_end(&mut bytes)?;
                        Ok::<_, io::Error>(bytes)
                    });
                    writer.acquired(Instant::now());
                    assert_eq!(
                        tokio::time::timeout_at(end, poll_fn(|cx| writer.poll(cx))).await?,
                        Delivery::Complete
                    );
                    // Windows keeps the original pipe after logical delivery until
                    // its completion/callback join closes the parent's endpoint.
                    tokio::time::timeout_at(end, poll_fn(|cx| writer.poll_retired(cx))).await??;
                    let mut expected = (payload.len() as u32).to_be_bytes().to_vec();
                    expected.extend_from_slice(&payload);
                    assert_eq!(
                        reader
                            .join()
                            .map_err(|_| io::Error::other("reader panic"))??,
                        expected
                    );
                    assert_eq!(writer.written(), expected.len());
                    assert_eq!(writer.payload_len(), payload.len());
                }
                Ok(())
            })
    }

    #[test]
    fn refusal_cancellation_and_original_end_are_distinct() -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let end = Instant::now() + Duration::from_secs(5);
                assert!(prepare(&vec![0; MAX_PAYLOAD + 1], end).await.is_err());
                let PreparedBootstrap { child, mut writer } = prepare(b"secret", end).await?;
                writer.cancel();
                assert_eq!(writer.outcome(), Delivery::Failed(Failure::Cancelled));
                assert_eq!(writer.written(), 0);
                tokio::time::timeout_at(end, poll_fn(|cx| writer.poll_retired(cx))).await??;
                drop(child);
                let PreparedBootstrap { child, mut writer } = prepare(b"secret", end).await?;
                writer.acquired(end);
                // A supplied acquisition completion at the original end cannot
                // establish a fresh ten-second grant.
                writer
                    .timer
                    .as_mut()
                    .unwrap()
                    .as_mut()
                    .reset(Instant::now());
                assert_eq!(
                    poll_fn(|cx| writer.poll(cx)).await,
                    Delivery::Failed(Failure::Deadline)
                );
                assert_eq!(writer.written(), 0);
                tokio::time::timeout_at(end, poll_fn(|cx| writer.poll_retired(cx))).await??;
                drop(child);
                Ok(())
            })
    }

    #[test]
    fn closed_reader_reports_failed_delivery_without_a_second_write() -> io::Result<()> {
        // While other tests fork, a CLOEXEC reader can be open in a child
        // until exec. Create this pipe inside its own test process.
        #[cfg(target_os = "linux")]
        if std::env::var_os("SUB_TEST_CLOSED_READER").is_none() {
            let status = std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", "bootstrap::tests::closed_reader_reports_failed_delivery_without_a_second_write"])
                .env("SUB_TEST_CLOSED_READER","1")
                .status()?;
            assert!(status.success());
            return Ok(());
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let end = Instant::now() + Duration::from_secs(5);
                let PreparedBootstrap { child, mut writer } = prepare(b"closed", end).await?;
                drop(child);
                writer.acquired(Instant::now());
                assert!(matches!(
                    tokio::time::timeout_at(end, poll_fn(|cx| writer.poll(cx))).await?,
                    Delivery::Failed(Failure::Io | Failure::Closed)
                ));
                let written = writer.written();
                let terminal = writer.outcome();
                assert_eq!(poll_fn(|cx| writer.poll(cx)).await, terminal);
                assert_eq!(writer.written(), written);
                tokio::time::timeout_at(end, poll_fn(|cx| writer.poll_retired(cx))).await??;
                Ok(())
            })
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn never_reading_peer_leaves_exact_prefix_and_cancellation_available() -> io::Result<()> {
        use std::os::fd::AsRawFd;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let end = Instant::now() + Duration::from_secs(5);
                let PreparedBootstrap { child, mut writer } =
                    prepare(&vec![0x5a; MAX_PAYLOAD], end).await?;
                let fd = writer.endpoint.as_ref().unwrap().as_raw_fd();
                // One kernel pipe page makes the 4,100-byte record genuinely
                // partial. The child never reads until after cancellation.
                assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETPIPE_SZ, 4096) }, 4096);
                writer.acquired(Instant::now());
                let accepted = tokio::time::timeout_at(
                    end,
                    poll_fn(|cx| {
                        assert!(writer.poll(cx).is_pending());
                        if writer.written() > 0 {
                            Poll::Ready(writer.written())
                        } else {
                            Poll::Pending
                        }
                    }),
                )
                .await?;
                assert_eq!(accepted, 4096);
                assert_eq!(writer.outcome(), Delivery::Pending);
                writer.cancel();
                assert_eq!(writer.outcome(), Delivery::Failed(Failure::Cancelled));
                assert_eq!(writer.written(), accepted);
                let mut bytes = Vec::new();
                let mut input = child.0;
                input.read_to_end(&mut bytes)?;
                assert_eq!(bytes.len(), accepted);
                assert_eq!(&bytes[..4], &(MAX_PAYLOAD as u32).to_be_bytes());
                assert!(bytes[4..].iter().all(|byte| *byte == 0x5a));
                Ok(())
            })
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn closed_standard_descriptors() -> io::Result<()> {
        const CASE: &str = "bootstrap::tests::closed_standard_descriptors";
        if let Ok(mask) = std::env::var("SUB_TEST_CLOSED_FDS") {
            let mask = mask.parse::<u8>().map_err(io::Error::other)?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            for fd in 0..3 {
                if mask & (1 << fd) != 0 {
                    unsafe {
                        libc::close(fd);
                    }
                }
            }
            runtime.block_on(async {
                let PreparedBootstrap { child, writer } =
                    prepare(b"x", Instant::now() + Duration::from_secs(3)).await?;
                assert!(child.descriptor() >= 3);
                let flags = unsafe { libc::fcntl(child.descriptor(), libc::F_GETFD) };
                assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
                drop((child, writer));
                Ok::<_, io::Error>(())
            })?;
            return Ok(());
        }
        for mask in 0..8 {
            let status = std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", CASE, "--nocapture"])
                .env("SUB_TEST_CLOSED_FDS", mask.to_string())
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()?;
            assert!(status.success(), "closed standard descriptor mask {mask}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod foundation;
