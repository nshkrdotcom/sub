//! Selected endpoints and bounded byte progress, independent of custody and wire.
pub mod endpoint;
use bytes::Bytes;
use endpoint::{ReadOwner, WriteOwner};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use sub_core::{
    input::{Completion, Cursor, Input, Operation, Receipt, Refusal},
    retention::{
        self, Append, Capture, Channel, Delivery, End, Overflow, Read, Retention, Summary,
    },
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Sleep, sleep},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Output {
    Capture,
    Merge,
    Discard,
}
pub struct Config {
    pub input: bool,
    pub stdout: bool,
    pub stderr: Output,
    pub output_bytes: usize,
    pub overflow: Overflow,
    pub drain_timeout: Duration,
}
pub struct Prepared {
    pub resources: Resources,
    pub child: [File; 3],
}
/// Failed retains physical write history and incomplete retained-output facts.
/// A missing acquisition is represented by the guardian, never by Disabled.
pub enum Resources {
    Disabled { close_requested: bool },
    Managed(Pipes),
    Failed(Pipes),
}
#[cfg(target_os = "linux")]
pub async fn prepare(config: Config) -> io::Result<Prepared> {
    if config.stderr == Output::Merge && !config.stdout {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    if !config.input && !config.stdout && config.stderr == Output::Discard {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let (pipes, child) = Pipes::prepare(config).await?;
    Ok(Prepared {
        resources: Resources::Managed(pipes),
        child,
    })
}
impl Resources {
    pub fn facts(&self) -> sub_core::interaction::InteractionFacts {
        let (accepted_input, written_input, stdin_closed) = self.input_status();
        sub_core::interaction::InteractionFacts {
            selected: !matches!(self, Self::Disabled { .. }),
            failed: matches!(self, Self::Failed(_)),
            drained: self.drained(),
            output_complete: self.output_complete(),
            accepted_input,
            written_input,
            stdin_closed,
            close_requested: self.close_requested(),
            retained_bytes: self.retained(),
            streams: [Channel::Stdout, Channel::Stderr]
                .map(|channel| self.managed().and_then(|pipes| pipes.summary(channel).ok())),
        }
    }
    pub fn managed(&self) -> Option<&Pipes> {
        match self {
            Self::Managed(p) | Self::Failed(p) => Some(p),
            Self::Disabled { .. } => None,
        }
    }
    pub fn managed_mut(&mut self) -> Option<&mut Pipes> {
        match self {
            Self::Managed(p) | Self::Failed(p) => Some(p),
            Self::Disabled { .. } => None,
        }
    }
    pub fn input_status(&self) -> (u64, u64, bool) {
        self.managed().map_or((0, 0, true), Pipes::input_status)
    }
    pub fn close_requested(&self) -> bool {
        match self {
            Self::Disabled { close_requested } => *close_requested,
            Self::Managed(p) | Self::Failed(p) => p.close_requested(),
        }
    }
    pub fn close(&mut self) {
        match self {
            Self::Disabled { close_requested } => *close_requested = true,
            Self::Managed(p) | Self::Failed(p) => p.close(),
        }
    }
    pub fn begin_drain(&mut self, cancelled: bool) {
        if let Self::Managed(p) = self {
            p.begin_drain(cancelled);
        }
    }
    pub fn prepare_cancel(&mut self) {
        if let Self::Managed(p) = self {
            p.prepare_cancel();
        }
    }
    pub fn drained(&self) -> bool {
        self.managed().is_none_or(Pipes::drained)
    }
    pub fn output_complete(&self) -> bool {
        self.managed().is_none_or(Pipes::output_complete)
    }
    pub fn retained(&self) -> usize {
        self.managed().map_or(0, Pipes::retained)
    }
    pub fn retire_attachment(&mut self) {
        if let Some(p) = self.managed_mut() {
            p.retire_attachment();
        }
    }
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Progress>> {
        match self {
            Self::Managed(p) | Self::Failed(p) => p.poll(cx),
            _ => Poll::Pending,
        }
    }
    pub fn withdraw(&mut self) -> io::Result<()> {
        if matches!(self, Self::Disabled { .. } | Self::Failed(_)) {
            return Ok(());
        }
        let Self::Managed(mut pipes) = std::mem::replace(
            self,
            Self::Disabled {
                close_requested: false,
            },
        ) else {
            unreachable!()
        };
        let result = pipes.withdraw();
        *self = Self::Failed(pipes);
        result
    }
    /// Actual endpoint, scratch and drain ownership for diagnostics and tests.
    pub fn resource_counts(&self) -> (usize, usize, usize, bool) {
        self.managed().map_or((0, 0, 0, false), |p| {
            (
                p.readers.iter().filter(|r| r.is_some()).count(),
                usize::from(p.writer.is_some()),
                p.scratch.len(),
                p.drain.is_some(),
            )
        })
    }
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "inconsistent interaction state")
}
fn retention_error(e: retention::Error) -> io::Error {
    io::Error::other(format!("retention: {e:?}"))
}
const CHANNELS: [Channel; 2] = [Channel::Stdout, Channel::Stderr];

pub type Reader = Box<dyn ReadOwner>;
pub type Writer = Box<dyn WriteOwner>;
pub struct PreparedEndpoints {
    pub writer: Option<Writer>,
    pub readers: [Option<Reader>; 2],
    pub child: [File; 3],
}
#[cfg(target_os = "linux")]
async fn input_pair() -> io::Result<(Writer, File)> {
    let (w, r) = tokio::net::unix::pipe::pipe()?;
    Ok((
        Box::new(endpoint::Endpoint::new(
            w,
            |_| {},
            |_, _| Poll::Ready(Ok(())),
        )),
        r.into_blocking_fd()?.into(),
    ))
}
#[cfg(target_os = "linux")]
async fn output_pair() -> io::Result<(Reader, File)> {
    let (w, r) = tokio::net::unix::pipe::pipe()?;
    Ok((
        Box::new(endpoint::Endpoint::new(
            r,
            |_| {},
            |_, _| Poll::Ready(Ok(())),
        )),
        w.into_blocking_fd()?.into(),
    ))
}
pub fn prepare_from(config: Config, endpoints: PreparedEndpoints) -> io::Result<Prepared> {
    let PreparedEndpoints {
        writer,
        readers,
        child,
    } = endpoints;
    if config.input != writer.is_some()
        || config.stdout != readers[0].is_some()
        || (config.stderr == Output::Capture) != readers[1].is_some()
        || (!config.input && !config.stdout && config.stderr == Output::Discard)
        || (config.stderr == Output::Merge && !config.stdout)
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let pipes = Pipes::from_endpoints(config, writer, readers)?;
    Ok(Prepared {
        resources: Resources::Managed(pipes),
        child,
    })
}

pub enum Progress {
    Activity,
    Changed,
    Quota,
    Failed,
}
pub struct Pipes {
    writer: Option<Writer>,
    readers: [Option<Reader>; 2],
    retiring_readers: [bool; 2],
    retiring_writer: bool,
    retention: Retention,
    scratch: Vec<u8>,
    write: Option<Bytes>,
    input: Input,
    turn: usize,
    drain_duration: Duration,
    drain: Option<Pin<Box<Sleep>>>,
}
impl Pipes {
    pub fn facts(&self) -> sub_core::interaction::InteractionFacts {
        let (accepted_input, written_input, stdin_closed) = self.input_status();
        sub_core::interaction::InteractionFacts {
            selected: true,
            failed: false,
            drained: self.drained(),
            output_complete: self.output_complete(),
            accepted_input,
            written_input,
            stdin_closed,
            close_requested: self.close_requested(),
            retained_bytes: self.retained(),
            streams: [Channel::Stdout, Channel::Stderr].map(|channel| self.summary(channel).ok()),
        }
    }
    #[cfg(target_os = "linux")]
    async fn prepare(layout: Config) -> io::Result<(Self, [File; 3])> {
        let null = if cfg!(windows) { "NUL" } else { "/dev/null" };
        let (writer, input) = if layout.input {
            let (w, f) = input_pair().await?;
            (Some(w), f)
        } else {
            (None, File::open(null)?)
        };
        let (stdout, output) = if layout.stdout {
            let (r, f) = output_pair().await?;
            (Some(r), f)
        } else {
            (None, File::options().write(true).open(null)?)
        };
        let (stderr, error) = match layout.stderr {
            Output::Capture => {
                let (r, f) = output_pair().await?;
                (Some(r), f)
            }
            Output::Merge => (None, output.try_clone()?),
            Output::Discard => (None, File::options().write(true).open(null)?),
        };
        Ok((
            Self::from_endpoints(layout, writer, [stdout, stderr])?,
            [input, output, error],
        ))
    }
    fn from_endpoints(
        layout: Config,
        writer: Option<Writer>,
        readers: [Option<Reader>; 2],
    ) -> io::Result<Self> {
        let capture = Capture::Pipes {
            stdout: layout.stdout,
            stderr: layout.stderr == Output::Capture,
        };
        let retention = Retention::new(capture, layout.output_bytes, layout.overflow)
            .map_err(retention_error)?;
        Ok(Self {
            writer,
            readers,
            retiring_readers: [false; 2],
            retiring_writer: false,
            retention,
            scratch: vec![
                0;
                if layout.stdout || layout.stderr == Output::Capture {
                    retention::CHUNK
                } else {
                    0
                }
            ],
            write: None,
            input: Input::default(),
            turn: 0,
            drain_duration: layout.drain_timeout,
            drain: None,
        })
    }
    pub fn stop_input(&mut self) {
        if let Some(writer) = &mut self.writer {
            writer.retire();
            self.retiring_writer = true;
        }
        // The OS-owned buffer and endpoint remain present through the exact
        // completion callback. Unknown physical progress is not a retirement.
        self.input.stop(cfg!(windows));
    }
    pub fn prepare_cancel(&mut self) {
        self.stop_input();
        self.retention.begin_cancel_drain();
    }
    pub fn begin_drain(&mut self, cancelled: bool) {
        if cancelled {
            self.prepare_cancel();
        } else {
            self.stop_input();
        }
        if self.drain.is_none() && self.readers.iter().any(Option::is_some) {
            self.drain = Some(Box::pin(sleep(self.drain_duration)));
        }
    }
    fn end(&mut self, index: usize, reason: End) -> io::Result<()> {
        if let Some(reader) = &mut self.readers[index] {
            reader.retire();
            self.retiring_readers[index] = true;
        }
        self.retention
            .finish(CHANNELS[index], reason)
            .map_err(retention_error)?;
        if self
            .readers
            .iter()
            .enumerate()
            .all(|(i, r)| r.is_none() || self.retiring_readers[i])
        {
            self.drain = None;
        }
        Ok(())
    }
    // Poll at most one completed native action per turn. Rotate between
    // input and the two outputs; full block credit parks only the readers.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Progress>> {
        if self.retiring_writer
            && let Some(writer) = &mut self.writer
        {
            if let Poll::Ready(result) = writer.poll_retired(cx) {
                result?;
                self.writer = None;
                self.write = None;
                self.retiring_writer = false;
                return Poll::Ready(Ok(Progress::Changed));
            }
        }
        for i in 0..2 {
            if self.retiring_readers[i]
                && let Some(reader) = &mut self.readers[i]
            {
                if let Poll::Ready(result) = reader.poll_retired(cx) {
                    result?;
                    self.readers[i] = None;
                    self.retiring_readers[i] = false;
                    return Poll::Ready(Ok(Progress::Changed));
                }
            }
        }
        if self
            .drain
            .as_mut()
            .is_some_and(|d| d.as_mut().poll(cx).is_ready())
        {
            for (i, active) in self
                .readers
                .each_ref()
                .map(Option::is_some)
                .into_iter()
                .enumerate()
            {
                if active {
                    self.end(i, End::DrainExpired)?;
                }
            }
            self.drain = None;
            return Poll::Ready(Ok(Progress::Changed));
        }
        for delta in 0..3 {
            let slot = (self.turn + delta) % 3;
            if slot == 2 {
                if self.retiring_writer {
                    continue;
                }
                let (Some(w), Some(data)) = (&mut self.writer, &self.write) else {
                    continue;
                };
                let record = self.input.pending().ok_or_else(invalid)?;
                let progress = match Pin::new(w).poll_write(cx, &data[record.written..]) {
                    Poll::Pending => continue,
                    Poll::Ready(Ok(n)) if n > 0 => {
                        if self.input.advance(record.op, n).ok_or_else(invalid)?
                            == Completion::Written
                        {
                            self.write = None;
                            if self.input.closing() {
                                self.stop_input();
                            }
                        }
                        Progress::Activity
                    }
                    Poll::Ready(_) => {
                        self.stop_input();
                        Progress::Changed
                    }
                };
                self.turn = 0;
                return Poll::Ready(Ok(progress));
            }
            if self.retiring_readers[slot] {
                continue;
            }
            let allowance = self.retention.read_allowance();
            if allowance == 0 {
                continue;
            }
            let Some(reader) = &mut self.readers[slot] else {
                continue;
            };
            let mut buffer = ReadBuf::new(&mut self.scratch[..allowance]);
            let progress = match Pin::new(reader).poll_read(cx, &mut buffer) {
                Poll::Pending => continue,
                Poll::Ready(Ok(())) if buffer.filled().is_empty() => {
                    self.end(slot, End::Eof)?;
                    Progress::Changed
                }
                Poll::Ready(Ok(())) => match self
                    .retention
                    .append(CHANNELS[slot], buffer.filled())
                    .map_err(retention_error)?
                {
                    Append::QuotaExceeded => Progress::Quota,
                    Append::Blocked => {
                        return Poll::Ready(Err(io::Error::other("read exceeded reserved credit")));
                    }
                    _ => Progress::Activity,
                },
                Poll::Ready(Err(e)) => {
                    // Windows broken pipe is EOF, not an arbitrary read failure.
                    if cfg!(windows) && e.kind() == io::ErrorKind::BrokenPipe {
                        self.end(slot, End::Eof)?;
                        Progress::Changed
                    } else {
                        self.end(slot, End::ReadFailure)?;
                        Progress::Failed
                    }
                }
            };
            self.turn = (slot + 1) % 3;
            return Poll::Ready(Ok(progress));
        }
        Poll::Pending
    }
    pub fn input_status(&self) -> (u64, u64, bool) {
        let (accepted, written) = self.input.offsets();
        (accepted, written, self.writer.is_none())
    }
    pub fn close_requested(&self) -> bool {
        self.input.closing()
    }
    pub fn drained(&self) -> bool {
        self.readers.iter().all(Option::is_none) && self.writer.is_none()
    }
    pub fn output_complete(&self) -> bool {
        CHANNELS
            .iter()
            .filter_map(|ch| self.retention.summary(*ch).ok())
            .all(|s| s.complete())
    }
    pub fn retained(&self) -> usize {
        self.retention.retained()
    }
    pub fn summary(&self, channel: Channel) -> Result<Summary, retention::Error> {
        self.retention.summary(channel)
    }
    pub fn status(&self, op: Operation) -> Option<Receipt> {
        self.input.status(op)
    }
    pub fn write(
        &mut self,
        op: Operation,
        offset: Cursor,
        data: Bytes,
    ) -> Result<Receipt, Refusal> {
        let (receipt, fresh) = self.input.admit(
            op,
            offset,
            data.len(),
            Sha256::digest(&data).into(),
            self.writer.is_some() && !self.retiring_writer,
        )?;
        if fresh {
            self.write = Some(data);
        }
        Ok(receipt)
    }
    pub fn close(&mut self) {
        self.input.close();
        if self.write.is_none() {
            self.stop_input();
        }
    }
    pub fn prepare_delivery(
        &mut self,
        channel: Channel,
        from: u64,
        credit: usize,
    ) -> Result<Option<PreparedDelivery<'_>>, retention::Error> {
        let Some(ticket) = self
            .retention
            .prepare(channel, from, credit, &mut self.scratch)?
        else {
            return Ok(None);
        };
        let len = match ticket.read {
            Read::Data { from, to } => (to - from) as usize,
            _ => 0,
        };
        Ok(Some(PreparedDelivery {
            ticket,
            bytes: &self.scratch[..len],
        }))
    }
    pub fn retire_attachment(&mut self) {
        self.retention.retire_attachment();
    }
    pub fn settle(&mut self, ticket: Delivery) -> io::Result<()> {
        self.retention.settle(ticket, true).map_err(retention_error)
    }
    pub fn acknowledge(
        &mut self,
        channel: Channel,
        through: u64,
    ) -> Result<bool, retention::Error> {
        self.retention.acknowledge(channel, through)
    }
    fn withdraw(&mut self) -> io::Result<()> {
        self.stop_input();
        let mut failure = None;
        for i in 0..self.readers.len() {
            if self.readers[i].is_some()
                && let Err(error) = self.end(i, End::ReadFailure)
            {
                failure.get_or_insert(error);
            }
        }
        self.drain = None;
        failure.map_or(Ok(()), Err)
    }
}
pub struct PreparedDelivery<'a> {
    pub ticket: Delivery,
    pub bytes: &'a [u8],
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
