//! Bounded direct pipe endpoints. The reactor owns every endpoint, pending
//! write, read buffer and retention cursor. No per-pipe worker or disk spool.
use crate::{
    retention::{self, Append, Capture, Channel, Delivery, End, Gap, Overflow, Read, Retention},
    spec::{Route, Spec},
    wire::*,
};
use bytes::Bytes;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    fs::File,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Sleep, sleep},
};

#[cfg(target_os = "linux")]
type Reader = tokio::net::unix::pipe::Receiver;
#[cfg(target_os = "linux")]
type Writer = tokio::net::unix::pipe::Sender;
#[cfg(windows)]
type Reader = tokio::net::windows::named_pipe::NamedPipeServer;
#[cfg(windows)]
type Writer = Reader;

// The Windows child gets a synchronous handle, while the owner uses an
// overlapped endpoint. Same-process peer verification precedes acquisition.
#[cfg(windows)]
async fn pair(read: bool) -> io::Result<(Reader, File)> {
    use std::{fs::OpenOptions, os::windows::io::AsRawHandle};
    let random = crate::random()?;
    let nonce = u128::from_le_bytes(random[..16].try_into().expect("16-byte nonce"));
    let name = format!(r"\\.\pipe\sub-direct-{nonce:032x}");
    let server = tokio::net::windows::named_pipe::ServerOptions::new()
        .first_pipe_instance(true)
        .max_instances(1)
        .access_inbound(read)
        .access_outbound(!read)
        .reject_remote_clients(true)
        .create(&name)?;
    let child = OpenOptions::new().read(!read).write(read).open(name)?;
    server.connect().await?;
    let mut peer = 0;
    // SAFETY: server remains live and the output PID is writable.
    if unsafe {
        windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId(
            server.as_raw_handle(),
            &mut peer,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    if peer != std::process::id() {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok((server, child))
}
#[cfg(windows)]
async fn input_pair() -> io::Result<(Writer, File)> {
    pair(false).await
}
#[cfg(windows)]
async fn output_pair() -> io::Result<(Reader, File)> {
    pair(true).await
}
#[cfg(target_os = "linux")]
async fn input_pair() -> io::Result<(Writer, File)> {
    let (w, r) = tokio::net::unix::pipe::pipe()?;
    Ok((w, r.into_blocking_fd()?.into()))
}
#[cfg(target_os = "linux")]
async fn output_pair() -> io::Result<(Reader, File)> {
    let (w, r) = tokio::net::unix::pipe::pipe()?;
    Ok((r, w.into_blocking_fd()?.into()))
}

// Reserve the OUTPUT channel and cursor prefix in the reusable read buffer.
const OUTPUT_PREFIX: usize = 9;
const CHANNELS: [Channel; 2] = [Channel::Stdout, Channel::Stderr];
fn name(ch: Channel) -> &'static str {
    match ch {
        Channel::Stdout => "stdout",
        Channel::Stderr => "stderr",
    }
}
fn channel(code: u8) -> Channel {
    match code {
        1 => Channel::Stdout,
        2 => Channel::Stderr,
        _ => unreachable!("validated pipe channel"),
    }
}
fn cursor(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}
fn retention_error(e: retention::Error) -> io::Error {
    io::Error::other(format!("retention: {e:?}"))
}
fn end_value(end: End) -> (&'static str, Option<&'static str>) {
    match end {
        End::Eof => ("eof", None),
        End::ReadFailure => ("truncated", Some("read_failure")),
        End::DrainExpired => ("truncated", Some("drain_timeout")),
    }
}
fn gap_value(gap: Gap) -> &'static str {
    match gap {
        Gap::Acknowledged => "acknowledged",
        Gap::DropOldest => "drop_oldest",
        Gap::OutputQuota => "output_quota",
    }
}

use sub_core::input::{Completion, Cursor, Input, Operation, Receipt, Refusal};
fn receipt(r: Receipt) -> Value {
    let state = match r.state {
        Completion::Pending => "accepted",
        Completion::Written => "written",
        Completion::Partial => "partial",
        Completion::Unknown => "unknown",
    };
    json!({"op_id":format!("{:032x}",u128::from_be_bytes(r.op.0)),"input_offset":r.offset.0.to_string(),
        "accepted_bytes":r.len,"written_bytes":r.written,"completion_unconfirmed":r.state==Completion::Unknown,"state":state})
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
    retention: Retention,
    scratch: Vec<u8>,
    write: Option<Bytes>,
    input: Input,
    turn: usize,
    drain_duration: Duration,
    drain: Option<Pin<Box<Sleep>>>,
}
impl Pipes {
    pub async fn prepare(spec: &Spec) -> io::Result<(Self, [File; 3])> {
        if spec.terminal.is_some() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let null = if cfg!(windows) { "NUL" } else { "/dev/null" };
        let layout = spec.layout();
        let capture = Capture::Pipes {
            stdout: layout.stdout,
            stderr: layout.stderr == Route::Capture,
        };
        let policy = match spec.overflow.as_str() {
            "block" => Overflow::Block,
            "drop_oldest" => Overflow::DropOldest,
            _ => Overflow::Terminate,
        };
        let retention =
            Retention::new(capture, spec.output_bytes as usize, policy).map_err(retention_error)?;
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
            Route::Capture => {
                let (r, f) = output_pair().await?;
                (Some(r), f)
            }
            Route::Merge => (None, output.try_clone()?),
            Route::Discard => (None, File::options().write(true).open(null)?),
        };
        Ok((
            Self {
                writer,
                readers: [stdout, stderr],
                retention,
                scratch: vec![
                    0;
                    if layout.stdout || layout.stderr == Route::Capture {
                        OUTPUT_PREFIX + retention::CHUNK
                    } else {
                        0
                    }
                ],
                write: None,
                input: Input::default(),
                turn: 0,
                drain_duration: Duration::from_millis(spec.drain_timeout_ms),
                drain: None,
            },
            [input, output, error],
        ))
    }
    pub fn stop_input(&mut self) {
        self.writer = None;
        self.write = None;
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
        self.readers[index] = None;
        self.retention
            .finish(CHANNELS[index], reason)
            .map_err(retention_error)?;
        if self.readers.iter().all(Option::is_none) {
            self.drain = None;
        }
        Ok(())
    }
    // Poll at most one completed native action per turn. Rotate between
    // input and the two outputs; full block credit parks only the readers.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Progress>> {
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
                                self.writer = None;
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
    pub fn streams(&self) -> Value {
        let mut streams = serde_json::Map::new();
        for ch in CHANNELS {
            if let Ok(s) = self.retention.summary(ch) {
                streams.insert(name(ch).into(),json!({"earliest":s.earliest.to_string(),"next":s.next.to_string(),"ack":s.ack.to_string(),"retained_end":s.retained_end.to_string(),"closed":s.end.is_some(),"complete":s.complete(),"dropped_oldest":s.dropped_oldest,"discarded":s.discarded,"end":s.end.map(|e|end_value(e).0),"reason":s.end.and_then(|e|end_value(e).1)}));
            }
        }
        Value::Object(streams)
    }
    pub fn status(&self, op: &str) -> Option<Value> {
        let id = u128::from_str_radix(op, 16).ok()?;
        self.input.status(Operation(id.to_be_bytes())).map(receipt)
    }
    pub fn write(&mut self, f: &Frame, start_op: Option<&str>) -> io::Result<Bytes> {
        let p = f.payload();
        let op = Operation(p[..16].try_into().map_err(|_| invalid())?);
        if start_op.and_then(|s| u128::from_str_radix(s, 16).ok())
            == Some(u128::from_be_bytes(op.0))
        {
            return f.reply_error("invalid_spec", "write", "operation_conflict");
        }
        let offset = Cursor(cursor(&p[16..24]));
        let data = &p[24..];
        match self.input.admit(
            op,
            offset,
            data.len(),
            Sha256::digest(data).into(),
            self.writer.is_some(),
        ) {
            Ok((r, fresh)) => {
                if fresh {
                    self.write = Some(Bytes::copy_from_slice(data));
                }
                reply(f, receipt(r))
            }
            Err(Refusal::Conflict) => f.reply_error("invalid_spec", "write", "operation_conflict"),
            Err(Refusal::Expired) => f.reply_error("operation_expired", "write", "old_offset"),
            Err(Refusal::Offset) => f.reply_error("invalid_spec", "write", "offset"),
            Err(Refusal::Closed) => f.reply_error("stdin_closed", "write", "closed"),
            Err(Refusal::Busy) => busy(f, "write"),
        }
    }
    pub fn close(&mut self, f: &Frame) -> io::Result<Bytes> {
        if !f.value()?.as_object().is_some_and(|m| m.is_empty()) {
            return f.reply_error("invalid_spec", "close_stdin", "state_request");
        }
        self.input.close();
        if self.write.is_none() {
            self.writer = None;
        }
        reply(
            f,
            json!({"stdin_close_requested":self.input.closing(),"stdin_closed":self.writer.is_none(),"accepted_input":self.input.offsets().0.to_string()}),
        )
    }
    pub fn credit(&mut self, f: &Frame, tx: &mut Outbox) -> io::Result<()> {
        let p = f.payload();
        let ch = channel(p[0]);
        let from = cursor(&p[1..9]);
        let credit = u32::from_be_bytes(p[9..13].try_into().unwrap()) as usize;
        let data = self.scratch.get_mut(OUTPUT_PREFIX..).unwrap_or_default();
        let ticket = match self.retention.prepare(ch, from, credit, data) {
            Ok(Some(ticket)) => ticket,
            Ok(None) | Err(retention::Error::Busy) => return tx.push(busy(f, "read")?, None),
            Err(retention::Error::Invalid | retention::Error::Absent) => {
                return tx.push(
                    f.reply_error("invalid_spec", "read", "channel_or_cursor")?,
                    None,
                );
            }
            Err(e) => return Err(retention_error(e)),
        };
        let packet = match ticket.read {
            Read::Data { from, to } => {
                let body = &mut self.scratch[..OUTPUT_PREFIX + (to - from) as usize];
                body[..OUTPUT_PREFIX].copy_from_slice(&p[..OUTPUT_PREFIX]);
                Frame::encode_context(OUTPUT, f.request, f.epoch, body, f.context())?
            }
            Read::Gap { from, to, reason } => f.respond(GAP, f.epoch,
                json!({"channel":name(ch),"from":from.to_string(),"to":to.to_string(),"reason":gap_value(reason)}),
            )?,
            Read::End { at, status } => {
                let (status, reason) = end_value(status);
                f.respond(STREAM_END, f.epoch,
                    json!({"channel":name(ch),"next_offset":at.to_string(),"status":status,"reason":reason}),
                )?
            }
        };
        tx.push(packet, Some(ticket))
    }
    pub fn retire_attachment(&mut self) {
        self.retention.retire_attachment();
    }
    pub fn settle(&mut self, ticket: Delivery) -> io::Result<()> {
        self.retention.settle(ticket, true).map_err(retention_error)
    }
    pub fn ack(&mut self, f: &Frame, terminal: bool) -> io::Result<(Bytes, bool)> {
        let p = f.payload();
        let through = cursor(&p[1..]);
        let Ok(advanced) = self.retention.acknowledge(channel(p[0]), through) else {
            return Ok((
                f.reply_error("invalid_spec", "ack", "undelivered_cursor")?,
                false,
            ));
        };
        let mut value = json!({"channel":name(channel(p[0])),"ack":through.to_string()});
        if terminal {
            value["terminal_retained_bytes"] = json!(self.retained());
        }
        Ok((reply(f, value)?, advanced))
    }
}

pub fn packet(kind: u8, req: u64, epoch: u64, value: Value) -> io::Result<Bytes> {
    Frame::encode(
        kind,
        req,
        epoch,
        &serde_json::to_vec(&value).map_err(io::Error::other)?,
    )
}
pub fn reply(f: &Frame, value: Value) -> io::Result<Bytes> {
    f.respond(REPLY, f.epoch, json!({"status":"ok","result":value}))
}
fn busy(f: &Frame, stage: &str) -> io::Result<Bytes> {
    f.respond(
        REPLY,
        f.epoch,
        json!({"status":"error","error":{"code":"busy","stage":stage,"retry":"safe","detail":{}}}),
    )
}

// One bounded FIFO of already constructed frames; one frame in the sink.
// The read's exact delivery ticket settles only after its frame flush. A
// stalled writer cannot suspend the command reader or native pipe reactor.
use futures_util::Sink;
const OUT_LIMIT: usize = 512 * 1024;
const OUT_FRAMES: usize = 32;
struct Queued {
    deadline: tokio::time::Instant,
    bytes: Bytes,
    ticket: Option<Delivery>,
}
#[derive(Debug)]
pub struct OutboxFull;
impl std::fmt::Display for OutboxFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("bounded transport queue saturated")
    }
}
impl std::error::Error for OutboxFull {}

#[derive(Default)]
pub struct Outbox {
    #[cfg(any(test, feature = "test-probes"))]
    pub stalled_since: Option<std::time::Instant>,
    queue: VecDeque<Queued>,
    flight: Option<(usize, Option<Delivery>)>,
    bytes: usize,
    timer: Option<Pin<Box<Sleep>>>,
}
impl Outbox {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn push(&mut self, bytes: Bytes, ticket: Option<Delivery>) -> io::Result<()> {
        if self.bytes + bytes.len() > OUT_LIMIT
            || self.queue.len() + self.flight.is_some() as usize >= OUT_FRAMES
        {
            return Err(io::Error::other(OutboxFull));
        }
        self.bytes += bytes.len();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        self.queue.push_back(Queued {
            bytes,
            ticket,
            deadline,
        });
        if self.timer.is_none() {
            self.timer = Some(Box::pin(tokio::time::sleep_until(deadline)));
        }
        Ok(())
    }
    pub fn poll(
        &mut self,
        cx: &mut Context<'_>,
        out: &mut (impl Sink<Bytes, Error = io::Error> + Unpin),
    ) -> Poll<io::Result<Option<Delivery>>> {
        if self
            .timer
            .as_mut()
            .is_some_and(|t| t.as_mut().poll(cx).is_ready())
        {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        if self.flight.is_none() {
            if self.queue.is_empty() {
                return Poll::Pending;
            }
            match Pin::new(&mut *out).poll_ready(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result?,
            }
            let q = self.queue.pop_front().unwrap();
            let n = q.bytes.len();
            Pin::new(&mut *out).start_send(q.bytes)?;
            self.flight = Some((n, q.ticket));
        }
        match Pin::new(out).poll_flush(cx) {
            Poll::Pending => {
                #[cfg(any(test, feature = "test-probes"))]
                self.stalled_since
                    .get_or_insert_with(std::time::Instant::now);
                Poll::Pending
            }
            Poll::Ready(result) => {
                #[cfg(any(test, feature = "test-probes"))]
                {
                    self.stalled_since = None;
                }
                result?;
                let (n, ticket) = self.flight.take().unwrap();
                self.bytes -= n;
                // Flushing earlier frames never extends an accepted obligation.
                if let Some(next) = self.queue.front() {
                    self.timer.as_mut().unwrap().as_mut().reset(next.deadline);
                } else {
                    self.timer = None;
                }
                Poll::Ready(Ok(ticket))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flushing_one_frame_preserves_the_next_deadline() -> io::Result<()> {
        use futures_util::SinkExt;
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(async {
                let mut outbox = Outbox::new();
                outbox.push(Bytes::from_static(b"a"), None)?;
                outbox.push(Bytes::from_static(b"b"), None)?;
                // Give the queued frame a distinct deadline without a wall clock delay.
                let next = outbox.queue[1].deadline - Duration::from_secs(2);
                outbox.queue[1].deadline = next;
                let mut sink = futures_util::sink::drain().sink_map_err(|never| match never {});
                std::future::poll_fn(|cx| outbox.poll(cx, &mut sink)).await?;
                assert_eq!(outbox.timer.unwrap().deadline(), next);
                Ok(())
            })
    }

    #[test]
    fn retirement_preserves_operation_history_and_expired_offset() -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let spec = Spec {
                    detach_policy: None,
                    lease_ms: None,
                    executable: String::new(),
                    args: Vec::new(),
                    cwd: String::new(),
                    env: Default::default(),
                    containment: crate::spec::Containment::Root,
                    stdin: crate::spec::Stdin::Pipe,
                    stdout: crate::spec::Stdout::Discard,
                    stderr: Route::Discard,
                    deadline_ms: None,
                    idle_timeout_ms: None,
                    drain_timeout_ms: 1000,
                    terminal: None,
                    required_capabilities: Vec::new(),
                    overflow: "block".into(),
                    output_bytes: 0,
                    retention_ms: 1000,
                    cancel_plan: vec![("kill".into(), 0)],
                };
                let (mut pipes, _child_ends) = Pipes::prepare(&spec).await?;
                // Seed a full history of completed one-byte effects, rather than
                // doing 4096 unrelated real writes merely to reach the bound.
                // Admission/eviction of the next write uses the production path.
                use sub_core::input::HISTORY;
                for i in 0..HISTORY {
                    let op = Operation((i as u128).to_be_bytes());
                    pipes
                        .input
                        .admit(op, Cursor(i as u64), 1, Sha256::digest(b"x").into(), true)
                        .unwrap();
                    pipes.input.advance(op, 1).unwrap();
                }
                let mut payload = vec![0xff; 16];
                payload.extend_from_slice(&(HISTORY as u64).to_be_bytes());
                payload.push(b'x');
                let accepted = Frame::decode(Frame::encode(WRITE, 2, 1, &payload)?)?;
                let receipt = Frame::decode(pipes.write(&accepted, None)?)?;
                assert_eq!(receipt.value()?["result"]["state"], "accepted");
                assert!(pipes.status(&"00".repeat(16)).is_none());
                let known = pipes.status(&"ff".repeat(16)).unwrap();
                pipes.retire_attachment();
                assert_eq!(pipes.status(&"ff".repeat(16)), Some(known.clone()));
                assert_eq!(
                    pipes.input_status(),
                    (HISTORY as u64 + 1, HISTORY as u64, false)
                );
                assert_eq!(pipes.write.as_deref(), Some(&b"x"[..]));
                let retry = Frame::decode(Frame::encode(WRITE, 2, 2, &payload)?)?;
                let receipt = Frame::decode(pipes.write(&retry, None)?)?;
                assert_eq!(receipt.value()?["result"], known);
                payload[24] = b'y';
                let conflict = Frame::decode(Frame::encode(WRITE, 3, 2, &payload)?)?;
                let receipt = Frame::decode(pipes.write(&conflict, None)?)?;
                let error = &receipt.value()?["error"];
                assert_eq!(error["code"], "invalid_spec");
                assert_eq!(error["detail"]["reason"], "operation_conflict");
                payload[24] = b'x';
                payload[..24].fill(0);
                let expired = Frame::decode(Frame::encode(WRITE, 4, 2, &payload)?)?;
                let receipt = Frame::decode(pipes.write(&expired, None)?)?;
                assert_eq!(receipt.value()?["error"]["code"], "operation_expired");
                // Eviction protects the old offset, not the ID at a fresh offset.
                assert!(pipes.input.status(Operation([0; 16])).is_none());
                pipes.input.advance(Operation([0xff; 16]), 1).unwrap();
                let next = Cursor(HISTORY as u64 + 1);
                let (_, fresh) = pipes
                    .input
                    .admit(
                        Operation([0; 16]),
                        next,
                        1,
                        Sha256::digest(b"y").into(),
                        true,
                    )
                    .unwrap();
                assert!(fresh);
                Ok(())
            })
    }
}
