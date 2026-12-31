//! Attachment FIFO and correlated whole-frame flush settlement.
use bytes::Bytes;
use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use sub_core::retention::Delivery;
use tokio::time::Sleep;

// One bounded queue of already constructed frames; one frame in the sink.
// The read's exact delivery ticket settles only after its frame flush. A
// stalled writer cannot suspend the command reader or native pipe reactor.
use futures_util::Sink;
const OUT_LIMIT: usize = 512 * 1024;
const OUT_FRAMES: usize = 32;
struct Queued {
    deadline: tokio::time::Instant,
    bytes: Bytes,
    ticket: Option<Delivery>,
    protected: bool,
    overtake: bool,
}
struct Flight { size: usize, ticket: Option<Delivery>, protected: bool }
#[derive(Debug)]
pub struct OutboxFull;
impl std::fmt::Display for OutboxFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("bounded transport queue saturated")
    }
}
impl std::error::Error for OutboxFull {}

pub struct Outbox {
    #[cfg(any(test, feature = "test-probes"))]
    pub stalled_since: Option<std::time::Instant>,
    queue: VecDeque<Queued>,
    flight: Option<Flight>,
    bytes: usize,
    timer: Option<Pin<Box<Sleep>>>,
    data: bool,
    ordinary_bytes: usize,
    ordinary_frames: usize,
    protected_frames: usize,
}
impl Default for Outbox { fn default() -> Self { Self::new() } }
impl Outbox {
    pub fn new() -> Self {
        Self { queue: VecDeque::new(), flight: None, bytes: 0, timer: None,
            data: false, ordinary_bytes: 0, ordinary_frames: 0, protected_frames: 0,
            #[cfg(any(test, feature = "test-probes"))] stalled_since: None }
    }
    pub fn data() -> Self { Self { data: true, ..Self::new() } }
    pub fn is_empty(&self) -> bool { self.queue.is_empty() && self.flight.is_none() }
    pub fn push(&mut self, bytes: Bytes, ticket: Option<Delivery>) -> io::Result<()> {
        self.enqueue(bytes, ticket, false, false)
    }
    pub fn protected(&mut self, bytes: Bytes) -> io::Result<()> { self.enqueue(bytes, None, true, true) }
    // Commands share a strictly increasing wire sequence. Reserve their
    // protected capacity without moving request N+1 before request N.
    pub fn protected_ordered(&mut self, bytes: Bytes) -> io::Result<()> { self.enqueue(bytes, None, true, false) }
    fn enqueue(&mut self, bytes: Bytes, ticket: Option<Delivery>, protected: bool, overtake: bool) -> io::Result<()> {
        if (!self.data && ticket.is_some()) || (protected && (self.data || bytes.len() > 4096)) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.bytes + bytes.len() > OUT_LIMIT
            || self.queue.len() + self.flight.is_some() as usize >= OUT_FRAMES
            || (!self.data && !protected && (self.ordinary_bytes + bytes.len() > OUT_LIMIT - 16 * 1024 || self.ordinary_frames >= OUT_FRAMES - 4))
            || (protected && self.protected_frames >= 4)
        {
            return Err(io::Error::other(OutboxFull));
        }
        self.bytes += bytes.len();
        if protected { self.protected_frames += 1; }
        else { self.ordinary_bytes += bytes.len(); self.ordinary_frames += 1; }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        self.queue.push_back(Queued {
            bytes,
            ticket,
            deadline,
            protected,
            overtake,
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
            let position = self.queue.iter().position(|item| item.overtake).unwrap_or(0);
            let q = self.queue.remove(position).unwrap();
            let n = q.bytes.len();
            Pin::new(&mut *out).start_send(q.bytes)?;
            self.flight = Some(Flight { size: n, ticket: q.ticket, protected: q.protected });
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
                let flight = self.flight.take().unwrap();
                self.bytes -= flight.size;
                if flight.protected { self.protected_frames -= 1; }
                else { self.ordinary_bytes -= flight.size; self.ordinary_frames -= 1; }
                // Flushing earlier frames never extends an accepted obligation.
                if let Some(end) = self.queue.iter().map(|item| item.deadline).min() {
                    self.timer.as_mut().unwrap().as_mut().reset(end);
                } else {
                    self.timer = None;
                }
                Poll::Ready(Ok(flight.ticket))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Recorder(Vec<Bytes>);
    impl Sink<Bytes> for Recorder {
        type Error=io::Error;
        fn poll_ready(self:Pin<&mut Self>,_:&mut Context<'_>)->Poll<io::Result<()>>{Poll::Ready(Ok(()))}
        fn start_send(mut self:Pin<&mut Self>,bytes:Bytes)->io::Result<()>{self.0.push(bytes);Ok(())}
        fn poll_flush(self:Pin<&mut Self>,_:&mut Context<'_>)->Poll<io::Result<()>>{Poll::Ready(Ok(()))}
        fn poll_close(self:Pin<&mut Self>,_:&mut Context<'_>)->Poll<io::Result<()>>{Poll::Ready(Ok(()))}
    }

    #[test]
    fn protected_command_capacity_preserves_native_request_order()->io::Result<()> {
        tokio::runtime::Builder::new_current_thread().enable_time().build()?.block_on(async {
            let mut queue=Outbox::new();
            for value in 1..=28{queue.push(Bytes::from(vec![value;16*1024]),None)?;}
            assert!(queue.push(Bytes::from_static(b"ordinary overflow"),None).is_err());
            for value in 29..=32{queue.protected_ordered(Bytes::from(vec![value;4096]))?;}
            assert!(queue.protected_ordered(Bytes::from_static(b"protected overflow")).is_err());
            let mut recorder=Recorder(Vec::new());
            while !queue.is_empty(){std::future::poll_fn(|cx|queue.poll(cx,&mut recorder)).await?;}
            assert_eq!(recorder.0.iter().map(|bytes|bytes[0]).collect::<Vec<_>>(),(1..=32).collect::<Vec<_>>());
            assert_eq!((queue.bytes,queue.ordinary_frames,queue.protected_frames),(0,0,0));
            Ok(())
        })
    }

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
}
