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
}
