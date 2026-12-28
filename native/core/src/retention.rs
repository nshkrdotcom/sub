//! Direct retention: one byte budget, bounded pages, and attachment-local delivery.
//! The owner charges external read and frame buffers separately. No I/O or worker here.
use alloc::{collections::VecDeque, vec::Vec};
use core::mem::size_of;

pub const MAX_RETAINED: usize = 64 * 1024 * 1024;
pub use crate::CHUNK;
pub const MAX_CREDIT: usize = 2 * CHUNK;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Stdout,
    Stderr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Capture {
    Pipes { stdout: bool, stderr: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overflow {
    Block,
    DropOldest,
    Terminate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Absent,
    Closed,
    Busy,
    Exhausted,
    Allocation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Append {
    Retained,
    DroppedOldest,
    /// No state changed; the caller still owns the entire charged input.
    Blocked,
    /// First quota failure. Request stop without replacing a previous decision.
    QuotaExceeded,
    Discarded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gap {
    Acknowledged,
    DropOldest,
    OutputQuota,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    Eof,
    ReadFailure,
    DrainExpired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    Data { from: u64, to: u64 },
    Gap { from: u64, to: u64, reason: Gap },
    End { at: u64, status: End },
}

/// A single prepared reply. Settle only after submission to the fenced peer;
/// abort on failure. The caller owns the bounded frame until then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivery {
    channel: Channel,
    ticket: u64,
    pub read: Read,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Summary {
    pub earliest: u64,
    pub retained_end: u64,
    pub next: u64,
    pub ack: u64,
    pub dropped_oldest: bool,
    pub discarded: bool,
    pub end: Option<End>,
}

impl Summary {
    pub fn complete(self) -> bool {
        self.end == Some(End::Eof) && !self.dropped_oldest && !self.discarded
    }
}

#[derive(Default)]
struct Stream {
    pages: VecDeque<Vec<u8>>,
    // Offset of the first page, even when its prefix has been logically trimmed.
    origin: u64,
    summary: Summary,
    delivered: u64,
    pending: Option<Delivery>,
}

impl Stream {
    fn len(&self) -> usize {
        (self.summary.retained_end - self.summary.earliest) as usize
    }

    fn trim(&mut self, through: u64) {
        let through = through.clamp(self.summary.earliest, self.summary.retained_end);
        self.summary.earliest = through;
        while let Some(page) = self.pages.front() {
            let end = self.origin + page.len() as u64;
            if end > through {
                break;
            }
            self.pages.pop_front();
            self.origin = end;
        }
    }

    fn tail_space(&self, page_size: usize) -> usize {
        self.pages.back().map_or(0, |p| page_size - p.len())
    }

    fn append(&mut self, data: &[u8], page: Option<Vec<u8>>, page_size: usize) {
        if self.pages.is_empty() {
            self.origin = self.summary.retained_end;
        }
        let n = self.tail_space(page_size).min(data.len());
        if n != 0 {
            self.pages.back_mut().unwrap().extend_from_slice(&data[..n]);
        }
        if n < data.len() {
            let mut page = page.expect("reserved page");
            page.extend_from_slice(&data[n..]);
            self.pages.push_back(page);
        }
        self.summary.retained_end += data.len() as u64;
        self.summary.next = self.summary.retained_end;
    }

    fn copy(&self, cursor: u64, mut out: &mut [u8], page_size: usize) {
        let offset = (cursor - self.origin) as usize;
        let mut index = offset / page_size;
        let mut start = offset % page_size;
        while !out.is_empty() {
            let page = &self.pages[index];
            let n = (page.len() - start).min(out.len());
            out[..n].copy_from_slice(&page[start..start + n]);
            out = &mut out[n..];
            index += 1;
            start = 0;
        }
    }
}

pub struct Retention {
    streams: [Option<Stream>; 2],
    limit: usize,
    page_size: usize,
    policy: Overflow,
    cancel_drain: bool,
    discarding: bool,
    ticket: u64,
}

impl Channel {
    fn index(self) -> usize {
        match self {
            Self::Stdout => 0,
            Self::Stderr => 1,
        }
    }
}

impl Retention {
    pub fn new(capture: Capture, limit: usize, policy: Overflow) -> Result<Self, Error> {
        let Capture::Pipes { stdout, stderr } = capture;
        let present = [stdout, stderr];
        if limit > MAX_RETAINED || (limit == 0) == (stdout || stderr) {
            return Err(Error::Invalid);
        }
        let page_size = limit.clamp(1, CHUNK);
        let mut streams = [None, None];
        for (slot, present) in streams.iter_mut().zip(present) {
            if present {
                let mut stream = Stream::default();
                // One partial page at each end, no descriptor growth in append.
                stream
                    .pages
                    .try_reserve_exact(limit.div_ceil(page_size) + 2)
                    .map_err(|_| Error::Allocation)?;
                *slot = Some(stream);
            }
        }
        Ok(Self {
            streams,
            limit,
            page_size,
            policy,
            cancel_drain: false,
            discarding: false,
            ticket: 0,
        })
    }

    fn stream(&self, channel: Channel) -> Result<&Stream, Error> {
        self.streams[channel.index()].as_ref().ok_or(Error::Absent)
    }

    fn stream_mut(&mut self, channel: Channel) -> Result<&mut Stream, Error> {
        self.streams[channel.index()].as_mut().ok_or(Error::Absent)
    }

    pub fn summary(&self, channel: Channel) -> Result<Summary, Error> {
        Ok(self.stream(channel)?.summary)
    }

    pub fn retained(&self) -> usize {
        self.streams.iter().flatten().map(Stream::len).sum()
    }

    /// Heap capacity charged even after a partial ACK, excluding allocator
    /// bookkeeping, the inline owner, and the separately charged I/O buffers.
    pub fn allocated(&self) -> usize {
        self.streams
            .iter()
            .flatten()
            .map(|s| s.pages.len() * self.page_size + s.pages.capacity() * size_of::<Vec<u8>>())
            .sum()
    }

    /// Maximum post-commit charge plus one reserved page before a drop/append.
    pub fn allocation_bound(&self) -> usize {
        let descriptors: usize = self
            .streams
            .iter()
            .flatten()
            .map(|s| s.pages.capacity() * size_of::<Vec<u8>>())
            .sum();
        self.limit + (2 * self.streams.iter().flatten().count() + 1) * self.page_size + descriptors
    }

    /// A block-policy owner must not read more than available shared credit,
    /// except into its own separately charged pending buffer. No other policy
    /// needs to park a pipe for quota. EOF at full block credit is not yet known.
    pub fn read_allowance(&self) -> usize {
        if self.policy == Overflow::Block && !self.cancel_drain && !self.discarding {
            (self.limit - self.retained()).min(CHUNK)
        } else {
            CHUNK
        }
    }

    pub fn begin_cancel_drain(&mut self) {
        self.cancel_drain = true;
    }

    pub fn append(&mut self, channel: Channel, data: &[u8]) -> Result<Append, Error> {
        let stream = self.stream(channel)?;
        if stream.summary.end.is_some() {
            return Err(Error::Closed);
        }
        if data.is_empty() || data.len() > CHUNK {
            return Err(Error::Invalid);
        }
        let next = stream
            .summary
            .next
            .checked_add(data.len() as u64)
            .ok_or(Error::Exhausted)?;
        let exceeds = self.retained() + data.len() > self.limit;
        if self.discarding || (exceeds && self.policy != Overflow::DropOldest) {
            if !self.discarding && self.policy == Overflow::Block && !self.cancel_drain {
                return Ok(Append::Blocked);
            }
            let notify = !self.discarding && self.policy == Overflow::Terminate;
            self.discarding = true;
            let stream = self.stream_mut(channel)?;
            stream.summary.next = next;
            stream.summary.discarded = true;
            return Ok(if notify {
                Append::QuotaExceeded
            } else {
                Append::Discarded
            });
        }

        // Plan eviction without mutating cursors or freeing data. At most two
        // nonempty streams; take the largest first, breaking ties by channel.
        let skip = data.len().saturating_sub(self.limit);
        let data = &data[skip..];
        let mut lengths = self
            .streams
            .each_ref()
            .map(|s| s.as_ref().map_or(0, Stream::len));
        let mut trims = [0; 2];
        let mut excess = (self.retained() + data.len()).saturating_sub(self.limit);
        while excess != 0 {
            let victim = (0..2).max_by_key(|&i| lengths[i]).unwrap();
            let n = lengths[victim].min(excess);
            trims[victim] = n;
            lengths[victim] -= n;
            excess -= n;
        }
        // Allocate before applying the plan; a failed reservation changes no facts.
        let tail = if lengths[channel.index()] == 0 {
            0
        } else {
            stream.tail_space(self.page_size)
        };
        let page = if tail < data.len() {
            let mut page = Vec::new();
            page.try_reserve_exact(self.page_size)
                .map_err(|_| Error::Allocation)?;
            if page.capacity() != self.page_size {
                return Err(Error::Allocation);
            }
            Some(page)
        } else {
            None
        };
        for (slot, trim) in self.streams.iter_mut().zip(trims) {
            if trim != 0 {
                let stream = slot.as_mut().unwrap();
                stream.trim(stream.summary.earliest + trim as u64);
                stream.summary.dropped_oldest = true;
            }
        }
        let page_size = self.page_size;
        let stream = self.stream_mut(channel)?;
        if skip != 0 {
            // An oversized chunk consumes the whole budget, so all old data
            // has been evicted. Preserve the absolute offset of its kept suffix.
            stream.summary.earliest += skip as u64;
            stream.summary.retained_end += skip as u64;
            stream.summary.dropped_oldest = true;
        }
        stream.append(data, page, page_size);
        debug_assert_eq!(stream.summary.next, next);
        debug_assert!(self.retained() <= self.limit);
        Ok(if exceeds {
            Append::DroppedOldest
        } else {
            Append::Retained
        })
    }

    /// Freeze the terminal observation, without inventing bytes in an unread tail.
    pub fn finish(&mut self, channel: Channel, end: End) -> Result<(), Error> {
        let stream = self.stream_mut(channel)?;
        match stream.summary.end {
            Some(previous) if previous != end => Err(Error::Closed),
            _ => {
                stream.summary.end = Some(end);
                Ok(())
            }
        }
    }

    /// One bounded reply per grant. None means no bytes/end are available yet.
    /// Data uses caller-owned storage; gaps and end consume no data credit.
    pub fn prepare(
        &mut self,
        channel: Channel,
        cursor: u64,
        credit: usize,
        out: &mut [u8],
    ) -> Result<Option<Delivery>, Error> {
        let stream = self.stream(channel)?;
        if stream.pending.is_some() {
            return Err(Error::Busy);
        }
        let s = stream.summary;
        if !(1..=MAX_CREDIT).contains(&credit)
            || cursor.checked_add(credit as u64).is_none()
            || cursor > s.next
        {
            return Err(Error::Invalid);
        }
        let read = if cursor < s.ack {
            Read::Gap {
                from: cursor,
                to: s.ack,
                reason: Gap::Acknowledged,
            }
        } else if cursor < s.earliest {
            Read::Gap {
                from: cursor,
                to: s.earliest,
                reason: Gap::DropOldest,
            }
        } else if cursor < s.retained_end {
            let n = (s.retained_end - cursor).min(credit.min(CHUNK) as u64) as usize;
            if out.len() < n {
                return Err(Error::Invalid);
            }
            stream.copy(cursor, &mut out[..n], self.page_size);
            Read::Data {
                from: cursor,
                to: cursor + n as u64,
            }
        } else if cursor < s.next {
            Read::Gap {
                from: cursor,
                to: s.next,
                reason: Gap::OutputQuota,
            }
        } else if let Some(status) = s.end {
            Read::End { at: cursor, status }
        } else {
            return Ok(None);
        };
        self.ticket = self.ticket.checked_add(1).ok_or(Error::Exhausted)?;
        let delivery = Delivery {
            channel,
            ticket: self.ticket,
            read,
        };
        self.stream_mut(channel)?.pending = Some(delivery);
        Ok(Some(delivery))
    }

    /// Only this exact prepared reply may settle. A stale completion cannot
    /// advance the delivery high-water mark or clear a newer reply.
    pub fn settle(&mut self, delivery: Delivery, submitted: bool) -> Result<(), Error> {
        let stream = self.stream_mut(delivery.channel)?;
        if stream.pending != Some(delivery) {
            return Err(Error::Invalid);
        }
        stream.pending = None;
        if submitted {
            match delivery.read {
                Read::Data { from, to } | Read::Gap { from, to, .. }
                    if from <= stream.delivered =>
                {
                    stream.delivered = stream.delivered.max(to);
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Revoke the departing attachment's delivery rights. The confirmed ACK,
    /// retained bytes, gaps, terminal facts and monotonic ticket source survive.
    pub fn retire_attachment(&mut self) {
        for stream in self.streams.iter_mut().flatten() {
            stream.pending = None;
            stream.delivered = stream.summary.ack;
        }
    }

    /// True only when this acknowledgement advances the channel.
    pub fn acknowledge(&mut self, channel: Channel, cursor: u64) -> Result<bool, Error> {
        let stream = self.stream_mut(channel)?;
        if cursor < stream.summary.ack || cursor > stream.delivered {
            return Err(Error::Invalid);
        }
        if cursor == stream.summary.ack {
            return Ok(false);
        }
        stream.summary.ack = cursor;
        stream.trim(cursor);
        // ACK may also cover a delivered discarded-tail gap. Keep the empty
        // retained interval at the acknowledged cursor, without inventing bytes.
        if cursor > stream.summary.retained_end {
            stream.summary.earliest = cursor;
            stream.summary.retained_end = cursor;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Channel::{Stderr, Stdout};

    #[test]
    fn retirement_preserves_bytes_and_revokes_every_delivery_right() {
        let mut r = Retention::new(
            Capture::Pipes {
                stdout: true,
                stderr: true,
            },
            12,
            Overflow::Block,
        )
        .unwrap();
        let mut out = [0; 8];
        r.append(Stdout, b"abcdef").unwrap();
        r.append(Stderr, b"XYZ").unwrap();
        let flushed = r.prepare(Stdout, 0, 4, &mut out).unwrap().unwrap();
        r.settle(flushed, true).unwrap();
        r.acknowledge(Stdout, 2).unwrap();
        let before = (r.retained(), r.allocated(), r.read_allowance());
        r.acknowledge(Stdout, 2).unwrap();
        assert_eq!(before, (r.retained(), r.allocated(), r.read_allowance()));
        assert_eq!(r.acknowledge(Stdout, 1), Err(Error::Invalid));
        let old_out = r.prepare(Stdout, 2, 4, &mut out).unwrap().unwrap();
        let old_err = r.prepare(Stderr, 0, 3, &mut out).unwrap().unwrap();
        // The old connection really has both pending tickets and flushed
        // eligibility beyond ACK before retirement. These are H's semantics.
        assert_eq!(r.stream(Stdout).unwrap().delivered, 4);
        assert_eq!(r.stream(Stdout).unwrap().pending, Some(old_out));
        assert_eq!(r.stream(Stderr).unwrap().pending, Some(old_err));
        let facts = (
            r.summary(Stdout),
            r.summary(Stderr),
            r.retained(),
            r.allocated(),
            r.read_allowance(),
        );
        r.retire_attachment();
        r.retire_attachment();
        assert_eq!(
            facts,
            (
                r.summary(Stdout),
                r.summary(Stderr),
                r.retained(),
                r.allocated(),
                r.read_allowance()
            )
        );
        assert_eq!(r.acknowledge(Stdout, 4), Err(Error::Invalid));
        assert_eq!(r.acknowledge(Stderr, 1), Err(Error::Invalid));
        let new_out = r.prepare(Stdout, 2, 4, &mut out).unwrap().unwrap();
        assert_eq!(&out[..4], b"cdef");
        let new_err = r.prepare(Stderr, 0, 3, &mut out).unwrap().unwrap();
        assert_eq!(&out[..3], b"XYZ");
        assert!(old_err.ticket < new_out.ticket && new_out.ticket < new_err.ticket);
        for (stale, ch) in [(flushed, Stdout), (old_out, Stdout), (old_err, Stderr)] {
            for submitted in [true, false] {
                assert_eq!(r.settle(stale, submitted), Err(Error::Invalid));
                assert_eq!(r.prepare(ch, 2, 1, &mut out), Err(Error::Busy));
            }
        }
        r.settle(new_out, true).unwrap();
        r.settle(new_err, true).unwrap();
        r.acknowledge(Stdout, 6).unwrap();
        r.acknowledge(Stderr, 3).unwrap();
        assert_eq!(r.retained(), 0);
    }

    #[test]
    fn retirement_preserves_gap_eof_and_absent_channel() {
        let mut r = Retention::new(
            Capture::Pipes {
                stdout: true,
                stderr: false,
            },
            4,
            Overflow::DropOldest,
        )
        .unwrap();
        r.append(Stdout, b"abcdef").unwrap();
        r.finish(Stdout, End::Eof).unwrap();
        let mut out = [0; 4];
        let gap = r.prepare(Stdout, 0, 4, &mut out).unwrap().unwrap();
        assert_eq!(
            gap.read,
            Read::Gap {
                from: 0,
                to: 2,
                reason: Gap::DropOldest
            }
        );
        r.settle(gap, true).unwrap();
        let before = r.summary(Stdout).unwrap();
        let end = r.prepare(Stdout, 6, 1, &mut out).unwrap().unwrap();
        assert_eq!(
            end.read,
            Read::End {
                at: 6,
                status: End::Eof
            }
        );
        r.retire_attachment();
        assert_eq!(r.summary(Stdout).unwrap(), before);
        assert_eq!(r.summary(Stderr), Err(Error::Absent));
        assert_eq!(r.acknowledge(Stdout, 2), Err(Error::Invalid));
        let replay = r.prepare(Stdout, 0, 4, &mut out).unwrap().unwrap();
        assert_eq!(replay.read, gap.read);
        assert_eq!(r.settle(end, true), Err(Error::Invalid));
        r.settle(replay, true).unwrap();
        r.acknowledge(Stdout, 2).unwrap();
        let bytes = r.prepare(Stdout, 2, 4, &mut out).unwrap().unwrap();
        assert_eq!(&out, b"cdef");
        r.settle(bytes, true).unwrap();
        r.acknowledge(Stdout, 6).unwrap();
        let eof = r.prepare(Stdout, 6, 1, &mut out).unwrap().unwrap();
        assert_eq!(eof.read, end.read);
        r.settle(eof, true).unwrap();
        r.retire_attachment(); // no pending ticket, EOF remains immutable
        assert_eq!(r.summary(Stdout).unwrap().end, Some(End::Eof));
        assert_eq!(r.retained(), 0);
    }
}
