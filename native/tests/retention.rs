use sub_native::retention::{
    Append, CHUNK, Capture, Channel, End, Error, Gap, MAX_CREDIT, MAX_RETAINED, Overflow, Read,
    Retention,
};

const OUT: Channel = Channel::Stdout;
const ERR: Channel = Channel::Stderr;
const TERM: Channel = Channel::Terminal;

fn pipes(limit: usize, policy: Overflow) -> Retention {
    Retention::new(
        Capture::Pipes {
            stdout: true,
            stderr: true,
        },
        limit,
        policy,
    )
    .unwrap()
}

fn read(s: &mut Retention, ch: Channel, at: u64, limit: usize, expected: &[u8]) -> Read {
    let mut out = vec![0; limit.min(CHUNK)];
    let reply = s.prepare(ch, at, limit, &mut out).unwrap().unwrap();
    if let Read::Data { from, to } = reply.read {
        assert_eq!(from, at);
        assert_eq!(&out[..(to - from) as usize], expected);
    } else {
        assert!(expected.is_empty());
    }
    s.settle(reply, true).unwrap();
    reply.read
}

#[test]
fn block_shared_quota_partial_ack_and_cancel_drain() {
    let mut s = pipes(8, Overflow::Block);
    assert_eq!(s.append(OUT, b"abcdefgh"), Ok(Append::Retained));
    let before = s.summary(ERR).unwrap();
    assert_eq!(s.append(ERR, b"XY"), Ok(Append::Blocked));
    assert_eq!(s.summary(ERR).unwrap(), before);
    assert_eq!(s.read_allowance(), 0);
    assert_eq!(s.acknowledge(OUT, 1), Err(Error::Invalid));
    assert_eq!(
        read(&mut s, OUT, 0, 4, b"abcd"),
        Read::Data { from: 0, to: 4 }
    );
    s.acknowledge(OUT, 2).unwrap();
    assert_eq!(s.read_allowance(), 2);
    assert_eq!(s.append(ERR, b"XY"), Ok(Append::Retained));
    assert_eq!(s.retained(), 8);
    assert_eq!(
        read(&mut s, OUT, 0, 1, b""),
        Read::Gap {
            from: 0,
            to: 2,
            reason: Gap::Acknowledged,
        }
    );
    read(&mut s, OUT, 2, 8, b"cdefgh");
    read(&mut s, ERR, 0, 8, b"XY");
    s.begin_cancel_drain();
    assert_eq!(s.read_allowance(), CHUNK);
    assert_eq!(s.append(OUT, b"z"), Ok(Append::Discarded));
    assert_eq!(s.append(ERR, b"!"), Ok(Append::Discarded));
    assert_eq!(s.retained(), 8);
    assert_eq!(
        read(&mut s, OUT, 8, 1, b""),
        Read::Gap {
            from: 8,
            to: 9,
            reason: Gap::OutputQuota,
        }
    );
    s.acknowledge(OUT, 9).unwrap();
    assert_eq!(s.retained(), 2);
    assert_eq!(s.summary(OUT).unwrap().next, 9);
    assert_eq!(s.prepare(OUT, 9, 1, &mut [0]), Ok(None));
    s.finish(OUT, End::DrainExpired).unwrap();
    assert_eq!(s.finish(OUT, End::Eof), Err(Error::Closed));
    assert_eq!(
        read(&mut s, OUT, 9, 1, b""),
        Read::End {
            at: 9,
            status: End::DrainExpired
        }
    );
    assert!(!s.summary(OUT).unwrap().complete());
}

#[test]
fn drop_oldest_deterministic_shared_and_oversized() {
    let mut s = pipes(8, Overflow::DropOldest);
    s.append(OUT, b"abcd").unwrap();
    s.append(ERR, b"WXYZ").unwrap();
    // Equal retained sizes: higher channel is evicted first.
    assert_eq!(s.append(OUT, b"12"), Ok(Append::DroppedOldest));
    assert_eq!(
        read(&mut s, ERR, 0, 8, b""),
        Read::Gap {
            from: 0,
            to: 2,
            reason: Gap::DropOldest,
        }
    );
    read(&mut s, ERR, 2, 8, b"YZ");
    read(&mut s, OUT, 0, 8, b"abcd12");
    assert_eq!(s.append(ERR, b"0123456789"), Ok(Append::DroppedOldest));
    assert_eq!(s.retained(), 8);
    assert_eq!(s.summary(OUT).unwrap().earliest, 6);
    assert_eq!(s.summary(ERR).unwrap().earliest, 6);
    assert_eq!(
        read(&mut s, ERR, 4, 1, b""),
        Read::Gap {
            from: 4,
            to: 6,
            reason: Gap::DropOldest,
        }
    );
    read(&mut s, ERR, 6, 8, b"23456789");
    s.acknowledge(ERR, 14).unwrap();
    s.finish(ERR, End::Eof).unwrap();
    assert!(!s.summary(ERR).unwrap().complete());
    assert_eq!(s.retained(), 0);
    assert!(s.allocated() < s.allocation_bound());
}

#[test]
fn terminate_notifies_once_and_keeps_original_prefix() {
    let mut s = pipes(4, Overflow::Terminate);
    s.append(OUT, b"abcd").unwrap();
    assert_eq!(s.append(ERR, b"x"), Ok(Append::QuotaExceeded));
    assert_eq!(s.append(OUT, b"ef"), Ok(Append::Discarded));
    read(&mut s, OUT, 0, 4, b"abcd");
    s.acknowledge(OUT, 4).unwrap();
    assert_eq!(s.append(ERR, b"yz"), Ok(Append::Discarded));
    assert_eq!(s.retained(), 0);
    assert_eq!(
        read(&mut s, ERR, 0, 1, b""),
        Read::Gap {
            from: 0,
            to: 3,
            reason: Gap::OutputQuota,
        }
    );
    s.finish(ERR, End::ReadFailure).unwrap();
    assert_eq!(
        read(&mut s, ERR, 3, 1, b""),
        Read::End {
            at: 3,
            status: End::ReadFailure
        }
    );
    assert_eq!(s.append(ERR, b"!"), Err(Error::Closed));
}

#[test]
fn delivery_is_contiguous_and_settled_exactly_once() {
    let mut s = Retention::new(Capture::Terminal, 32, Overflow::Block).unwrap();
    assert_eq!(s.append(OUT, b"!"), Err(Error::Absent));
    assert_eq!(s.summary(ERR), Err(Error::Absent));
    s.append(TERM, b"abcdef").unwrap();
    let mut buf = [0; 8];
    let late = s.prepare(TERM, 3, 3, &mut buf).unwrap().unwrap();
    assert_eq!(&buf[..3], b"def");
    assert_eq!(s.prepare(TERM, 0, 3, &mut buf), Err(Error::Busy));
    assert_eq!(s.acknowledge(TERM, 6), Err(Error::Invalid));
    s.settle(late, true).unwrap();
    assert_eq!(s.acknowledge(TERM, 6), Err(Error::Invalid));
    let aborted = s.prepare(TERM, 0, 6, &mut buf).unwrap().unwrap();
    s.settle(aborted, false).unwrap();
    assert_eq!(s.acknowledge(TERM, 1), Err(Error::Invalid));
    let again = s.prepare(TERM, 0, 6, &mut buf).unwrap().unwrap();
    assert_eq!(s.settle(aborted, true), Err(Error::Invalid));
    assert_eq!(s.acknowledge(TERM, 1), Err(Error::Invalid));
    s.settle(again, true).unwrap();
    s.acknowledge(TERM, 3).unwrap();
    s.acknowledge(TERM, 3).unwrap();
    assert_eq!(s.acknowledge(TERM, 2), Err(Error::Invalid));
    assert_eq!(s.acknowledge(TERM, 7), Err(Error::Invalid));
    s.acknowledge(TERM, 6).unwrap();
    s.finish(TERM, End::Eof).unwrap();
    assert!(s.summary(TERM).unwrap().complete());
    assert_eq!(s.retained(), 0);
}

#[test]
fn malformed_limits_and_grants_do_not_change_state() {
    for limit in [0, MAX_RETAINED + 1] {
        assert!(matches!(
            Retention::new(Capture::Terminal, limit, Overflow::Block),
            Err(Error::Invalid)
        ));
    }
    let mut s = pipes(2, Overflow::Block);
    let before = s.summary(OUT).unwrap();
    assert_eq!(s.append(OUT, b""), Err(Error::Invalid));
    assert_eq!(s.append(OUT, &vec![0; CHUNK + 1]), Err(Error::Invalid));
    for (at, credit) in [(0, 0), (0, MAX_CREDIT + 1), (1, 1), (u64::MAX, 1)] {
        assert_eq!(s.prepare(OUT, at, credit, &mut [0]), Err(Error::Invalid));
    }
    assert_eq!(s.summary(OUT).unwrap(), before);
    s.append(OUT, b"xy").unwrap();
    assert_eq!(s.prepare(OUT, 0, 2, &mut [0]), Err(Error::Invalid));
    read(&mut s, OUT, 0, 2, b"xy");
}

#[test]
fn page_boundary_reads_partial_trim_and_maximum_release() {
    let mut s = pipes(MAX_RETAINED, Overflow::Block);
    let initial = s.allocated();
    let block = vec![0x93; CHUNK];
    let mut max_append = 0;
    for _ in 0..MAX_RETAINED / CHUNK {
        let start = std::time::Instant::now();
        assert_eq!(s.append(OUT, &block), Ok(Append::Retained));
        max_append = max_append.max(start.elapsed().as_micros());
    }
    assert_eq!(s.retained(), MAX_RETAINED);
    assert!(s.allocated() <= s.allocation_bound());
    let mut buf = vec![0; CHUNK];
    let started = std::time::Instant::now();
    for pos in (0..MAX_RETAINED).step_by(CHUNK) {
        let frame = s
            .prepare(OUT, pos as u64, MAX_CREDIT, &mut buf)
            .unwrap()
            .unwrap();
        assert_eq!(
            frame.read,
            Read::Data {
                from: pos as u64,
                to: (pos + CHUNK) as u64
            }
        );
        assert_eq!(buf, block);
        s.settle(frame, true).unwrap();
    }
    s.acknowledge(OUT, 1).unwrap();
    assert_eq!(s.allocated(), initial + MAX_RETAINED);
    s.append(ERR, b"q").unwrap();
    assert_eq!(
        read(&mut s, OUT, (CHUNK - 1) as u64, 2, &[0x93, 0x93]),
        Read::Data {
            from: (CHUNK - 1) as u64,
            to: (CHUNK + 1) as u64,
        }
    );
    let trim = std::time::Instant::now();
    s.acknowledge(OUT, MAX_RETAINED as u64).unwrap();
    let elapsed = trim.elapsed();
    assert_eq!(s.retained(), 1);
    assert_eq!(s.allocated(), initial + CHUNK);
    read(&mut s, ERR, 0, 1, b"q");
    s.acknowledge(ERR, 1).unwrap();
    assert_eq!(s.allocated(), initial);
    println!(
        "RETENTION_MAX bytes={} heap_baseline={} max_append_us={} trim_us={} read_trim_us={}",
        MAX_RETAINED,
        initial,
        max_append,
        elapsed.as_micros(),
        started.elapsed().as_micros()
    );
    // Same provisional isolated-operation rejection threshold as QC56, not a product SLO.
    assert!(max_append.max(elapsed.as_micros()) < 100_000);
}

#[test]
fn tiny_writes_wrap_pages_without_unbounded_descriptors() {
    let limit = CHUNK + 7;
    let mut s = pipes(limit, Overflow::DropOldest);
    let initial = s.allocated();
    let mut max_tiny = 0;
    for i in 0..(3 * CHUNK + 11) {
        let start = std::time::Instant::now();
        s.append(OUT, &[(i % 251) as u8]).unwrap();
        max_tiny = max_tiny.max(start.elapsed().as_micros());
        assert!(s.retained() <= limit);
        assert!(s.allocated() <= s.allocation_bound());
    }
    let summary = s.summary(OUT).unwrap();
    assert_eq!(summary.next - summary.earliest, limit as u64);
    read(&mut s, OUT, 0, 1, b"");
    let expected: Vec<_> = (summary.earliest..summary.next)
        .map(|i| (i % 251) as u8)
        .collect();
    read(
        &mut s,
        OUT,
        summary.earliest,
        MAX_CREDIT,
        &expected[..CHUNK],
    );
    read(
        &mut s,
        OUT,
        summary.earliest + CHUNK as u64,
        MAX_CREDIT,
        &expected[CHUNK..],
    );
    s.acknowledge(OUT, summary.next).unwrap();
    assert_eq!(s.allocated(), initial);
    println!(
        "RETENTION_TINY writes={} max_append_us={max_tiny}",
        3 * CHUNK + 11
    );
    assert!(max_tiny < 100_000);
}

#[test]
fn independent_io_progress_and_cancelled_read_keep_completed_bytes() -> std::io::Result<()> {
    use futures_util::FutureExt;
    use std::time::Duration;
    use sub_native::drain::{Drain, drain_until};
    use tokio::io::{AsyncWriteExt, duplex};
    use tokio::runtime::Builder;
    use tokio::time::{Instant, timeout};
    Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(async {
            timeout(Duration::from_secs(5), async {
                let mut s = pipes(4, Overflow::Block);
                let (mut out_peer, mut out) = duplex(8);
                let (mut err_peer, mut err) = duplex(8);
                let mut output = Vec::with_capacity(4);
                let mut error = Vec::with_capacity(4);
                let deadline = Instant::now() + Duration::from_secs(2);
                out_peer.write_all(b"ab").await?;
                err_peer.write_all(b"XY").await?;
                // Both futures yield without losing their completed bytes.
                assert!(
                    drain_until(&mut out, &mut output, deadline)
                        .now_or_never()
                        .is_none()
                );
                assert!(
                    drain_until(&mut err, &mut error, deadline)
                        .now_or_never()
                        .is_none()
                );
                assert_eq!(s.append(OUT, &output), Ok(Append::Retained));
                assert_eq!(s.append(ERR, &error), Ok(Append::Retained));
                output.clear();
                error.clear();
                assert_eq!(s.read_allowance(), 0);
                out_peer.write_all(b"cd").await?;
                assert!(
                    drain_until(&mut out, &mut output, deadline)
                        .now_or_never()
                        .is_none()
                );
                assert_eq!(s.append(OUT, &output), Ok(Append::Blocked));
                read(&mut s, ERR, 0, 2, b"XY");
                s.acknowledge(ERR, 2).unwrap();
                assert_eq!(s.append(OUT, &output), Ok(Append::Retained));
                output.clear();
                s.begin_cancel_drain();
                drop(out_peer);
                drop(err_peer);
                assert_eq!(
                    drain_until(&mut out, &mut output, deadline).await?,
                    Drain::Eof
                );
                assert_eq!(
                    drain_until(&mut err, &mut error, deadline).await?,
                    Drain::Eof
                );
                s.finish(OUT, End::Eof).unwrap();
                s.finish(ERR, End::Eof).unwrap();
                assert!(s.summary(OUT).unwrap().complete());
                read(&mut s, OUT, 0, 4, b"abcd");
                Ok::<(), std::io::Error>(())
            })
            .await?
        })
}

#[test]
fn prepared_bytes_survive_eviction_and_cancelled_frame_does_not_ack() {
    let mut s = pipes(4, Overflow::DropOldest);
    s.append(OUT, b"abcd").unwrap();
    let mut bytes = [0; 4];
    let old = s.prepare(OUT, 0, 4, &mut bytes).unwrap().unwrap();
    s.append(ERR, b"wxyz").unwrap();
    assert_eq!(&bytes, b"abcd");
    assert_eq!(s.acknowledge(OUT, 4), Err(Error::Invalid));
    s.settle(old, false).unwrap();
    let gap = s.prepare(OUT, 0, 4, &mut bytes).unwrap().unwrap();
    assert_eq!(
        gap.read,
        Read::Gap {
            from: 0,
            to: 4,
            reason: Gap::DropOldest
        }
    );
    assert_eq!(s.settle(old, true), Err(Error::Invalid));
    s.settle(gap, true).unwrap();
    s.acknowledge(OUT, 4).unwrap();
    assert_eq!(s.retained(), 4);
    read(&mut s, ERR, 0, 4, b"wxyz");
}

#[test]
fn deterministic_drop_and_ack_sequences_match_flat_byte_oracle() {
    let mut seed = 17u64;
    let mut random = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as usize
    };
    for limit in [1, 7, 31, CHUNK + 3] {
        let mut s = pipes(limit, Overflow::DropOldest);
        let channels = [OUT, ERR];
        let mut expected = [Vec::<u8>::new(), Vec::new()];
        let mut offsets = [0u64; 2];
        let mut next = [0u64; 2];
        let mut ack = [0u64; 2];
        for _ in 0..3000 {
            let i = random() % 2;
            if random().is_multiple_of(5) {
                // The oracle explicitly reads the loss interval and all retained
                // bytes, then acknowledges a partial contiguous prefix.
                let mut at = ack[i];
                if at < offsets[i] {
                    assert_eq!(
                        read(&mut s, channels[i], at, 1, b""),
                        Read::Gap {
                            from: at,
                            to: offsets[i],
                            reason: Gap::DropOldest,
                        }
                    );
                    at = offsets[i];
                }
                for chunk in expected[i].chunks(CHUNK) {
                    read(&mut s, channels[i], at, MAX_CREDIT, chunk);
                    at += chunk.len() as u64;
                }
                assert_eq!(at, next[i]);
                let target = ack[i] + (random() as u64 % (at - ack[i] + 1));
                s.acknowledge(channels[i], target).unwrap();
                let trim = target.saturating_sub(offsets[i]) as usize;
                drop(expected[i].drain(..trim));
                offsets[i] += trim as u64;
                ack[i] = target;
            } else {
                let n = random() % 40 + 1;
                let data: Vec<_> = (0..n).map(|_| random() as u8).collect();
                let skip = n.saturating_sub(limit);
                let kept = &data[skip..];
                let overflow = expected[0].len() + expected[1].len() + n > limit;
                while expected[0].len() + expected[1].len() + kept.len() > limit {
                    let victim = (expected[1].len() >= expected[0].len()) as usize;
                    // Bytewise oracle; hold a victim until required space exists
                    // or that stream is empty, independent of the paged code.
                    while !expected[victim].is_empty()
                        && expected[0].len() + expected[1].len() + kept.len() > limit
                    {
                        expected[victim].remove(0);
                        offsets[victim] += 1;
                    }
                }
                offsets[i] += skip as u64;
                next[i] += n as u64;
                expected[i].extend_from_slice(kept);
                assert_eq!(
                    s.append(channels[i], &data),
                    Ok(if overflow {
                        Append::DroppedOldest
                    } else {
                        Append::Retained
                    })
                );
            }
            for j in 0..2 {
                let summary = s.summary(channels[j]).unwrap();
                assert_eq!(
                    (summary.earliest, summary.next, summary.ack),
                    (offsets[j], next[j], ack[j])
                );
                assert_eq!(
                    summary.retained_end - summary.earliest,
                    expected[j].len() as u64
                );
            }
            assert_eq!(s.retained(), expected[0].len() + expected[1].len());
            assert!(s.allocated() <= s.allocation_bound());
        }
    }
}
