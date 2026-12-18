use super::*;
use futures_util::{SinkExt, TryStreamExt};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use tokio::runtime::Builder;
use tokio::time::timeout;

fn run(test: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(async { timeout(Duration::from_secs(5), test).await? })
}

#[test]
fn partial_frames_survive_interrupted_reads() -> io::Result<()> {
    run(async {
        let (mut peer, input) = duplex(32);
        let mut rx = packets(input);
        for part in [&[0, 0][..], &[0, 3, 1]] {
            peer.write_all(part).await?;
            assert!(timeout(Duration::ZERO, rx.try_next()).await.is_err());
        }
        peer.write_all(&[2, 3, 0, 0, 0, 1, 4]).await?;
        drop(peer);
        assert_eq!(rx.try_next().await?.unwrap(), &[1, 2, 3][..]);
        assert_eq!(rx.try_next().await?.unwrap(), &[4][..]);
        assert!(rx.try_next().await?.is_none());
        Ok(())
    })
}

#[test]
fn truncated_and_oversized_frames_are_errors() -> io::Result<()> {
    run(async {
        for prefix in [&[0][..], &[0, 0, 0, 2], &[0, 0, 0, 2, 1]] {
            assert!(packets(prefix).try_next().await.is_err());
        }
        let (mut peer, input) = duplex(4);
        peer.write_all(&(MAX_PACKET as u32 + 1).to_be_bytes())
            .await?;
        // No body and no EOF. The header alone must trigger rejection.
        assert_eq!(
            packets(input).try_next().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(
            writer(tokio::io::sink())
                .send(Bytes::from(vec![0; MAX_PACKET + 1]))
                .await
                .is_err()
        );
        Ok(())
    })
}

#[test]
fn stalled_write_retains_exact_progress() -> io::Result<()> {
    run(async {
        let (mut peer, output) = duplex(3);
        let mut tx = writer(output);
        tx.feed(Bytes::from_static(b"abc")).await?;
        let mut bytes = [0; 7];
        for part in bytes[..6].chunks_mut(3) {
            assert!(timeout(Duration::ZERO, tx.flush()).await.is_err());
            peer.read_exact(part).await?;
        }
        tx.flush().await?;
        peer.read_exact(&mut bytes[6..]).await?;
        assert_eq!(&bytes, b"\0\0\0\x03abc");
        Ok(())
    })
}

#[test]
fn drain_preserves_progress_and_never_grows_credit() -> io::Result<()> {
    use crate::drain::{Drain, drain_until};
    use futures_util::FutureExt;
    use tokio::time::Instant;
    run(async {
        let (mut peer, mut reader) = duplex(16);
        let mut out = Vec::with_capacity(4);
        let deadline = Instant::now() + Duration::from_secs(2);
        peer.write_all(b"ab").await?;
        assert!(
            drain_until(&mut reader, &mut out, deadline)
                .now_or_never()
                .is_none()
        );
        assert_eq!(out, b"ab");
        peer.write_all(b"cde").await?;
        drop(peer);
        assert_eq!(
            drain_until(&mut reader, &mut out, Instant::now()).await?,
            Drain::Expired
        );
        assert_eq!(out, b"ab");
        assert_eq!(
            drain_until(&mut reader, &mut out, deadline).await?,
            Drain::Full
        );
        assert_eq!(out, b"abcd");
        assert_eq!(out.capacity(), 4);
        out.clear();
        assert_eq!(
            drain_until(&mut reader, &mut out, deadline).await?,
            Drain::Eof
        );
        assert_eq!(out, b"e");
        Ok(())
    })
}

#[test]
fn queued_delivery_settles_only_after_flush() -> io::Result<()> {
    use crate::retention::{Capture, Channel, Overflow, Retention};
    use crate::streaming::Outbox;
    use std::future::poll_fn;
    run(async {
        let (mut peer, output) = duplex(3);
        let mut sink = writer(output);
        let mut retention = Retention::new(
            Capture::Pipes {
                stdout: true,
                stderr: false,
            },
            8,
            Overflow::Block,
        )
        .unwrap();
        retention.append(Channel::Stdout, b"abc").unwrap();
        let ticket = retention
            .prepare(Channel::Stdout, 0, 3, &mut [0; 3])
            .unwrap()
            .unwrap();
        let mut queue = Outbox::new();
        queue.push(Bytes::from_static(b"abc"), Some(ticket))?;
        let mut bytes = [0; 7];
        for part in bytes[..6].chunks_mut(3) {
            assert!(
                timeout(Duration::ZERO, poll_fn(|cx| queue.poll(cx, &mut sink)))
                    .await
                    .is_err()
            );
            assert!(retention.acknowledge(Channel::Stdout, 3).is_err());
            peer.read_exact(part).await?;
        }
        let delivered = poll_fn(|cx| queue.poll(cx, &mut sink)).await?;
        assert_eq!(delivered, Some(ticket));
        retention.settle(delivered.unwrap(), true).unwrap();
        retention.acknowledge(Channel::Stdout, 3).unwrap();
        peer.read_exact(&mut bytes[6..]).await?;
        assert_eq!(&bytes, b"\0\0\0\x03abc");
        assert_eq!(retention.retained(), 0);
        Ok(())
    })
}
