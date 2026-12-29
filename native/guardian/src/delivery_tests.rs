use bytes::Bytes;
use std::{io, time::Duration};
use sub_wire::writer;
use tokio::{
    io::{AsyncReadExt, duplex},
    time::timeout,
};
fn run(test: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(async { timeout(Duration::from_secs(5), test).await? })
}
#[test]
fn queued_delivery_settles_only_after_flush() -> io::Result<()> {
    use crate::outbox::Outbox;
    use std::future::poll_fn;
    use sub_core::retention::{Capture, Channel, Overflow, Retention};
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
