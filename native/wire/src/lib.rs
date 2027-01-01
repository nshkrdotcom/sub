//! Bounded Sub syntax and framing. Correlation and host facts are supplied.
use bytes::{Bytes, BytesMut};
use futures_util::{Sink, Stream, StreamExt};
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};
pub mod local;
pub const MAX_PACKET: usize = 262_144;
#[cfg(test)]
mod delivery_tests;
pub mod interaction;
pub mod outbox;
mod protocol;
pub mod spec;
pub use protocol::*;
pub use spec::{digest, verified_start};

pub fn frame_reader<R: AsyncRead + Unpin>(
    input: R,
    limit: usize,
) -> FramedRead<R, LengthDelimitedCodec> {
    // Keep the prefix buffered until the body arrives. Otherwise EOF immediately
    // after a nonzero length can look like a clean end of stream to the codec.
    LengthDelimitedCodec::builder()
        .max_frame_length(limit)
        .num_skip(0)
        .length_adjustment(4)
        .new_read(input)
}
pub fn packet_bytes(item: io::Result<BytesMut>) -> io::Result<Bytes> {
    item.map(|packet| packet.freeze().slice(4..))
}
pub fn packets(input: impl AsyncRead + Unpin) -> impl Stream<Item = io::Result<Bytes>> + Unpin {
    frame_reader(input, MAX_PACKET).map(packet_bytes)
}

pub fn writer(output: impl AsyncWrite + Unpin) -> impl Sink<Bytes, Error = io::Error> + Unpin {
    LengthDelimitedCodec::builder()
        .max_frame_length(MAX_PACKET)
        .new_write(output)
}

#[cfg(test)]
mod tests;
