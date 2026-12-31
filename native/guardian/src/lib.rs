//! Serialized custody orchestration and attachment-owned delivery.
use bytes::Bytes;
use futures_util::{Sink, Stream};
use std::io;
use sub_wire::{packets, writer};
pub mod command;
pub mod control;
pub mod workload;

/// Call once inside the helper's I/O runtime, before any other use of stdio.
/// On Windows the spawning port must specify `:overlapped_io`.
/// A successful send means submission, not receipt by the controller.
pub fn open() -> io::Result<(
    impl Stream<Item = io::Result<Bytes>> + Unpin,
    impl Sink<Bytes, Error = io::Error> + Unpin,
)> {
    let (input, output) = inherited()?;
    Ok((packets(input), writer(output)))
}

pub use sub_custody::local_channel::inherited;
