//! OTP executable-port transport. The inner Sub protocol owns validation and receipts.
use bytes::{Bytes, BytesMut};
use futures_util::{Sink, Stream, StreamExt};
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};

pub const MAX_PACKET: usize = 262_144;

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

#[cfg(target_os = "linux")]
pub fn inherited() -> io::Result<(impl AsyncRead + Unpin, impl AsyncWrite + Unpin)> {
    use std::os::fd::AsFd;
    use tokio::net::unix::pipe::{Receiver, Sender};

    // Tokio validates FIFO type and direction. O_NONBLOCK is shared with the
    // original descriptors, which the helper must leave unused.
    Ok((
        Receiver::from_owned_fd(io::stdin().as_fd().try_clone_to_owned()?)?,
        Sender::from_owned_fd(io::stdout().as_fd().try_clone_to_owned()?)?,
    ))
}

#[cfg(windows)]
pub fn inherited() -> io::Result<(impl AsyncRead + Unpin, impl AsyncWrite + Unpin)> {
    use std::os::windows::io::{AsHandle, AsRawHandle, IntoRawHandle, OwnedHandle};
    use tokio::net::windows::named_pipe::{NamedPipeClient, NamedPipeServer};
    use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_PIPE, GetFileType};

    fn pipe(stream: impl AsHandle) -> io::Result<OwnedHandle> {
        let handle = stream.as_handle().try_clone_to_owned()?;
        // SAFETY: the owned duplicate stays live throughout this query.
        if unsafe { GetFileType(handle.as_raw_handle()) } != FILE_TYPE_PIPE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected OTP pipe",
            ));
        }
        Ok(handle)
    }

    let input = pipe(io::stdin())?;
    let output = pipe(io::stdout())?;
    // SAFETY: OTP creates stdin as the inbound server and stdout as the
    // write client. Each owned duplicate is transferred exactly once. IOCP
    // registration rejects synchronous pipes. No other stdio I/O is issued.
    unsafe {
        Ok((
            NamedPipeServer::from_raw_handle(input.into_raw_handle())?,
            NamedPipeClient::from_raw_handle(output.into_raw_handle())?,
        ))
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
compile_error!("Sub native currently supports Linux and Windows only");

pub use sub_core::{lifecycle, retention};
pub mod command;
#[cfg(target_os = "linux")]
pub mod linux;
pub mod spec;
pub mod streaming;
#[cfg(windows)]
pub mod windows;
pub mod wire;
pub mod workload;
pub fn random() -> io::Result<[u8; 32]> {
    let mut bytes = [0; 32];
    getrandom::getrandom(&mut bytes).map_err(|_| io::Error::other("OS entropy unavailable"))?;
    Ok(bytes)
}
#[cfg(test)]
mod tests;
#[cfg(target_os = "linux")]
pub use linux::vm_identity;
#[cfg(windows)]
pub use windows::vm_identity;
