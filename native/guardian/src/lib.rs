//! Serialized custody orchestration and attachment-owned delivery.
use bytes::Bytes;
use futures_util::{Sink, Stream};
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};
use sub_wire::{packets, writer};
pub mod command;
pub mod outbox;
pub mod streams;
pub mod workload;
#[cfg(test)]
mod acquisition_tests;
#[cfg(test)]
mod delivery_tests;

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

