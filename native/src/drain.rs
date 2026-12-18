//! Read into already charged storage. Drain progress and process lifetime are independent.
use bytes::BufMut;
use futures_util::future::{Either, select};
use std::{io, pin::pin};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    time::{Instant, sleep_until},
};

#[derive(Debug, PartialEq, Eq)]
pub enum Drain {
    Eof,
    Full,
    Expired,
}

/// Append up to the vector's existing capacity. A full buffer needs fresh credit
/// before EOF can be established. Keep the same deadline when resuming.
/// Cancellation and errors leave every completed read in the caller's buffer.
pub async fn drain_until(
    reader: &mut (impl AsyncRead + Unpin),
    output: &mut Vec<u8>,
    deadline: Instant,
) -> io::Result<Drain> {
    let mut timer = pin!(sleep_until(deadline));
    loop {
        if Instant::now() >= deadline {
            return Ok(Drain::Expired);
        }
        let spare = output.capacity() - output.len();
        if spare == 0 {
            return Ok(Drain::Full);
        }
        // Bound each read even if the caller has reserved a large retention window.
        let mut chunk = (&mut *output).limit(spare.min(64 * 1024));
        match select(timer.as_mut(), pin!(reader.read_buf(&mut chunk))).await {
            Either::Left(_) => return Ok(Drain::Expired),
            Either::Right((read, _)) => {
                if read? == 0 {
                    return Ok(Drain::Eof);
                }
                tokio::task::consume_budget().await;
            }
        }
    }
}
