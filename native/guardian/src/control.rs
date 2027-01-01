//! Bounded server control-event context allocation.
use bytes::Bytes;
use serde_json::Value;
use std::io;
use sub_wire::*;
pub fn packet_raw(
    kind: u8,
    request: u64,
    epoch: u64,
    subject: Subject,
    payload: &[u8],
) -> io::Result<Bytes> {
    let mut context = [0; 48];
    getrandom::getrandom(&mut context).map_err(|_| invalid())?;
    context[24..32].fill(0);
    Frame::encode_context(kind, request, epoch, subject, payload, &context)
}
pub fn packet(
    kind: u8,
    request: u64,
    epoch: u64,
    subject: Subject,
    value: Value,
) -> io::Result<Bytes> {
    packet_raw(kind, request, epoch, subject, &encode_json(&value)?)
}
