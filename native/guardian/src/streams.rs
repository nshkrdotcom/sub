//! Translate bounded protocol requests to typed interaction operations.
use crate::outbox::Outbox;
use bytes::Bytes;
use serde_json::{Value, json};
use std::io;
use sub_core::{
    input::{Completion, Cursor, Operation, Receipt, Refusal},
    retention::{self, Channel, End, Gap, Read},
};
use sub_interaction::{Pipes, Resources};
use sub_wire::*;

fn name(ch: Channel) -> &'static str {
    match ch {
        Channel::Stdout => "stdout",
        Channel::Stderr => "stderr",
    }
}
fn channel(code: u8) -> Channel {
    match code {
        1 => Channel::Stdout,
        2 => Channel::Stderr,
        _ => unreachable!("validated channel"),
    }
}
fn cursor(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}
fn end_value(end: End) -> (&'static str, Option<&'static str>) {
    match end {
        End::Eof => ("eof", None),
        End::ReadFailure => ("truncated", Some("read_failure")),
        End::DrainExpired => ("truncated", Some("drain_timeout")),
    }
}
fn gap_value(gap: Gap) -> &'static str {
    match gap {
        Gap::Acknowledged => "acknowledged",
        Gap::DropOldest => "drop_oldest",
        Gap::OutputQuota => "output_quota",
    }
}
pub fn receipt(r: Receipt) -> Value {
    let state = match r.state {
        Completion::Pending => "accepted",
        Completion::Written => "written",
        Completion::Partial => "partial",
        Completion::Unknown => "unknown",
    };
    json!({"op_id":format!("{:032x}",u128::from_be_bytes(r.op.0)),"input_offset":r.offset.0.to_string(),
        "accepted_bytes":r.len,"written_bytes":r.written,"completion_unconfirmed":r.state==Completion::Unknown,"state":state})
}
pub fn summaries(resources: &Resources) -> Value {
    resources.managed().map_or(json!({}), pipe_summaries)
}
pub fn pipe_summaries(pipes: &Pipes) -> Value {
    let mut streams = serde_json::Map::new();
    for ch in [Channel::Stdout, Channel::Stderr] {
        if let Ok(s) = pipes.summary(ch) {
            streams.insert(name(ch).into(),json!({"earliest":s.earliest.to_string(),"next":s.next.to_string(),"ack":s.ack.to_string(),"retained_end":s.retained_end.to_string(),"closed":s.end.is_some(),"complete":s.complete(),"dropped_oldest":s.dropped_oldest,"discarded":s.discarded,"end":s.end.map(|e|end_value(e).0),"reason":s.end.and_then(|e|end_value(e).1)}));
        }
    }
    Value::Object(streams)
}
pub fn status(pipes: &Pipes, op: &str) -> Option<Value> {
    let id = u128::from_str_radix(op, 16).ok()?;
    pipes.status(Operation(id.to_be_bytes())).map(receipt)
}
pub fn write(pipes: &mut Pipes, f: &Frame, start_op: Option<&str>) -> io::Result<Bytes> {
    let p = f.payload();
    let op = Operation(p[..16].try_into().map_err(|_| invalid())?);
    if operation_conflict(f, start_op) {
        return f.reply_error("invalid_spec", "write", "operation_conflict");
    }
    match pipes.write(
        op,
        Cursor(cursor(&p[16..24])),
        Bytes::copy_from_slice(&p[24..]),
    ) {
        Ok(r) => reply(f, receipt(r)),
        Err(Refusal::Conflict) => f.reply_error("invalid_spec", "write", "operation_conflict"),
        Err(Refusal::Expired) => f.reply_error("operation_expired", "write", "old_offset"),
        Err(Refusal::Offset) => f.reply_error("invalid_spec", "write", "offset"),
        Err(Refusal::Closed) => f.reply_error("stdin_closed", "write", "closed"),
        Err(Refusal::Busy) => busy(f, "write"),
    }
}
fn operation_conflict(f: &Frame, start_op: Option<&str>) -> bool {
    start_op.and_then(|s| u128::from_str_radix(s, 16).ok())
        == Some(u128::from_be_bytes(
            f.payload()[..16]
                .try_into()
                .expect("validated write operation"),
        ))
}
pub fn closed_write(f: &Frame, start_op: Option<&str>) -> io::Result<Bytes> {
    if operation_conflict(f, start_op) {
        f.reply_error("invalid_spec", "write", "operation_conflict")
    } else {
        f.reply_error("stdin_closed", "write", "closed")
    }
}
pub fn close(resources: &mut Resources, f: &Frame) -> io::Result<Bytes> {
    if !f.value()?.as_object().is_some_and(|m| m.is_empty()) {
        return f.reply_error("invalid_spec", "close_stdin", "state_request");
    }
    resources.close();
    let (accepted, _, closed) = resources.input_status();
    reply(
        f,
        json!({"stdin_close_requested":resources.close_requested(),"stdin_closed":closed,"accepted_input":accepted.to_string()}),
    )
}
pub fn credit(pipes: &mut Pipes, f: &Frame, tx: &mut Outbox) -> io::Result<()> {
    let p = f.payload();
    let ch = channel(p[0]);
    let from = cursor(&p[1..9]);
    let credit = u32::from_be_bytes(p[9..13].try_into().unwrap()) as usize;
    let prepared = match pipes.prepare_delivery(ch, from, credit) {
        Ok(Some(prepared)) => prepared,
        Ok(None) | Err(retention::Error::Busy) => return tx.push(busy(f, "read")?, None),
        Err(retention::Error::Invalid | retention::Error::Absent) => {
            return tx.push(
                f.reply_error("invalid_spec", "read", "channel_or_cursor")?,
                None,
            );
        }
        Err(e) => return Err(io::Error::other(format!("retention: {e:?}"))),
    };
    let packet = match prepared.ticket.read {
        Read::Data { .. } => Frame::encode_parts(OUTPUT, f.request, f.epoch, &p[..9], prepared.bytes, f.context())?,
        Read::Gap { from, to, reason } => f.respond(GAP, f.epoch, json!({"channel":name(ch),"from":from.to_string(),"to":to.to_string(),"reason":gap_value(reason)}))?,
        Read::End { at, status } => {
            let (status, reason) = end_value(status);
            f.respond(STREAM_END, f.epoch, json!({"channel":name(ch),"next_offset":at.to_string(),"status":status,"reason":reason}))?
        }
    };
    tx.push(packet, Some(prepared.ticket))
}
pub fn ack(pipes: &mut Pipes, f: &Frame, terminal: bool) -> io::Result<(Bytes, bool)> {
    let p = f.payload();
    let through = cursor(&p[1..]);
    let Ok(advanced) = pipes.acknowledge(channel(p[0]), through) else {
        return Ok((
            f.reply_error("invalid_spec", "ack", "undelivered_cursor")?,
            false,
        ));
    };
    let mut value = json!({"channel":name(channel(p[0])),"ack":through.to_string()});
    if terminal {
        value["terminal_retained_bytes"] = json!(pipes.retained());
    }
    Ok((reply(f, value)?, advanced))
}
pub fn packet_raw(kind: u8, req: u64, epoch: u64, payload: &[u8]) -> io::Result<Bytes> {
    let mut context = [0; 48];
    getrandom::getrandom(&mut context).map_err(|_| invalid())?;
    context[24..32].fill(0);
    Frame::encode_context(kind, req, epoch, payload, &context)
}
pub fn packet(kind: u8, req: u64, epoch: u64, value: Value) -> io::Result<Bytes> {
    packet_raw(
        kind,
        req,
        epoch,
        &serde_json::to_vec(&value).map_err(io::Error::other)?,
    )
}
pub fn reply(f: &Frame, value: Value) -> io::Result<Bytes> {
    f.respond(REPLY, f.epoch, json!({"status":"ok","result":value}))
}
fn busy(f: &Frame, stage: &str) -> io::Result<Bytes> {
    f.respond(
        REPLY,
        f.epoch,
        json!({"status":"error","error":{"code":"busy","stage":stage,"retry":"safe","detail":{}}}),
    )
}
