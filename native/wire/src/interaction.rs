//! Pure stream request/receipt translation. No concrete engine or custody calls.
use crate::*;
use bytes::Bytes;
use serde_json::{Value, json};
use std::io;
use sub_core::{
    input::{Completion, Cursor, Operation, Receipt, Refusal},
    interaction::InteractionFacts,
    retention::{Channel, Delivery, End, Gap, Read},
};

pub enum Request {
    Write {
        operation: Operation,
        offset: Cursor,
        bytes: Bytes,
    },
    Close,
    Status(Operation),
    Credit {
        channel: Channel,
        offset: u64,
        bytes: usize,
    },
    Ack {
        channel: Channel,
        through: u64,
    },
}
pub fn decode(frame: &Frame) -> io::Result<Request> {
    let payload = frame.payload();
    let uint = |bytes: &[u8]| u64::from_be_bytes(bytes.try_into().expect("validated width"));
    Ok(match frame.kind {
        WRITE => Request::Write {
            operation: Operation(payload[..16].try_into().map_err(|_| invalid())?),
            offset: Cursor(uint(&payload[16..24])),
            bytes: Bytes::copy_from_slice(&payload[24..]),
        },
        CLOSE_STDIN if frame.value()? == &json!({}) => Request::Close,
        OP_STATUS => {
            let value = frame.value()?;
            if !value.as_object().is_some_and(|object| object.len() == 1) {
                return Err(invalid());
            }
            let text = value["op_id"].as_str().ok_or_else(invalid)?;
            if !fixed_hex(text, 16) {
                return Err(invalid());
            }
            Request::Status(Operation(
                u128::from_str_radix(text, 16)
                    .map_err(|_| invalid())?
                    .to_be_bytes(),
            ))
        }
        CREDIT => Request::Credit {
            channel: channel(payload[0])?,
            offset: uint(&payload[1..9]),
            bytes: u32::from_be_bytes(payload[9..13].try_into().expect("validated width")) as usize,
        },
        ACK => Request::Ack {
            channel: channel(payload[0])?,
            through: uint(&payload[1..9]),
        },
        _ => return Err(invalid()),
    })
}
pub fn channel(code: u8) -> io::Result<Channel> {
    match code {
        1 => Ok(Channel::Stdout),
        2 => Ok(Channel::Stderr),
        _ => Err(invalid()),
    }
}
pub fn name(channel: Channel) -> &'static str {
    match channel {
        Channel::Stdout => "stdout",
        Channel::Stderr => "stderr",
    }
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
pub fn summaries(facts: &InteractionFacts) -> Value {
    let mut streams = serde_json::Map::new();
    for (channel, summary) in [Channel::Stdout, Channel::Stderr]
        .into_iter()
        .zip(facts.streams)
    {
        if let Some(s) = summary {
            streams.insert(name(channel).into(), json!({"earliest":s.earliest.to_string(),
                "next":s.next.to_string(),"ack":s.ack.to_string(),"retained_end":s.retained_end.to_string(),
                "closed":s.end.is_some(),"complete":s.complete(),"dropped_oldest":s.dropped_oldest,
                "discarded":s.discarded,"end":s.end.map(|e|end_value(e).0),"reason":s.end.and_then(|e|end_value(e).1)}));
        }
    }
    Value::Object(streams)
}
pub fn receipt(receipt: Receipt) -> Value {
    let state = match receipt.state {
        Completion::Pending => "accepted",
        Completion::Written => "written",
        Completion::Partial => "partial",
        Completion::Unknown => "unknown",
    };
    json!({"op_id":format!("{:032x}",u128::from_be_bytes(receipt.op.0)),"input_offset":receipt.offset.0.to_string(),
        "accepted_bytes":receipt.len,"written_bytes":receipt.written,"completion_unconfirmed":receipt.state==Completion::Unknown,
        "state":state})
}
pub fn write_reply(frame: &Frame, value: Result<Receipt, Refusal>) -> io::Result<Bytes> {
    match value {
        Ok(value) => reply(frame, receipt(value)),
        Err(Refusal::Conflict) => frame.reply_error("invalid_spec", "write", "operation_conflict"),
        Err(Refusal::Expired) => frame.reply_error("operation_expired", "write", "old_offset"),
        Err(Refusal::Offset) => frame.reply_error("invalid_spec", "write", "offset"),
        Err(Refusal::Closed) => frame.reply_error("stdin_closed", "write", "closed"),
        Err(Refusal::Busy) => busy(frame, "write"),
    }
}
pub fn delivery(frame: &Frame, ticket: Delivery, bytes: &[u8]) -> io::Result<Bytes> {
    match ticket.read {
        Read::Data { .. } => Frame::encode_parts(OUTPUT, frame.request, frame.epoch, frame.subject, &frame.payload()[..9], bytes, frame.context()),
        Read::Gap { from, to, reason } => frame.respond(GAP, frame.epoch,
            json!({"channel":name(channel(frame.payload()[0])?),"from":from.to_string(),"to":to.to_string(),"reason":gap_value(reason)})),
        Read::End { at, status } => {
            let (status, reason) = end_value(status);
            frame.respond(STREAM_END, frame.epoch, json!({"channel":name(channel(frame.payload()[0])?),
                "next_offset":at.to_string(),"status":status,"reason":reason}))
        }
    }
}
pub fn reply(frame: &Frame, value: Value) -> io::Result<Bytes> {
    frame.respond(REPLY, frame.epoch, json!({"status":"ok","result":value}))
}
pub fn busy(frame: &Frame, stage: &str) -> io::Result<Bytes> {
    frame.respond(
        REPLY,
        frame.epoch,
        json!({"status":"error","error":{
        "code":"busy","stage":stage,"retry":"safe","detail":{}}}),
    )
}
