//! Version-one wire framing, bounded JSON, and authentication transcript.
use hmac::{Hmac, Mac};
use rand::{RngCore, rngs::OsRng};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    fmt,
    io::{self, Read, Write},
};

/// A one-line command may opt in to a receipt before exiting. This keeps
/// process exit from overtaking stdout delivery on Windows BEAM ports.
/// The reader must send one byte (1) after consuming the complete line.
pub fn await_text_receipt() -> io::Result<()> {
    io::stdout().flush()?;
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let _reader = std::thread::Builder::new().spawn(move || {
        let mut receipt = [0];
        let result = io::stdin().read_exact(&mut receipt).and_then(|()| {
            if receipt == [1] {
                Ok(())
            } else {
                Err(io::ErrorKind::InvalidData.into())
            }
        });
        let _ = tx.send(result);
    })?;
    rx.recv_timeout(std::time::Duration::from_secs(10))
        .map_err(|err| io::Error::new(io::ErrorKind::TimedOut, err))?
}

pub const MAX_FRAME: usize = 262_144;
pub const MAX_CONTROL: usize = 245_760;
pub const CHUNK: usize = 65_536;
pub const HELLO: u8 = 1;
pub const CHALLENGE: u8 = 2;
pub const AUTH: u8 = 3;
pub const ATTACHED: u8 = 4;
pub const SNAPSHOT: u8 = 5;
pub const SNAPSHOT_REPLY: u8 = 6;
pub const START: u8 = 0x10;
pub const WRITE: u8 = 0x11;
pub const CLOSE_STDIN: u8 = 0x12;
pub const OP_STATUS: u8 = 0x13;
pub const INTERRUPT: u8 = 0x14;
pub const TERMINATE: u8 = 0x15;
pub const KILL: u8 = 0x16;
pub const CANCEL: u8 = 0x17;
pub const RESIZE: u8 = 0x18;
pub const STATS: u8 = 0x19;
pub const RELEASE: u8 = 0x1a;
pub const CREDIT: u8 = 0x20;
pub const OUTPUT: u8 = 0x21;
pub const ACK: u8 = 0x22;
pub const GAP: u8 = 0x23;
pub const STREAM_END: u8 = 0x24;
pub const EVENT: u8 = 0x25;
pub const EVENT_ACK: u8 = 0x26;
pub const PING: u8 = 0x30;
pub const PONG: u8 = 0x31;
pub const REPLY: u8 = 0x32;
pub const ERROR: u8 = 0x33;
pub fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid protocol data")
}
fn known(t: u8) -> bool {
    matches!(t,1..=6|0x10..=0x1a|0x20..=0x26|0x30..=0x33)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub kind: u8,
    pub request: u64,
    pub epoch: u64,
    pub payload: Vec<u8>,
}
impl Frame {
    pub fn read(mut r: impl Read) -> io::Result<Self> {
        let mut n = [0; 4];
        r.read_exact(&mut n)?;
        let n = u32::from_be_bytes(n) as usize;
        if !(24..=MAX_FRAME).contains(&n) {
            return Err(invalid());
        }
        let mut b = vec![0; n];
        r.read_exact(&mut b)?;
        Self::decode(&b)
    }
    pub fn decode(b: &[u8]) -> io::Result<Self> {
        if !(24..=MAX_FRAME).contains(&b.len())
            || b[0] != 1
            || !known(b[1])
            || b[2..4] != [0; 2]
            || b[20..24] != [0; 4]
        {
            return Err(invalid());
        }
        let f = Self {
            kind: b[1],
            request: u64::from_be_bytes(b[4..12].try_into().unwrap()),
            epoch: u64::from_be_bytes(b[12..20].try_into().unwrap()),
            payload: b[24..].to_vec(),
        };
        if (matches!(f.kind, OUTPUT | STREAM_END | EVENT) && f.request != 0)
            || (f.request == 0 && !matches!(f.kind, OUTPUT | EVENT | GAP | STREAM_END))
        {
            return Err(invalid());
        }
        let p = &f.payload;
        let fits = |offset: usize, len: u64| {
            u64::from_be_bytes(p[offset..offset + 8].try_into().unwrap())
                .checked_add(len)
                .is_some()
        };
        let valid = match f.kind {
            WRITE => (25..=24 + CHUNK).contains(&p.len()) && fits(16, (p.len() - 24) as u64),
            OUTPUT => {
                (10..=9 + CHUNK).contains(&p.len())
                    && (1..=3).contains(&p[0])
                    && fits(1, (p.len() - 9) as u64)
            }
            CREDIT => {
                if p.len() == 13 && (1..=3).contains(&p[0]) {
                    let n = u32::from_be_bytes(p[9..13].try_into().unwrap());
                    (1..=131_072).contains(&n) && fits(1, u64::from(n))
                } else {
                    false
                }
            }
            ACK => p.len() == 9 && (1..=3).contains(&p[0]),
            _ => {
                parse_json(p)?;
                true
            }
        };
        if valid { Ok(f) } else { Err(invalid()) }
    }
    pub fn write(&self, mut w: impl Write) -> io::Result<()> {
        let n = 24 + self.payload.len();
        if n > MAX_FRAME {
            return Err(invalid());
        }
        w.write_all(&(n as u32).to_be_bytes())?;
        w.write_all(&[1, self.kind, 0, 0])?;
        w.write_all(&self.request.to_be_bytes())?;
        w.write_all(&self.epoch.to_be_bytes())?;
        w.write_all(&[0; 4])?;
        w.write_all(&self.payload)?;
        w.flush()
    }
    pub fn json(kind: u8, request: u64, epoch: u64, v: Value) -> Self {
        Self {
            kind,
            request,
            epoch,
            payload: serde_json::to_vec(&v).expect("JSON value"),
        }
    }
    pub fn value(&self) -> io::Result<Value> {
        parse_json(&self.payload)
    }
    pub fn reply(&self, v: Value) -> Self {
        Self::json(
            REPLY,
            self.request,
            self.epoch,
            json!({"status":"ok","result":v}),
        )
    }
    pub fn error(&self, code: &str, stage: &str, retry: &str) -> Self {
        Self::json(
            REPLY,
            self.request,
            self.epoch,
            json!({"status":"error","error":{"code":code,"stage":stage,"retry":retry,"detail":{}}}),
        )
    }
}
struct Bounded(usize);
impl<'de> DeserializeSeed<'de> for Bounded {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        if self.0 > 16 {
            return Err(de::Error::custom("depth"));
        }
        d.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for Bounded {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "bounded JSON")
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_none<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
        let mut v = Vec::new();
        while let Some(x) = a.next_element_seed(Bounded(self.0 + 1))? {
            if v.len() >= 4096 {
                return Err(de::Error::custom("array limit"));
            }
            v.push(x);
        }
        Ok(v.into())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
        let mut v = Map::new();
        while let Some(k) = a.next_key::<String>()? {
            if v.len() >= 128 || v.contains_key(&k) {
                return Err(de::Error::custom("duplicate or excessive keys"));
            }
            v.insert(k, a.next_value_seed(Bounded(self.0 + 1))?);
        }
        Ok(v.into())
    }
}
pub fn parse_json(b: &[u8]) -> io::Result<Value> {
    if b.len() > MAX_CONTROL {
        return Err(invalid());
    }
    let mut d = serde_json::Deserializer::from_slice(b);
    let v = Bounded(0).deserialize(&mut d).map_err(|_| invalid())?;
    d.end().map_err(|_| invalid())?;
    Ok(v)
}
pub fn random<const N: usize>() -> [u8; N] {
    let mut b = [0; N];
    OsRng.fill_bytes(&mut b);
    b
}
pub fn digest(b: &[u8]) -> String {
    hex::encode(Sha256::digest(b))
}
/// Hash a bounded input without allocating its entire contents.
pub fn digest_reader(mut reader: impl Read, limit: u64) -> io::Result<(String, u64)> {
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        size = size
            .checked_add(n as u64)
            .filter(|n| *n <= limit)
            .ok_or_else(invalid)?;
        hash.update(&buf[..n]);
    }
    Ok((hex::encode(hash.finalize()), size))
}
pub fn fixed<const N: usize>(v: &Value) -> io::Result<[u8; N]> {
    fixed_str(v.as_str().ok_or_else(invalid)?)
}
pub fn fixed_str<const N: usize>(s: &str) -> io::Result<[u8; N]> {
    if s.len() != 2 * N || s.bytes().any(|c| !matches!(c,b'0'..=b'9'|b'a'..=b'f')) {
        return Err(invalid());
    }
    let mut out = [0; N];
    hex::decode_to_slice(s, &mut out).map_err(|_| invalid())?;
    Ok(out)
}
pub fn transcript(hello: &Value, server_nonce: &[u8; 32]) -> io::Result<Vec<u8>> {
    let mut t = Vec::with_capacity(147);
    t.extend(fixed::<16>(&hello["namespace_id"])?);
    t.extend(fixed::<16>(&hello["session_id"])?);
    t.extend(fixed::<16>(&hello["incarnation"])?);
    t.extend(fixed::<32>(&hello["vm_identity"])?);
    t.extend(fixed::<32>(&hello["client_nonce"])?);
    t.extend(server_nonce);
    t.extend([
        1,
        0,
        u8::from(hello["takeover"].as_bool().ok_or_else(invalid)?),
    ]);
    Ok(t)
}
pub fn proof(secret: &[u8; 32], label: &[u8], t: &[u8]) -> String {
    let mut h = Hmac::<Sha256>::new_from_slice(secret).unwrap();
    h.update(label);
    h.update(t);
    hex::encode(h.finalize().into_bytes())
}
pub fn verify(secret: &[u8; 32], label: &[u8], t: &[u8], v: &Value) -> io::Result<()> {
    let mut h = Hmac::<Sha256>::new_from_slice(secret).unwrap();
    h.update(label);
    h.update(t);
    h.verify_slice(&fixed::<32>(v)?).map_err(|_| invalid())
}
pub fn number(v: &Value) -> io::Result<u64> {
    let s = v.as_str().ok_or_else(invalid)?;
    let n = s.parse::<u64>().map_err(|_| invalid())?;
    if n.to_string() != s {
        return Err(invalid());
    }
    Ok(n)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_duplicates_and_bounds() {
        assert!(parse_json(br#"{"x":1,"x":2}"#).is_err());
        assert!(Frame::read(&[0, 4, 0, 1][..]).is_err());
    }
    #[test]
    fn lifecycle_events_have_no_command_request_id() {
        for (request, valid) in [(0, true), (7, false)] {
            let f = Frame::json(EVENT, request, 1, json!({"event_seq":2}));
            let mut bytes = Vec::new();
            f.write(&mut bytes).unwrap();
            assert_eq!(Frame::read(&bytes[..]).is_ok(), valid);
        }
    }
    #[test]
    fn golden_ping() {
        let f = Frame::json(PING, 1, 9, json!({}));
        let mut b = vec![];
        f.write(&mut b).unwrap();
        assert_eq!(
            b,
            hex::decode("0000001a0130000000000000000000010000000000000009000000007b7d").unwrap()
        );
        assert_eq!(Frame::read(&b[..]).unwrap(), f);
    }
    #[test]
    fn raw_frames_validate_channel_credit_and_cursor_arithmetic() {
        let max = u64::MAX.to_be_bytes();
        let last = (u64::MAX - 1).to_be_bytes();
        let one = 1u32.to_be_bytes();
        let too_much = 131_073u32.to_be_bytes();
        let zero = 0u32.to_be_bytes();
        for (kind, payload, valid) in [
            (WRITE, [&[0; 16][..], &max, &[0]].concat(), false),
            (WRITE, [&[0; 16][..], &last, &[0]].concat(), true),
            (OUTPUT, [&[4][..], &last, &[0]].concat(), false),
            (OUTPUT, [&[2][..], &max, &[0]].concat(), false),
            (OUTPUT, [&[2][..], &last, &[0]].concat(), true),
            (CREDIT, [&[0][..], &last, &one].concat(), false),
            (CREDIT, [&[1][..], &[0; 8], &too_much].concat(), false),
            (CREDIT, [&[1][..], &[0; 8], &zero].concat(), false),
            (CREDIT, [&[1][..], &max, &one].concat(), false),
            (CREDIT, [&[1][..], &last, &one].concat(), true),
            (ACK, [&[0][..], &max].concat(), false),
            (ACK, [&[3][..], &max].concat(), true),
        ] {
            let request = if kind == OUTPUT { 0 } else { 1 };
            let frame = Frame {
                kind,
                request,
                epoch: 9,
                payload,
            };
            let mut bytes = Vec::new();
            frame.write(&mut bytes).unwrap();
            assert_eq!(Frame::read(&bytes[..]).is_ok(), valid, "kind {kind:#x}");
        }
    }

    #[test]
    fn raw_wire_vectors_survive_fragmentation_and_coalescing() {
        struct Fragmented<R>(R);
        impl<R: Read> Read for Fragmented<R> {
            fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
                let n = b.len().min(1);
                self.0.read(&mut b[..n])
            }
        }
        let vectors = [
            (
                CREDIT,
                7,
                "02000000000000002a00010000",
                "0000002501200000000000000000000700000000000000090000000002000000000000002a00010000",
            ),
            (
                OUTPUT,
                0,
                "02000000000000002a00ff",
                "0000002301210000000000000000000000000000000000090000000002000000000000002a00ff",
            ),
            (
                ACK,
                7,
                "02000000000000002c",
                "0000002101220000000000000000000700000000000000090000000002000000000000002c",
            ),
        ];
        let mut stream = Vec::new();
        let mut expected = Vec::new();
        for (kind, request, payload, encoded) in vectors {
            let f = Frame {
                kind,
                request,
                epoch: 9,
                payload: hex::decode(payload).unwrap(),
            };
            let mut bytes = Vec::new();
            f.write(&mut bytes).unwrap();
            assert_eq!(bytes, hex::decode(encoded).unwrap());
            stream.extend(bytes);
            expected.push(f);
        }
        let mut fragmented = Fragmented(&stream[..]);
        for f in expected {
            assert_eq!(Frame::read(&mut fragmented).unwrap(), f);
        }
        assert_eq!(
            Frame::read(&mut fragmented).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn recovery_authentication_matches_frozen_transcript() {
        let hello = json!({"namespace_id": "01".repeat(16), "session_id": "02".repeat(16),
            "incarnation": "03".repeat(16), "vm_identity": "04".repeat(32),
            "client_nonce": "05".repeat(32), "takeover": true});
        let t = transcript(&hello, &[6; 32]).unwrap();
        assert_eq!(t.len(), 147);
        let key = [7; 32];
        for (label, expected) in [
            (
                &b"SP1/server"[..],
                "963d75f9a6438fc7db30b4563e90e68380eb2908be6a6e0a80f589aa1459d8ad",
            ),
            (
                &b"SP1/client"[..],
                "7ab1b9d1c277e49d372642df48ceb97db02a3244485067cee6677c78ec839b6b",
            ),
        ] {
            assert_eq!(proof(&key, label, &t), expected);
            assert!(verify(&key, label, &t, &json!(expected)).is_ok());
        }
    }

    #[test]
    fn proof_direction() {
        let k = [7; 32];
        let t = b"transcript";
        let p = Value::String(proof(&k, b"SP1/server", t));
        assert!(verify(&k, b"SP1/server", t, &p).is_ok());
        assert!(verify(&k, b"SP1/client", t, &p).is_err());
    }
}
