//! Inner native frame validation. The outer packet codec owns the length prefix.
use bytes::{BufMut, Bytes, BytesMut};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value, json};
use std::{fmt, io};

pub const MAX_CONTROL: usize = 245_760;
pub use sub_core::CHUNK;
pub const HELLO: u8 = 1;
pub const ATTACHED: u8 = 4;
pub const SNAPSHOT: u8 = 5;
pub const SNAPSHOT_REPLY: u8 = 6;
pub const START: u8 = 0x10;
pub const WRITE: u8 = 0x11;
pub const CLOSE_STDIN: u8 = 0x12;
pub const OP_STATUS: u8 = 0x13;
pub const INTERRUPT: u8 = 0x14;
pub const KILL: u8 = 0x16;
pub const CANCEL: u8 = 0x17;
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
pub fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid protocol data")
}

/// A decoded packet owns its bytes and parses JSON exactly once. Raw output
/// remains a slice of the original packet, with no second payload copy.
#[derive(Debug)]
pub struct Frame {
    pub kind: u8,
    pub request: u64,
    pub epoch: u64,
    packet: Bytes,
    value: Option<Value>,
}

impl Frame {
    pub fn request(&self) -> u64 {
        self.request
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn kind(&self) -> u8 {
        self.kind
    }
    pub fn decode(packet: Bytes) -> io::Result<Self> {
        if !(72..=crate::MAX_PACKET).contains(&packet.len())
            || packet[0] != 2
            || !matches!(packet[1], 1..=6 | 0x10..=0x14 | 0x16..=0x17 | 0x1a | 0x20..=0x26 | 0x30..=0x32)
            || packet[2..4] != [0, 1]
            || packet[24..40] == [0; 16]
            || packet[40..48] == [0; 8]
            || packet[56..72] == [0; 16]
            || packet[20..24] != [0; 4]
        {
            return Err(invalid());
        }
        let kind = packet[1];
        let request = u64::from_be_bytes(packet[4..12].try_into().unwrap());
        let epoch = u64::from_be_bytes(packet[12..20].try_into().unwrap());
        if (kind == EVENT) != (request == 0) {
            return Err(invalid());
        }
        let p = &packet[72..];
        let fits = |offset: usize, n: u64| {
            u64::from_be_bytes(p[offset..offset + 8].try_into().unwrap())
                .checked_add(n)
                .is_some()
        };
        let valid = match kind {
            WRITE => (25..=24 + CHUNK).contains(&p.len()) && fits(16, (p.len() - 24) as u64),
            OUTPUT => {
                (10..=9 + CHUNK).contains(&p.len())
                    && (1..=2).contains(&p[0])
                    && fits(1, (p.len() - 9) as u64)
            }
            CREDIT => {
                p.len() == 13 && (1..=2).contains(&p[0]) && {
                    let n = u32::from_be_bytes(p[9..13].try_into().unwrap());
                    (1..=sub_core::retention::MAX_CREDIT).contains(&(n as usize))
                        && fits(1, u64::from(n))
                }
            }
            ACK => p.len() == 9 && (1..=2).contains(&p[0]),
            _ => {
                return Ok(Self {
                    kind,
                    request,
                    epoch,
                    value: Some(parse_json(p)?),
                    packet,
                });
            }
        };
        if !valid {
            return Err(invalid());
        }
        Ok(Self {
            kind,
            request,
            epoch,
            packet,
            value: None,
        })
    }
    pub fn payload(&self) -> &[u8] {
        &self.packet[72..]
    }
    pub fn value(&self) -> io::Result<&Value> {
        self.value.as_ref().ok_or_else(invalid)
    }
    pub fn into_packet(self) -> Bytes {
        self.packet
    }

    pub fn context(&self) -> &[u8; 48] {
        self.packet[24..72].try_into().unwrap()
    }
    pub fn respond(&self, kind: u8, epoch: u64, value: Value) -> io::Result<Bytes> {
        Self::encode_context(
            kind,
            self.request,
            epoch,
            &serde_json::to_vec(&value)?,
            self.context(),
        )
    }
    pub fn encode_context(
        kind: u8,
        request: u64,
        epoch: u64,
        payload: &[u8],
        context: &[u8; 48],
    ) -> io::Result<Bytes> {
        Self::encode_parts(kind, request, epoch, &[], payload, context)
    }
    /// Encode borrowed payload pieces directly into one owned packet.
    pub fn encode_parts(
        kind: u8,
        request: u64,
        epoch: u64,
        prefix: &[u8],
        payload: &[u8],
        context: &[u8; 48],
    ) -> io::Result<Bytes> {
        let len = prefix
            .len()
            .checked_add(payload.len())
            .ok_or_else(invalid)?;
        if len > crate::MAX_PACKET - 72 {
            return Err(invalid());
        }
        let mut b = BytesMut::with_capacity(72 + len);
        b.extend_from_slice(&[2, kind, 0, 1]);
        b.put_u64(request);
        b.put_u64(epoch);
        b.put_u32(0);
        b.extend_from_slice(context);
        b.extend_from_slice(prefix);
        b.extend_from_slice(payload);
        Ok(Self::decode(b.freeze())?.into_packet())
    }
    pub fn reply_error(&self, code: &str, stage: &str, detail: &str) -> io::Result<Bytes> {
        let payload = serde_json::to_vec(&json!({"status":"error","error":{
            "code":code,"stage":stage,"retry":"never","detail":{"reason":detail}
        }}))
        .map_err(|_| invalid())?;
        Self::encode_context(REPLY, self.request, self.epoch, &payload, self.context())
    }
}

// Canonical text is retained for direct wire projection. Distinct field
// types prevent interchanging identities with the same encoded width.
macro_rules! hex_value {
    ($name:ident, $bytes:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
        #[serde(try_from = "String")]
        pub struct $name(String);

        impl TryFrom<String> for $name {
            type Error = io::Error;
            fn try_from(text: String) -> io::Result<Self> {
                if fixed_hex(&text, $bytes) {
                    Ok(Self(text))
                } else {
                    Err(invalid())
                }
            }
        }
        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}
hex_value!(NamespaceId, 16);
hex_value!(SessionId, 16);
hex_value!(Incarnation, 16);
hex_value!(StartOperation, 16);
hex_value!(SpecDigest, 32);

pub fn fixed_hex(s: &str, bytes: usize) -> bool {
    bytes.checked_mul(2) == Some(s.len())
        && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

struct Bounded(usize, usize);
impl<'de> DeserializeSeed<'de> for Bounded {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        if self.0 > self.1 {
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
        if self.0 >= self.1 {
            return Err(de::Error::custom("depth"));
        }
        let mut v = Vec::new();
        while let Some(x) = a.next_element_seed(Bounded(self.0 + 1, self.1))? {
            if v.len() >= 4096 {
                return Err(de::Error::custom("array limit"));
            }
            v.push(x);
        }
        Ok(v.into())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
        if self.0 >= self.1 {
            return Err(de::Error::custom("depth"));
        }
        let mut v = Map::new();
        while let Some(k) = a.next_key::<String>()? {
            if v.len() >= 128 || v.contains_key(&k) {
                return Err(de::Error::custom("duplicate or excessive keys"));
            }
            v.insert(k, a.next_value_seed(Bounded(self.0 + 1, self.1))?);
        }
        Ok(v.into())
    }
}
pub fn parse_json(b: &[u8]) -> io::Result<Value> {
    parse_control(b, MAX_CONTROL, 16)
}
pub fn parse_control(b: &[u8], limit: usize, depth: usize) -> io::Result<Value> {
    if b.len() > limit {
        return Err(invalid());
    }
    let mut d = serde_json::Deserializer::from_slice(b);
    let v = Bounded(0, depth)
        .deserialize(&mut d)
        .map_err(|_| invalid())?;
    d.end().map_err(|_| invalid())?;
    Ok(v)
}
