//! Inner native frame validation. The outer packet codec owns the length prefix.
use bytes::{BufMut, Bytes, BytesMut};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value, json};
use std::{cell::Cell, fmt, io};

pub const MAX_CONTROL: usize = 245_760;
pub const MAX_NODES: usize = 16_384;
pub const PROTOCOL_MAJOR: u8 = 3;
pub const PROTOCOL_MINOR: u8 = 0;
pub use sub_core::CHUNK;
pub const HEADER: usize = 128;
pub const MAX_DATA: usize = HEADER + 24 + CHUNK;
pub const MAX_METADATA: usize = 4096;
pub const CONTROL_ROLE: u8 = 0;
pub const DATA_ROLE: u8 = 1;
pub const HELLO: u8 = 1;
pub const CHALLENGE: u8 = 2;
pub const AUTH: u8 = 3;
pub const ATTACHED: u8 = 4;
pub const SNAPSHOT: u8 = 5;
pub const SNAPSHOT_REPLY: u8 = 6;
pub const DATA_OFFER: u8 = 7;
pub const BIND_DATA: u8 = 8;
pub const UNBIND_DATA: u8 = 9;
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

/// Fixed native subject. Authenticated host identity belongs to the handshake,
/// never to an attacker-selected frame string. Data generation is independent
/// of custody attachment epoch, and zero is control-only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Subject {
    pub role: u8,
    pub generation: u64,
    pub namespace: [u8; 16],
    pub session: [u8; 16],
    pub incarnation: [u8; 16],
}
impl Subject {
    pub fn control(ids: [&str; 3]) -> io::Result<Self> {
        fn id(text: &str) -> io::Result<[u8; 16]> {
            if !fixed_hex(text, 16) {
                return Err(invalid());
            }
            let mut bytes = [0; 16];
            for (index, out) in bytes.iter_mut().enumerate() {
                *out = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16)
                    .map_err(|_| invalid())?;
            }
            if bytes == [0; 16] {
                return Err(invalid());
            }
            Ok(bytes)
        }
        Ok(Self {
            role: CONTROL_ROLE,
            generation: 0,
            namespace: id(ids[0])?,
            session: id(ids[1])?,
            incarnation: id(ids[2])?,
        })
    }
    pub fn data(self, generation: u64) -> io::Result<Self> {
        if generation == 0 {
            return Err(invalid());
        }
        Ok(Self {
            role: DATA_ROLE,
            generation,
            ..self
        })
    }
    pub fn valid(self) -> bool {
        self.namespace != [0; 16]
            && self.session != [0; 16]
            && self.incarnation != [0; 16]
            && matches!(
                (self.role, self.generation),
                (CONTROL_ROLE, 0) | (DATA_ROLE, 1..=u64::MAX)
            )
    }
}

pub fn allowed_kind(role: u8, kind: u8) -> bool {
    match role {
        CONTROL_ROLE => matches!(
            kind,
            HELLO
                | CHALLENGE
                | AUTH
                | ATTACHED
                | SNAPSHOT
                | SNAPSHOT_REPLY
                | DATA_OFFER
                | BIND_DATA
                | UNBIND_DATA
                | START
                | OP_STATUS
                | INTERRUPT
                | KILL
                | CANCEL
                | RELEASE
                | EVENT
                | EVENT_ACK
                | PING
                | PONG
                | REPLY
        ),
        DATA_ROLE => matches!(
            kind,
            HELLO
                | ATTACHED
                | WRITE
                | CLOSE_STDIN
                | OP_STATUS
                | CREDIT
                | OUTPUT
                | ACK
                | GAP
                | STREAM_END
                | REPLY
        ),
        _ => false,
    }
}

/// One decoded packet, one bounded JSON parse, and raw slices into its owned
/// bytes. Debug never prints application/bootstrap payloads or bearer tickets.
pub struct Frame {
    pub kind: u8,
    pub request: u64,
    pub epoch: u64,
    pub subject: Subject,
    packet: Bytes,
    value: Option<Value>,
}
impl fmt::Debug for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frame")
            .field("kind", &self.kind)
            .field("request", &self.request)
            .field("epoch", &self.epoch)
            .field("subject", &self.subject)
            .field("bytes", &self.packet.len())
            .finish()
    }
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
        if !(HEADER..=crate::MAX_PACKET).contains(&packet.len())
            || packet[0] != PROTOCOL_MAJOR
            || packet[3] != PROTOCOL_MINOR
            || packet[76..80] != [0; 4]
            || packet[80..96] == [0; 16]
            || packet[96..104] == [0; 8]
            || packet[112..128] == [0; 16]
        {
            return Err(invalid());
        }
        let kind = packet[1];
        let request = u64::from_be_bytes(packet[4..12].try_into().unwrap());
        let epoch = u64::from_be_bytes(packet[12..20].try_into().unwrap());
        let subject = Subject {
            role: packet[2],
            generation: u64::from_be_bytes(packet[20..28].try_into().unwrap()),
            namespace: packet[28..44].try_into().unwrap(),
            session: packet[44..60].try_into().unwrap(),
            incarnation: packet[60..76].try_into().unwrap(),
        };
        if !subject.valid()
            || !allowed_kind(subject.role, kind)
            || (subject.role == DATA_ROLE && (epoch == 0 || packet.len() > MAX_DATA))
            || (epoch == 0 && packet.len() > MAX_METADATA)
            || (subject.role == CONTROL_ROLE
                && matches!(kind, CHALLENGE | PING | PONG | UNBIND_DATA | CANCEL | KILL)
                && packet.len() > MAX_METADATA)
            || (request == 0
                && !(subject.role == CONTROL_ROLE
                    && (kind == EVENT || (kind == CHALLENGE && epoch > 0))))
            || (kind == EVENT && (request != 0 || epoch == 0))
        {
            return Err(invalid());
        }
        let p = &packet[HEADER..];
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
                if subject.role == DATA_ROLE && packet.len() > MAX_METADATA {
                    return Err(invalid());
                }
                let value = parse_json(p)?;
                if kind == CLOSE_STDIN && value != json!({}) {
                    return Err(invalid());
                }
                return Ok(Self {
                    kind,
                    request,
                    epoch,
                    subject,
                    value: Some(value),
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
            subject,
            packet,
            value: None,
        })
    }
    pub fn payload(&self) -> &[u8] {
        &self.packet[HEADER..]
    }
    pub fn value(&self) -> io::Result<&Value> {
        self.value.as_ref().ok_or_else(invalid)
    }
    pub fn into_packet(self) -> Bytes {
        self.packet
    }
    pub fn context(&self) -> &[u8; 48] {
        self.packet[80..128].try_into().unwrap()
    }
    pub fn respond(&self, kind: u8, epoch: u64, value: Value) -> io::Result<Bytes> {
        Self::encode_context(
            kind,
            self.request,
            epoch,
            self.subject,
            &encode_json(&value)?,
            self.context(),
        )
    }
    pub fn encode_context(
        kind: u8,
        request: u64,
        epoch: u64,
        subject: Subject,
        payload: &[u8],
        context: &[u8; 48],
    ) -> io::Result<Bytes> {
        Self::encode_parts(kind, request, epoch, subject, &[], payload, context)
    }
    pub fn encode_parts(
        kind: u8,
        request: u64,
        epoch: u64,
        subject: Subject,
        prefix: &[u8],
        payload: &[u8],
        context: &[u8; 48],
    ) -> io::Result<Bytes> {
        let len = prefix
            .len()
            .checked_add(payload.len())
            .ok_or_else(invalid)?;
        let cap = if subject.role == DATA_ROLE {
            MAX_DATA
        } else {
            crate::MAX_PACKET
        };
        if len > cap - HEADER {
            return Err(invalid());
        }
        let mut b = BytesMut::with_capacity(HEADER + len);
        b.extend_from_slice(&[PROTOCOL_MAJOR, kind, subject.role, PROTOCOL_MINOR]);
        b.put_u64(request);
        b.put_u64(epoch);
        b.put_u64(subject.generation);
        b.extend_from_slice(&subject.namespace);
        b.extend_from_slice(&subject.session);
        b.extend_from_slice(&subject.incarnation);
        b.put_u32(0);
        b.extend_from_slice(context);
        b.extend_from_slice(prefix);
        b.extend_from_slice(payload);
        Ok(Self::decode(b.freeze())?.into_packet())
    }
    pub fn reply_error(&self, code: &str, stage: &str, detail: &str) -> io::Result<Bytes> {
        self.respond(
            REPLY,
            self.epoch,
            json!({"status":"error","error":{
            "code":code,"stage":stage,"retry":"never","detail":{"reason":detail}}}),
        )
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

struct Bounded<'a> {
    depth: usize,
    max_depth: usize,
    nodes: &'a Cell<usize>,
}
impl<'de> DeserializeSeed<'de> for Bounded<'_> {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        if self.depth > self.max_depth || self.nodes.get() >= MAX_NODES {
            return Err(de::Error::custom("depth"));
        }
        self.nodes.set(self.nodes.get() + 1);
        d.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for Bounded<'_> {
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
        if self.depth >= self.max_depth {
            return Err(de::Error::custom("depth"));
        }
        let mut v = Vec::new();
        while let Some(x) = a.next_element_seed(Bounded {
            depth: self.depth + 1,
            max_depth: self.max_depth,
            nodes: self.nodes,
        })? {
            if v.len() >= 4096 {
                return Err(de::Error::custom("array limit"));
            }
            v.push(x);
        }
        Ok(v.into())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
        if self.depth >= self.max_depth {
            return Err(de::Error::custom("depth"));
        }
        let mut v = Map::new();
        while let Some(k) = a.next_key::<String>()? {
            if v.len() >= 128 || v.contains_key(&k) {
                return Err(de::Error::custom("duplicate or excessive keys"));
            }
            v.insert(
                k,
                a.next_value_seed(Bounded {
                    depth: self.depth + 1,
                    max_depth: self.max_depth,
                    nodes: self.nodes,
                })?,
            );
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
    let nodes = Cell::new(0);
    let v = Bounded {
        depth: 0,
        max_depth: depth,
        nodes: &nodes,
    }
    .deserialize(&mut d)
    .map_err(|_| invalid())?;
    d.end().map_err(|_| invalid())?;
    Ok(v)
}

/// Preflight the complete value before encoding and retain a hard writer cap.
/// `to_writer` streams strings directly to this bounded buffer; no temporary
/// unbounded JSON representation is allocated and measured after the fact.
pub fn encode_json(value: &Value) -> io::Result<Vec<u8>> {
    fn visit(value: &Value, depth: usize, nodes: &mut usize) -> io::Result<()> {
        if depth > 16 || *nodes >= MAX_NODES {
            return Err(invalid());
        }
        *nodes += 1;
        match value {
            Value::Array(items) => {
                if depth >= 16 || items.len() > 4096 {
                    return Err(invalid());
                }
                for item in items {
                    visit(item, depth + 1, nodes)?;
                }
            }
            Value::Object(items) => {
                if depth >= 16 || items.len() > 128 {
                    return Err(invalid());
                }
                for item in items.values() {
                    visit(item, depth + 1, nodes)?;
                }
            }
            Value::Number(number) if !number.is_i64() && !number.is_u64() => return Err(invalid()),
            _ => {}
        }
        Ok(())
    }
    struct Limited(Vec<u8>);
    impl io::Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > MAX_CONTROL.saturating_sub(self.0.len()) {
                return Err(invalid());
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    visit(value, 0, &mut 0)?;
    let mut buffer = Limited(Vec::new());
    serde_json::to_writer(&mut buffer, value).map_err(io::Error::other)?;
    Ok(buffer.0)
}
