//! Bounded duplex framing with strict EOF, including EOF just after a prefix.
use bytes::{BufMut, Bytes, BytesMut};
use std::io;
use tokio_util::codec::{Decoder, Encoder, Framed};

pub struct PacketCodec {
    maximum: usize,
}
pub type Carrier<T> = Framed<T, PacketCodec>;
impl PacketCodec {
    pub fn new(maximum: usize) -> Self {
        Self { maximum }
    }
    pub fn set_maximum(&mut self, maximum: usize) {
        self.maximum = maximum;
    }
}
impl Decoder for PacketCodec {
    type Item = Bytes;
    type Error = io::Error;
    fn decode(&mut self, input: &mut BytesMut) -> io::Result<Option<Bytes>> {
        if input.len() < 4 {
            return Ok(None);
        }
        let size = u32::from_be_bytes(input[..4].try_into().unwrap()) as usize;
        if size < crate::HEADER || size > self.maximum {
            return Err(crate::invalid());
        }
        let total = size.checked_add(4).ok_or_else(crate::invalid)?;
        if input.len() < total {
            input.reserve(total - input.len());
            return Ok(None);
        }
        Ok(Some(input.split_to(total).freeze().slice(4..)))
    }
    fn decode_eof(&mut self, input: &mut BytesMut) -> io::Result<Option<Bytes>> {
        match self.decode(input)? {
            Some(frame) => Ok(Some(frame)),
            None if input.is_empty() => Ok(None),
            None => Err(io::ErrorKind::UnexpectedEof.into()),
        }
    }
}
impl Encoder<Bytes> for PacketCodec {
    type Error = io::Error;
    fn encode(&mut self, bytes: Bytes, output: &mut BytesMut) -> io::Result<()> {
        if bytes.len() < crate::HEADER || bytes.len() > self.maximum {
            return Err(crate::invalid());
        }
        output.reserve(4 + bytes.len());
        output.put_u32(bytes.len() as u32);
        output.extend_from_slice(&bytes);
        Ok(())
    }
}
pub fn framed<T>(io: T, maximum: usize) -> Framed<T, PacketCodec> {
    Framed::new(io, PacketCodec::new(maximum))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prefix_only_eof_and_oversize_are_not_clean_disconnects() {
        let mut codec = PacketCodec::new(4096);
        assert!(
            codec
                .decode_eof(&mut BytesMut::from(&128_u32.to_be_bytes()[..]))
                .is_err()
        );
        assert!(
            codec
                .decode(&mut BytesMut::from(&4097_u32.to_be_bytes()[..]))
                .is_err()
        );
        assert!(codec.decode_eof(&mut BytesMut::new()).unwrap().is_none());
    }
}
