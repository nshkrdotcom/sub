pub use sub_platform::*;
pub mod startup;
pub mod wire {
    use std::io;
    pub use sub_platform::wire::*;
    /// Direct HELLO. Local authenticated attachments have a separate handshake.
    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Hello {
        pub namespace_id: NamespaceId,
        pub session_id: SessionId,
        pub incarnation: Incarnation,
        pub vm_identity: String,
        pub minor: u8,
    }
    impl Hello {
        pub fn parse(frame: &Frame) -> io::Result<Self> {
            if (frame.kind, frame.request, frame.epoch) != (HELLO, 1, 0) {
                return Err(invalid());
            }
            let hello =
                <Self as serde::Deserialize>::deserialize(frame.value()?).map_err(|_| invalid())?;
            if hello.minor != 0 || !fixed_hex(&hello.vm_identity, 32) {
                return Err(invalid());
            }
            Ok(hello)
        }
    }
}
