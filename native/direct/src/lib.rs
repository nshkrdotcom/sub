#[cfg(feature = "managed")]
#[path = "../../product/data_lane.rs"]
mod data_lane;
#[path = "../../product/session/mod.rs"]
pub mod session;

#[cfg(feature = "managed")]
fn data_listener(
    id: &str,
    root: Option<&std::path::Path>,
) -> std::io::Result<sub_custody::local_channel::Listener> {
    use sub_custody::local_channel::Listener;
    Listener::bind(id, root)
}
pub mod remote;
pub mod startup;
pub mod wire {
    use std::io;
    use sub_wire::*;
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
            if hello.minor != 0
                || !fixed_hex(&hello.vm_identity, 32)
                || frame.subject
                    != Subject::control([
                        hello.namespace_id.as_str(),
                        hello.session_id.as_str(),
                        hello.incarnation.as_str(),
                    ])?
            {
                return Err(invalid());
            }
            Ok(hello)
        }
    }
}
