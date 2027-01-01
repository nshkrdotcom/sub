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
    match root {
        Some(path) => Listener::bind_independent(path, id),
        None => Listener::bind(id, None),
    }
}
mod admission;
pub mod bootstrap;
mod local;
pub use local::{Authority, handshake, handshake_owned};
pub mod startup;
pub const CHALLENGE: u8 = 2;
pub const AUTH: u8 = 3;
