pub use sub_platform::*;
mod admission;
pub mod bootstrap;
mod local;
pub use local::{Authority, handshake};
pub mod startup;
pub mod wire {
    pub use sub_platform::wire::*;
    pub const CHALLENGE: u8 = 2;
    pub const AUTH: u8 = 3;
}
