//! Pure policy. The native shell supplies observations and runs all effects.
#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

/// Maximum data bytes per native input or output frame.
pub const CHUNK: usize = 64 * 1024;

pub mod input;
pub mod lifecycle;
pub mod owner;
pub mod retention;

pub mod control_flights;
pub mod data_binding;
pub mod direct_lease;
pub mod interaction;
