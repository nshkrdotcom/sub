//! Pure policy. The native shell supplies observations and runs all effects.
#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;
pub mod input;
pub mod lifecycle;
pub mod owner;
pub mod retention;
