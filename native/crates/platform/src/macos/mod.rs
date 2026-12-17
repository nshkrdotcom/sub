//! Unsupported platform adapter; no Darwin process semantics are advertised.
use super::*;
pub fn capabilities() -> Value {
    json!({"platform":std::env::consts::OS,"supported":false,"terminal":"none","recoverable":false,"vm_death_watch":false,"containment_available":[]})
}
pub fn spawn(_: &Spec, _: impl FnMut(u8, Reader)) -> io::Result<Launched> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "unsupported_platform",
    ))
}
pub fn watch(_: u32) -> io::Result<Box<dyn VmWatch>> {
    Err(unsupported())
}
pub fn detach(_: &mut std::process::Command) {}

pub fn boot_identity() -> io::Result<String> {
    Err(unsupported())
}
pub fn identity(_: u32) -> io::Result<String> {
    Err(unsupported())
}
pub fn watch_identity(_: u32, _: &str) -> io::Result<Box<dyn VmWatch>> {
    Err(unsupported())
}
