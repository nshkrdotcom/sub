//! Exact native process identity, creation, containment and host observations.
use std::{collections::BTreeMap, fs::File, io};
#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(windows)]
pub mod windows;
#[cfg(windows)]
pub mod windows_create;
#[cfg(target_os = "linux")]
pub use linux::{Root, vm_identity};
#[cfg(windows)]
pub use windows::{Root, vm_identity};
#[cfg(not(any(target_os = "linux", windows)))]
compile_error!("Sub native currently supports Linux and Windows only");

/// Owned child bindings consumed by the OS creation transaction. Platform
/// creation attributes stay at this boundary, independent of stream state.
pub struct ChildBindings {
    pub stdio: [File; 3],
}
pub struct CommandInput<'a> {
    pub executable: &'a str,
    pub args: &'a [String],
    pub cwd: &'a str,
    pub env: &'a BTreeMap<String, String>,
    pub group: bool,
}
#[cfg(target_os = "linux")]
type Command = std::process::Command;
#[cfg(windows)]
type Command = windows_spawn::Command;
#[cfg(target_os = "linux")]
type NativePrepared = linux::Prepared;
#[cfg(windows)]
type NativePrepared = windows::Prepared;
/// Complete platform attributes and owned child resources, ready for the
/// guardian's single-use permit. There is no I/O-engine dependency.
pub struct PreparedLaunch(NativePrepared);
impl PreparedLaunch {
    pub fn new(input: CommandInput<'_>, child: ChildBindings) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        if input.group {
            linux::prepare_group()?;
        }
        let mut command = Command::new(input.executable);
        command
            .args(input.args)
            .current_dir(input.cwd)
            .env_clear()
            .envs(input.env);
        #[cfg(target_os = "linux")]
        {
            Ok(Self(NativePrepared::new(
                command,
                child.stdio,
                input.group,
            )?))
        }
        #[cfg(windows)]
        {
            Ok(Self(NativePrepared::new(command, child.stdio)?))
        }
    }
    /// Synchronous creation stays on the long-lived guardian creator thread.
    pub fn launch(self) -> io::Result<Root> {
        self.0.launch()
    }
}

pub fn scopes() -> &'static [&'static str] {
    #[cfg(windows)]
    {
        &["strong"]
    }
    #[cfg(target_os = "linux")]
    if linux::group_available() {
        &["root", "group"]
    } else {
        &["root"]
    }
}
pub fn check_cwd(cwd: &str) -> io::Result<()> {
    if !std::fs::metadata(cwd)?.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    #[cfg(target_os = "linux")]
    rustix::fs::access(cwd, rustix::fs::Access::EXEC_OK)?;
    Ok(())
}
pub fn random() -> io::Result<[u8; 32]> {
    let mut bytes = [0; 32];
    getrandom::getrandom(&mut bytes).map_err(|_| io::Error::other("OS entropy unavailable"))?;
    Ok(bytes)
}
