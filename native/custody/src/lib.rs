//! Exact native process identity, creation, containment and host observations.
use std::{collections::BTreeMap, fs::File, io};
pub mod bootstrap;
#[cfg(target_os = "linux")]
pub mod linux;
pub mod local_channel;
#[cfg(windows)]
pub mod windows;
#[cfg(windows)]
pub mod windows_create;
#[cfg(windows)]
pub mod windows_io;
#[cfg(target_os = "linux")]
pub fn effective_uid() -> u32 {
    unsafe { libc::geteuid() }
}
#[cfg(target_os = "linux")]
pub use linux::{Root, vm_identity};
#[cfg(windows)]
pub use windows::{Root, vm_identity};
#[cfg(not(any(target_os = "linux", windows)))]
compile_error!("Sub native currently supports Linux and Windows only");

/// Owned child bindings consumed by the OS creation transaction. Platform
/// creation attributes stay at this boundary, independent of stream state.
pub struct PreparedChildIo {
    pub stdio: [File; 3],
    pub bootstrap: Option<bootstrap::BootstrapReader>,
}
impl PreparedChildIo {
    /// Closed/discarded standard handles are acquisition resources. They do
    /// not create a managed interaction engine, even in a full helper.
    pub fn null() -> io::Result<Self> {
        let null = if cfg!(windows) { "NUL" } else { "/dev/null" };
        Ok(Self {
            stdio: [
                File::open(null)?,
                File::options().write(true).open(null)?,
                File::options().write(true).open(null)?,
            ],
            bootstrap: None,
        })
    }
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
    pub fn new(input: CommandInput<'_>, child: PreparedChildIo) -> io::Result<Self> {
        if input
            .env
            .keys()
            .any(|key| bootstrap::reserved_environment(key))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "reserved bootstrap locator",
            ));
        }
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
                child.bootstrap,
            )?))
        }
        #[cfg(windows)]
        {
            Ok(Self(NativePrepared::new(
                command,
                child.stdio,
                child.bootstrap,
            )?))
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn null_bindings_have_no_managed_resources() -> io::Result<()> {
        use std::io::{Read, Write};
        let PreparedChildIo {
            stdio: [mut input, mut output, mut error],
            bootstrap,
        } = PreparedChildIo::null()?;
        assert!(bootstrap.is_none());
        assert_eq!(input.read(&mut [0])?, 0);
        output.write_all(b"discarded")?;
        error.write_all(b"discarded")?;
        Ok(())
    }
}
