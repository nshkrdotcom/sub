//! Independent fixture reader for the one-shot launch record. Deliberately
//! does not call Sub's production parser or its digest implementation.
use std::{fs::{File, OpenOptions}, io::{self, Read, Write}, path::Path};

fn invalid() -> io::Error { io::ErrorKind::InvalidData.into() }

#[cfg(target_os = "linux")]
fn take_reader() -> io::Result<File> {
    use std::os::fd::FromRawFd;
    let value = std::env::var("SUB_BOOTSTRAP_FD").map_err(|_| invalid())?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) { return Err(invalid()); }
    let fd = value.parse::<i32>().map_err(|_| invalid())?;
    if fd < 3 { return Err(invalid()); }
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // This fixture has not started threads or loaded any foreign runtime.
    unsafe { std::env::remove_var("SUB_BOOTSTRAP_FD"); }
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(windows)]
fn take_reader() -> io::Result<File> {
    use std::os::windows::io::FromRawHandle;
    use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};
    let value = std::env::var("SUB_BOOTSTRAP_HANDLE").map_err(|_| invalid())?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) { return Err(invalid()); }
    let raw = value.parse::<usize>().map_err(|_| invalid())?;
    if raw == 0 || raw == usize::MAX { return Err(invalid()); }
    let handle = raw as *mut std::ffi::c_void;
    if unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) } == 0 {
        return Err(io::Error::last_os_error());
    }
    unsafe { std::env::remove_var("SUB_BOOTSTRAP_HANDLE"); }
    Ok(unsafe { File::from_raw_handle(handle) })
}

fn create(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

pub fn consume(path: &Path, descendant: bool) -> io::Result<()> {
    let mut reader = take_reader()?;
    if descendant {
        #[cfg(target_os = "linux")]
        let raw = { use std::os::fd::AsRawFd; reader.as_raw_fd() as usize };
        #[cfg(windows)]
        let raw = { use std::os::windows::io::AsRawHandle; reader.as_raw_handle() as usize };
        let status = std::process::Command::new(std::env::current_exe()?)
            .args(["bootstrap-descendant-probe", &raw.to_string()]).status()?;
        if !status.success() { return Err(invalid()); }
    }
    let mut length = [0; 4];
    reader.read_exact(&mut length)?;
    let n = u32::from_be_bytes(length) as usize;
    if n > 4096 { return Err(invalid()); }
    let mut bytes = vec![0; n];
    reader.read_exact(&mut bytes)?;
    let mut extra = [0];
    if reader.read(&mut extra)? != 0 { return Err(invalid()); }
    drop(reader);
    create(path)?.write_all(&bytes)
}

pub fn early_close(path: &Path) -> io::Result<()> {
    drop(take_reader()?);
    create(path)?.write_all(b"reader-closed")
}

pub fn descendant_probe(raw: &str) -> io::Result<()> {
    if std::env::var_os("SUB_BOOTSTRAP_FD").is_some()
        || std::env::var_os("SUB_BOOTSTRAP_HANDLE").is_some() { return Err(invalid()); }
    let raw = raw.parse::<usize>().map_err(|_| invalid())?;
    #[cfg(target_os = "linux")]
    if unsafe { libc::fcntl(raw as i32, libc::F_GETFD) } >= 0 { return Err(invalid()); }
    #[cfg(windows)]
    {
        let mut flags = 0;
        if unsafe { windows_sys::Win32::Foundation::GetHandleInformation(
            raw as *mut std::ffi::c_void, &mut flags) } != 0 { return Err(invalid()); }
    }
    Ok(())
}
