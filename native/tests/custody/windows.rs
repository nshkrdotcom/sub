use std::{
    fs::File,
    io,
    os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle},
};
use sub_custody::windows::{Prepared, Root};
use windows_sys::Win32::{
    Foundation::*,
    System::{JobObjects::IsProcessInJob, Threading::*},
};
fn check(ok: i32) -> io::Result<()> {
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub(super) fn launch(mode: &str, stdio: [File; 3]) -> io::Result<Root> {
    let mut command = windows_spawn::Command::new(super::image(mode)?);
    command.arg(mode);
    if matches!(mode, "flood" | "force") {
        command
            .args(["", "two words", "a\"b\\", "\u{3bb}"])
            .env("SUB_LAUNCH_TEST", "x=y");
    }
    let root = Prepared::new(command, stdio, None)?.launch()?;
    let mut member = 0;
    // SAFETY: root owns both handles and member is writable.
    check(unsafe {
        IsProcessInJob(
            root.as_handle().as_raw_handle(),
            root.job().as_raw_handle(),
            &mut member,
        )
    })?;
    assert_ne!(member, 0);
    Ok(root)
}
pub(super) fn inherit(file: &File) -> io::Result<()> {
    // SAFETY: the test keeps this extra pipe alive across launch.
    check(unsafe {
        SetHandleInformation(
            file.as_raw_handle(),
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAG_INHERIT,
        )
    })
}

pub(super) fn observe(pid: u32) -> io::Result<OwnedHandle> {
    // SAFETY: retain wait-only handles before the owner is killed, never signal by PID.
    unsafe {
        let h = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
        if h.is_null() {
            return Err(io::Error::last_os_error());
        }
        let h = OwnedHandle::from_raw_handle(h);
        assert_eq!(WaitForSingleObject(h.as_raw_handle(), 0), WAIT_TIMEOUT);
        Ok(h)
    }
}
pub(super) fn wait<const N: usize>(handles: &[OwnedHandle; N]) -> io::Result<()> {
    let raw = handles.each_ref().map(AsRawHandle::as_raw_handle);
    // SAFETY: this independent witness owns all handles for the entire finite wait.
    assert_eq!(
        unsafe { WaitForMultipleObjects(N as u32, raw.as_ptr(), 1, 3000) },
        WAIT_OBJECT_0
    );

    Ok(())
}
