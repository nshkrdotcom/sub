//! Fixture marker gates. Arm before checking to avoid losing a publication.
//! A directory notification only prompts another check of the exact marker.
use std::{
    io,
    path::Path,
    time::{Duration, Instant},
};

pub(super) fn wait(path: &Path, size: u64, timeout: Duration) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    let ready = || match path.metadata() {
        Ok(m) if m.is_file() => Ok(m.len() >= size),
        Ok(_) => Err(io::ErrorKind::InvalidData.into()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    };
    if ready()? {
        return Ok(());
    }
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    #[cfg(target_os = "linux")]
    let notification = {
        use rustix::fs::inotify::*;
        let fd = init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK)?;
        add_watch(
            &fd,
            parent,
            WatchFlags::CREATE
                | WatchFlags::MOVED_TO
                | WatchFlags::MODIFY
                | WatchFlags::CLOSE_WRITE,
        )?;
        fd
    };
    #[cfg(windows)]
    let notification = Notification::new(parent)?;
    while !ready()? {
        let left = deadline
            .checked_duration_since(Instant::now())
            .ok_or(io::ErrorKind::TimedOut)?;
        #[cfg(target_os = "linux")]
        {
            use rustix::event::{PollFd, PollFlags, poll};
            let limit = left.try_into().map_err(io::Error::other)?;
            if poll(
                &mut [PollFd::new(&notification, PollFlags::IN)],
                Some(&limit),
            )? == 0
            {
                return Err(io::ErrorKind::TimedOut.into());
            }
            rustix::io::read(&notification, &mut [0u8; 4096])?;
        }
        #[cfg(windows)]
        notification.next(left)?;
    }
    Ok(())
}

#[cfg(windows)]
use windows_sys::Win32::{
    Foundation::*, Storage::FileSystem::*, System::Threading::WaitForSingleObject,
};
#[cfg(windows)]
struct Notification(HANDLE);

#[cfg(windows)]
impl Notification {
    fn new(parent: &Path) -> io::Result<Self> {
        use std::os::windows::ffi::OsStrExt;
        let name: Vec<_> = parent.as_os_str().encode_wide().chain([0]).collect();
        // SAFETY: terminated local path. Drop owns the notification handle.
        let handle = unsafe {
            FindFirstChangeNotificationW(
                name.as_ptr(),
                0,
                FILE_NOTIFY_CHANGE_FILE_NAME
                    | FILE_NOTIFY_CHANGE_LAST_WRITE
                    | FILE_NOTIFY_CHANGE_SIZE,
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(handle))
    }
    fn next(&self, left: Duration) -> io::Result<()> {
        // SAFETY: rearm the live notification before rechecking the marker.
        unsafe {
            match WaitForSingleObject(self.0, left.as_millis().max(1) as u32) {
                WAIT_OBJECT_0 if FindNextChangeNotification(self.0) != 0 => Ok(()),
                WAIT_TIMEOUT => Err(io::ErrorKind::TimedOut.into()),
                _ => Err(io::Error::last_os_error()),
            }
        }
    }
}
#[cfg(windows)]
impl Drop for Notification {
    fn drop(&mut self) {
        // SAFETY: close only this owned notification handle.
        unsafe {
            FindCloseChangeNotification(self.0);
        }
    }
}
