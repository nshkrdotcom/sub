use super::{denied, invalid};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::windows::{
        fs::OpenOptionsExt,
        io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Component, Path, Prefix},
    ptr::null_mut,
};
use windows_spawn::{Child, Command, CreationFlags, SpawnOptions};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::{GetSecurityInfo, SE_FILE_OBJECT},
        *,
    },
    Storage::FileSystem::*,
    System::{
        JobObjects::IsProcessInJob,
        Threading::{GetCurrentProcess, GetProcessId, WaitForSingleObject},
    },
};

#[path = "../../../platform/src/windows_create.rs"]
mod creation;

pub(super) fn principal() -> io::Result<String> {
    let mut buffer = [0usize; 128];
    let user = creation::token_user(&mut buffer)?;
    // SAFETY: TokenUser returned a validated SID in this live aligned buffer.
    let bytes = unsafe {
        let len = GetLengthSid(user) as usize;
        std::slice::from_raw_parts(user.cast::<u8>(), len)
    };
    Ok(super::local::digest(bytes))
}

pub(super) fn open_file(
    path: &Path,
    create: bool,
    exclusive: bool,
    write: bool,
) -> io::Result<File> {
    if exclusive || create {
        return creation::create_file(path, exclusive, write);
    }
    OpenOptions::new()
        .read(true)
        .write(write)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}
struct Descriptor(PSECURITY_DESCRIPTOR);
impl Drop for Descriptor {
    fn drop(&mut self) {
        // SAFETY: the descriptor returned by GetSecurityInfo is LocalAlloc-owned.
        unsafe {
            LocalFree(self.0);
        }
    }
}
fn private_acl(file: &File) -> io::Result<()> {
    // SAFETY: every output buffer is live/aligned and native handles are
    // transferred once. All SID pointers remain inside the live token or SD.
    unsafe {
        let mut buffer = [0usize; 128];
        let user = creation::token_user(&mut buffer)?;
        let (mut owner, mut dacl, mut sd) = (null_mut(), null_mut(), null_mut());
        let status = GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut dacl,
            null_mut(),
            &mut sd,
        );
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        let _descriptor = Descriptor(sd);
        if owner.is_null() || dacl.is_null() || EqualSid(owner, user) == 0 {
            return Err(denied("namespace owner or DACL is not private"));
        }
        let count = (*dacl).AceCount;
        if count == 0 || count > 16 {
            return Err(denied("unexpected namespace DACL"));
        }
        for index in 0..u32::from(count) {
            let mut ace = null_mut();
            if GetAce(dacl, index, &mut ace) == 0 || ace.is_null() {
                return Err(io::Error::last_os_error());
            }
            // Only ordinary ACCESS_ALLOWED_ACE (type 0) for user or SYSTEM.
            // Reject unknown, object-specific and callback ACE types.
            let header = &*ace.cast::<ACE_HEADER>();
            if header.AceType != 0
                || usize::from(header.AceSize) < std::mem::size_of::<ACCESS_ALLOWED_ACE>()
            {
                return Err(denied("unsupported namespace ACE"));
            }
            let sid = (&raw const (*ace.cast::<ACCESS_ALLOWED_ACE>()).SidStart)
                .cast_mut()
                .cast();
            if IsValidSid(sid) == 0
                || (EqualSid(sid, user) == 0 && IsWellKnownSid(sid, WinLocalSystemSid) == 0)
            {
                return Err(denied("namespace DACL permits another principal"));
            }
        }
    }
    Ok(())
}
pub(super) fn check_file(file: &File, directory: bool) -> io::Result<()> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: live handle and correctly sized output.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        || (!directory && info.nNumberOfLinks != 1)
        || unsafe { GetFileType(file.as_raw_handle()) } != FILE_TYPE_DISK
    {
        return Err(denied("nonregular namespace object"));
    }
    private_acl(file)
}
pub(super) fn check_directory(path: &Path) -> io::Result<()> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    check_file(&file, true)
}
pub(super) fn check_namespace(path: &Path) -> io::Result<()> {
    let drive = match path.components().next() {
        Some(Component::Prefix(p)) => match p.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => drive,
            _ => return Err(invalid("namespace must use a local drive path")),
        },
        _ => return Err(invalid("namespace must use a local drive path")),
    };
    let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
    // DRIVE_FIXED = 3. Mapped remote drives are not a qualified lock domain.
    if unsafe { GetDriveTypeW(root.as_ptr()) } != 3 {
        return Err(denied("namespace must be on a fixed local drive"));
    }
    if path
        .components()
        .any(|c| matches!(c, Component::CurDir | Component::ParentDir))
    {
        return Err(invalid(
            "namespace path must not contain relative components",
        ));
    }
    // Parent chain is operator-provisioned and trusted. Do not traverse
    // reparse points. Revalidate the actual directory's owner and DACL.
    for parent in path.ancestors() {
        use std::os::windows::fs::MetadataExt;
        let m = fs::symlink_metadata(parent)?;
        if !m.is_dir() || m.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(denied("namespace reparse or non-directory ancestor"));
        }
    }
    check_directory(path)
}
pub(super) fn create_directory(path: &Path) -> io::Result<()> {
    // The verified private parent supplies inheritable user/SYSTEM ACEs.
    creation::create_directory(path)?;
    check_directory(path)
}
pub(super) fn sync_directory(_path: &Path) -> io::Result<()> {
    // Atomic same-directory rename plus file flush covers controller/process
    // loss. No power-loss or storage recovery guarantee.
    Ok(())
}
fn outside_jobs(handle: windows_sys::Win32::Foundation::HANDLE) -> io::Result<()> {
    let mut member = 0;
    // SAFETY: live process handle; null Job asks about any enclosing Job.
    if unsafe { IsProcessInJob(handle, null_mut(), &mut member) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if member != 0 {
        return Err(denied("residual_job"));
    }
    Ok(())
}
pub(super) fn check_owner_placement() -> io::Result<()> {
    outside_jobs(unsafe { GetCurrentProcess() })
}
pub(super) fn child_pid(child: &Child) -> io::Result<u32> {
    // SAFETY: owned live child handle, as in the existing Windows Root.
    let pid = unsafe { GetProcessId(child.as_handle().as_raw_handle()) };
    if pid == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(pid)
    }
}
pub(super) fn spawn(
    exe: &Path,
    dir: &Path,
    args: &[String],
    reader: io::PipeReader,
    notify: io::PipeWriter,
) -> io::Result<Child> {
    let mut command = Command::new(exe);
    command
        .args(args)
        .current_dir(dir)
        .env_clear()
        .stdin(File::from(OwnedHandle::from(reader)))
        .stdout(File::from(OwnedHandle::from(notify)))
        .stderr(OpenOptions::new().write(true).open("NUL")?);
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    let suspended = command.spawn_suspended_with(SpawnOptions::new().creation_flags(
        CreationFlags::BREAKAWAY_FROM_JOB
            | CreationFlags::DETACHED_PROCESS
            | CreationFlags::NEW_PROCESS_GROUP,
    ))?;
    // windows-spawn transfers only the bootstrap pipes and NUL stderr. A failed residual
    // membership query or positive membership drops the suspended child;
    // the library terminates it, and it never gets to claim a reservation.
    if let Err(error) = outside_jobs(suspended.as_handle().as_raw_handle()) {
        let witness = suspended.as_handle().try_clone_to_owned()?;
        drop(suspended);
        // SAFETY: independently owned handle to the exact suspended process.
        if unsafe { WaitForSingleObject(witness.as_raw_handle(), 5000) } != 0 {
            return Err(io::Error::other(format!(
                "{error}; suspended owner rollback unconfirmed"
            )));
        }
        return Err(error);
    }
    suspended.resume()
}

pub(super) fn endpoint(_dir: &Path, commitment: &str) -> io::Result<String> {
    Ok(format!(r"\\.\pipe\sub-local-{commitment}"))
}
pub(super) fn check_socket(_path: &Path) -> io::Result<()> {
    Err(denied("unexpected socket entry on Windows"))
}
pub(super) fn bootstrap_reader() -> io::Result<File> {
    // SAFETY: this internal command is the sole user of inherited stdin.
    // The stdio wrapper does not own the handle. Transfer once, never reuse it.
    let raw = io::stdin().as_raw_handle();
    if raw.is_null() || raw == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
        return Err(invalid("missing bootstrap handle"));
    }
    Ok(unsafe { File::from_raw_handle(raw) })
}

pub(super) fn retire_stale_endpoint(_dir: &Path) -> io::Result<()> {
    Ok(())
}
