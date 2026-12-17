//! Windows owner/SID checks for private native state and local IPC.
use std::{
    ffi::c_void,
    fs::File,
    io,
    mem::size_of,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    ptr::{null, null_mut},
};
use windows_sys::Win32::{
    Foundation::*,
    Security::{Authorization::*, *},
    Storage::FileSystem::*,
    System::Threading::*,
};

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "state or peer identity is not private to the current user",
    )
}
fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}
fn token(process: HANDLE) -> io::Result<OwnedHandle> {
    token_with_access(process, TOKEN_QUERY)
}
fn token_with_access(process: HANDLE, access: u32) -> io::Result<OwnedHandle> {
    let mut handle = null_mut();
    if unsafe { OpenProcessToken(process, access, &mut handle) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}
// Store the TOKEN_USER in aligned storage. Its SID points into this buffer,
// so neither buffer may be freed before EqualSid returns.
fn token_user(token: &OwnedHandle) -> io::Result<Vec<usize>> {
    let mut len = 0u32;
    unsafe {
        GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut len);
    }
    if len == 0 || len > 65_536 {
        return Err(io::Error::last_os_error());
    }
    let mut buf = vec![0usize; (len as usize).div_ceil(size_of::<usize>())];
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buf.as_mut_ptr().cast(),
            len,
            &mut len,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(buf)
}

struct User(Vec<usize>);
impl User {
    fn for_process(process: HANDLE) -> io::Result<Self> {
        Ok(Self(token_user(&token(process)?)?))
    }
    fn current() -> io::Result<Self> {
        Self::for_process(unsafe { GetCurrentProcess() })
    }
    fn sid(&self) -> PSID {
        unsafe { (*self.0.as_ptr().cast::<TOKEN_USER>()).User.Sid }
    }
    fn string(&self) -> io::Result<String> {
        let mut text = null_mut();
        if unsafe { ConvertSidToStringSidW(self.sid(), &mut text) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let allocation = LocalAllocation(text.cast());
        let mut len = 0;
        // Win32 returns a NUL-terminated SID string allocated by LocalAlloc.
        while unsafe { *text.add(len) } != 0 {
            len += 1;
        }
        let result = String::from_utf16(unsafe { std::slice::from_raw_parts(text, len) })
            .map_err(io::Error::other);
        drop(allocation);
        result
    }
}
/// The process handle is held by the caller for the full token comparison.
pub fn same_user(process: &OwnedHandle) -> io::Result<bool> {
    let ours = User::current()?;
    let theirs = User::for_process(process.as_raw_handle())?;
    Ok(unsafe { EqualSid(ours.sid(), theirs.sid()) } != 0)
}
// Access-token information has fixed-size, pointer-free representations here.
// The token remains open for the entire query.
fn token_session(token: &OwnedHandle) -> io::Result<u32> {
    let mut session = 0u32;
    let mut len = 0;
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenSessionId,
            (&mut session as *mut u32).cast(),
            size_of::<u32>() as u32,
            &mut len,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    if len != size_of::<u32>() as u32 {
        return Err(denied());
    }
    Ok(session)
}
fn token_statistics(token: &OwnedHandle) -> io::Result<TOKEN_STATISTICS> {
    let mut stats: TOKEN_STATISTICS = unsafe { std::mem::zeroed() };
    let mut len = 0;
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenStatistics,
            (&mut stats as *mut TOKEN_STATISTICS).cast(),
            size_of::<TOKEN_STATISTICS>() as u32,
            &mut len,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    if len != size_of::<TOKEN_STATISTICS>() as u32 {
        return Err(denied());
    }
    Ok(stats)
}
/// Duplicate an existing, explicitly authorized primary token. Pipe inheritance
/// is only valid within the current Windows session. We do not adjust privileges,
/// open an interactive desktop, or persist a password or token.
pub(super) fn primary_token(process: &OwnedHandle, expected_sid: &str) -> io::Result<OwnedHandle> {
    let source = token_with_access(process.as_raw_handle(), TOKEN_QUERY | TOKEN_DUPLICATE)?;
    let current = token(unsafe { GetCurrentProcess() })?;
    if User(token_user(&source)?).string()? != expected_sid
        || token_session(&source)? != token_session(&current)?
        || token_statistics(&source)?.TokenType != TokenPrimary
    {
        return Err(denied());
    }
    let mut duplicate = null_mut();
    if unsafe {
        DuplicateTokenEx(
            source.as_raw_handle(),
            TOKEN_QUERY | TOKEN_DUPLICATE | TOKEN_ASSIGN_PRIMARY,
            null(),
            SecurityImpersonation,
            TokenPrimary,
            &mut duplicate,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let duplicate = unsafe { OwnedHandle::from_raw_handle(duplicate) };
    verify_token(&source, &duplicate)?;
    Ok(duplicate)
}
fn verify_token(expected: &OwnedHandle, observed: &OwnedHandle) -> io::Result<()> {
    let expected_user = User(token_user(expected)?);
    let observed_user = User(token_user(observed)?);
    let a = token_statistics(expected)?;
    let b = token_statistics(observed)?;
    if unsafe { EqualSid(expected_user.sid(), observed_user.sid()) } == 0
        || token_session(expected)? != token_session(observed)?
        || a.AuthenticationId.LowPart != b.AuthenticationId.LowPart
        || a.AuthenticationId.HighPart != b.AuthenticationId.HighPart
        || b.TokenType != TokenPrimary
        || (unsafe { IsTokenRestricted(expected.as_raw_handle()) } != 0)
            != (unsafe { IsTokenRestricted(observed.as_raw_handle()) } != 0)
    {
        return Err(denied());
    }
    Ok(())
}
/// Verify the suspended workload's actual token before releasing its thread.
pub(super) fn verify_process_token(
    process: &OwnedHandle,
    expected: &OwnedHandle,
) -> io::Result<()> {
    verify_token(expected, &token(process.as_raw_handle())?)
}
#[cfg(test)]
pub(super) fn current_sid() -> io::Result<String> {
    User::current()?.string()
}

struct LocalAllocation(*mut c_void);
impl Drop for LocalAllocation {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                LocalFree(self.0);
            }
        }
    }
}
pub struct Descriptor(LocalAllocation);
impl Descriptor {
    pub fn attributes(&self) -> SECURITY_ATTRIBUTES {
        SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: self.0.0,
            bInheritHandle: 0,
        }
    }
}
/// A protected DACL, with inheritable ACEs for directory children only.
pub fn private_descriptor(directory: bool) -> io::Result<Descriptor> {
    let user = User::current()?.string()?;
    let flags = if directory { "OICI" } else { "" };
    descriptor_from_sddl(&format!(
        "O:{user}D:P(A;{flags};GA;;;{user})(A;{flags};GA;;;SY)"
    ))
}
fn descriptor_from_sddl(sddl: &str) -> io::Result<Descriptor> {
    let sddl = wide(sddl);
    let mut p = null_mut();
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl.as_ptr(), 1, &mut p, null_mut())
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(Descriptor(LocalAllocation(p.cast())))
}
pub fn create_directory(path: &Path) -> io::Result<()> {
    let d = private_descriptor(true)?;
    let sa = d.attributes();
    let name: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    if unsafe { CreateDirectoryW(name.as_ptr(), &sa) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
/// Create a record with an explicit user owner and protected DACL. An
/// elevated process's default owner can be the Administrators group even
/// inside a private, user-owned directory. Inheritance alone is insufficient.
/// OPEN_ALWAYS never changes an existing object's security descriptor; the
/// caller must still validate the opened object before reading or writing it.
/// Callers also retain their existing parent-directory ancestry pins.
pub fn create_record(path: &Path, exclusive: bool) -> io::Result<File> {
    let descriptor = private_descriptor(false)?;
    create_record_with_descriptor(path, exclusive, &descriptor)
}

fn create_record_with_descriptor(
    path: &Path,
    exclusive: bool,
    descriptor: &Descriptor,
) -> io::Result<File> {
    let attributes = descriptor.attributes();
    let name: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            &attributes,
            if exclusive { CREATE_NEW } else { OPEN_ALWAYS },
            FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE || handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_handle(handle) })
}

/// Reject null DACLs, foreign owners, and grants to any untrusted SID. Local
/// administrators are already outside the library's trust boundary; existing
/// user-owned directories may have inherited SYSTEM/Administrators ACEs.
/// Unknown/object/callback ACE forms fail closed instead of guessing access.
pub fn check_handle(handle: &impl AsRawHandle) -> io::Result<()> {
    let user = User::current()?;
    let (mut owner, mut acl, mut descriptor) = (null_mut(), null_mut(), null_mut());
    let result = unsafe {
        GetSecurityInfo(
            handle.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut descriptor,
        )
    };
    let _descriptor = LocalAllocation(descriptor.cast());
    if result != ERROR_SUCCESS {
        return Err(io::Error::from_raw_os_error(result as i32));
    }
    if owner.is_null()
        || acl.is_null()
        || unsafe { EqualSid(owner, user.sid()) } == 0
        || unsafe { IsValidAcl(acl) } == 0
    {
        return Err(denied());
    }
    let count = unsafe { (*acl).AceCount };
    let mut user_grant = false;
    for i in 0..u32::from(count) {
        let mut ace = null_mut();
        if unsafe { GetAce(acl, i, &mut ace) } == 0 || ace.is_null() {
            return Err(denied());
        }
        let header = unsafe { &*ace.cast::<ACE_HEADER>() };
        // ACCESS_ALLOWED_ACE_TYPE (0). A private directory does not need
        // object-specific, conditional, or other special-purpose grants.
        if header.AceType != 0 || usize::from(header.AceSize) < size_of::<ACCESS_ALLOWED_ACE>() {
            return Err(denied());
        }
        let ace = unsafe { &*ace.cast::<ACCESS_ALLOWED_ACE>() };
        let sid = std::ptr::addr_of!(ace.SidStart).cast_mut().cast();
        if unsafe { IsValidSid(sid) } == 0 {
            return Err(denied());
        }
        if unsafe { EqualSid(sid, user.sid()) } != 0 {
            // INHERIT_ONLY_ACE is 0x08; such an ACE does not grant this object.
            user_grant |= header.AceFlags & 0x08 == 0;
        } else if unsafe { IsWellKnownSid(sid, WinLocalSystemSid) } == 0
            && unsafe { IsWellKnownSid(sid, WinBuiltinAdministratorsSid) } == 0
        {
            return Err(denied());
        }
    }
    if !user_grant {
        return Err(denied());
    }
    Ok(())
}
fn open_directory(path: &Path, private: bool) -> io::Result<File> {
    use std::os::windows::fs::MetadataExt;
    let name: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            // Attribute-only handles do not enforce sharing restrictions. A
            // directory read handle participates in the sharing check.
            FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | if private { READ_CONTROL } else { 0 },
            // Denying delete sharing prevents renaming a traversed component.
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE || handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    let file = unsafe { File::from_raw_handle(handle) };
    let meta = file.metadata()?;
    if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(denied());
    }
    if private {
        check_handle(&file)?;
    }
    Ok(file)
}

/// Hold directory handles from the volume root through the requested directory.
/// Open each component without following reparse points before resolving the next.
/// The private leaf is also owner/DACL checked. Callers keep this guard alive
/// throughout path-based operations, including publication and enumeration.
pub fn pin_directory(path: &Path, private: bool) -> io::Result<Vec<File>> {
    use std::path::Component;
    if !path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(denied());
    }
    check_local_drive(path)?;
    let mut ancestors: Vec<_> = path.ancestors().filter(|p| p.has_root()).collect();
    ancestors.reverse();
    let mut pins = Vec::with_capacity(ancestors.len());
    for ancestor in ancestors {
        pins.push(open_directory(ancestor, private && ancestor == path)?);
    }
    if pins.is_empty() {
        return Err(denied());
    }
    Ok(pins)
}

pub fn check_directory(path: &Path) -> io::Result<()> {
    pin_directory(path, true).map(drop)
}

/// State roots must be on a local fixed volume, never a mapped network drive.
pub fn check_local_drive(path: &Path) -> io::Result<()> {
    use std::path::{Component, Prefix};
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        return Err(denied());
    };
    let drive = match prefix.kind() {
        Prefix::Disk(d) | Prefix::VerbatimDisk(d) => d,
        _ => return Err(denied()),
    };
    let name = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
    // DRIVE_FIXED = 3 (GetDriveTypeW). Removable and remote drives are not
    // supported durable state locations.
    if unsafe { GetDriveTypeW(name.as_ptr()) } != 3 {
        return Err(denied());
    }
    Ok(())
}
pub fn check_record(file: &File) -> io::Result<()> {
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if info.nNumberOfLinks != 1 || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(denied());
    }
    check_handle(file)
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        time::{SystemTime, UNIX_EPOCH},
    };
    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn pinned_ancestry_prevents_directory_rename_until_operation_finishes() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            Temp(std::env::temp_dir().join(format!("sub-pin-{}-{stamp}", std::process::id())));
        create_directory(&root.0).unwrap();
        let parent = root.0.join("parent");
        let child = parent.join("child");
        create_directory(&parent).unwrap();
        create_directory(&child).unwrap();
        let moved = root.0.join("moved");
        let pins = pin_directory(&child, true).unwrap();
        assert!(std::fs::rename(&parent, &moved).is_err());
        assert!(child.is_dir());
        drop(pins);
        std::fs::rename(&parent, &moved).unwrap();
        assert!(moved.join("child").is_dir());
    }
    #[test]
    fn private_records_have_explicit_owners_and_reject_world_access() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("sub-acl-{}-{stamp}", std::process::id());
        let path = Temp(std::env::temp_dir().join(name));
        create_directory(&path.0).unwrap();
        check_directory(&path.0).unwrap();
        let record = path.0.join("record");
        let mut file = create_record(&record, true).unwrap();
        check_record(&file).unwrap();
        file.write_all(b"existing bytes").unwrap();
        drop(file);
        assert_eq!(
            create_record(&record, true).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        let mut file = create_record(&record, false).unwrap();
        check_record(&file).unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"existing bytes");
        drop(file);

        // An inherited DACL does not imply an inherited owner. Independently
        // observe the owner of a plain file, and require the same strict owner
        // check under both elevated and ordinary Windows tokens.
        let inherited_path = path.0.join("inherited");
        let inherited = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&inherited_path)
            .unwrap();
        let (mut owner, mut raw_descriptor) = (null_mut(), null_mut());
        assert_eq!(
            unsafe {
                GetSecurityInfo(
                    inherited.as_raw_handle(),
                    SE_FILE_OBJECT,
                    OWNER_SECURITY_INFORMATION,
                    &mut owner,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    &mut raw_descriptor,
                )
            },
            ERROR_SUCCESS
        );
        let _descriptor = LocalAllocation(raw_descriptor.cast());
        assert!(!owner.is_null());
        let user = User::current().unwrap();
        let user_owned = unsafe { EqualSid(owner, user.sid()) } != 0;
        let assert_owner_check = |file: &File| {
            if user_owned {
                check_record(file).unwrap();
            } else {
                assert_eq!(
                    check_record(file).unwrap_err().kind(),
                    io::ErrorKind::PermissionDenied
                );
            }
        };
        assert_owner_check(&inherited);
        drop(inherited);
        let reopened = create_record(&inherited_path, false).unwrap();
        assert_owner_check(&reopened);
        drop(reopened);

        let child = path.0.join("public");
        // Pin the owner to the current user so the negative test exercises
        // the world grant, independently of the token's default owner.
        let sid = user.string().unwrap();
        let d = descriptor_from_sddl(&format!("O:{sid}D:P(A;OICI;GA;;;{sid})(A;OICI;GA;;;WD)"))
            .unwrap();
        let name: Vec<u16> = child.as_os_str().encode_wide().chain(Some(0)).collect();
        assert_ne!(
            unsafe { CreateDirectoryW(name.as_ptr(), &d.attributes()) },
            0
        );
        assert_eq!(
            check_directory(&child).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let public_record = path.0.join("public-record");
        let d = descriptor_from_sddl(&format!("O:{sid}D:P(A;;GA;;;{sid})(A;;GA;;;WD)")).unwrap();
        let file = create_record_with_descriptor(&public_record, true, &d).unwrap();
        assert_eq!(
            check_record(&file).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        drop(file);
        let file = create_record(&public_record, false).unwrap();
        assert_eq!(
            check_record(&file).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
