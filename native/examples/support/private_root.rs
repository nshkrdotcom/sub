//! Shared fixture for native tests and the test-only startup witness.
use std::{io, path::Path};

#[cfg(target_os = "linux")]
pub(super) fn check_test_object(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let metadata = std::fs::symlink_metadata(path)?;
    if (!metadata.is_dir() && !metadata.is_file())
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.permissions().mode() & 0o077 != 0
        || (metadata.is_file() && metadata.nlink() != 1)
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn check_test_object(path: &Path) -> io::Result<()> {
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::{
            Authorization::{GetSecurityInfo, SE_FILE_OBJECT},
            *,
        },
        Storage::FileSystem::*,
    };
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0 && info.nNumberOfLinks != 1)
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let mut buffer = [0usize; 128];
    let user = sub_custody::windows_create::token_user(&mut buffer)?;
    let (mut owner, mut acl, mut descriptor) = (
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        std::ptr::null_mut(),
    );
    let status = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            std::ptr::null_mut(),
            &mut acl,
            std::ptr::null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    struct Descriptor(PSECURITY_DESCRIPTOR);
    impl Drop for Descriptor {
        fn drop(&mut self) {
            unsafe {
                LocalFree(self.0);
            }
        }
    }
    let _owned = Descriptor(descriptor);
    unsafe {
        if owner.is_null()
            || acl.is_null()
            || EqualSid(owner, user) == 0
            || (*acl).AceCount == 0
            || (*acl).AceCount > 16
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        for index in 0..u32::from((*acl).AceCount) {
            let mut ace = std::ptr::null_mut();
            if GetAce(acl, index, &mut ace) == 0 || ace.is_null() {
                return Err(io::Error::last_os_error());
            }
            let header = &*ace.cast::<ACE_HEADER>();
            if header.AceType != 0 || usize::from(header.AceSize) < size_of::<ACCESS_ALLOWED_ACE>()
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let sid = (&raw const (*ace.cast::<ACCESS_ALLOWED_ACE>()).SidStart)
                .cast_mut()
                .cast();
            if IsValidSid(sid) == 0
                || (EqualSid(sid, user) == 0 && IsWellKnownSid(sid, WinLocalSystemSid) == 0)
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn create_test_root(path: &Path, private: bool) -> io::Result<()> {
    use std::{
        fs::{self, DirBuilder},
        os::unix::fs::DirBuilderExt,
    };
    DirBuilder::new()
        .mode(if private { 0o700 } else { 0o755 })
        .create(path)?;
    if !private {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn create_test_root(path: &Path, private: bool) -> io::Result<()> {
    use std::{
        os::windows::{
            ffi::OsStrExt,
            io::{AsRawHandle, FromRawHandle, OwnedHandle},
        },
        ptr::null_mut,
    };
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        SDDL_REVISION_1,
    };
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::*,
        Storage::FileSystem::CreateDirectoryW,
        System::Threading::{GetCurrentProcess, OpenProcessToken},
    };
    // SAFETY: local test fixture; SID and descriptor buffers remain live
    // through the corresponding Win32 calls and are freed exactly once.
    unsafe {
        let mut token = null_mut();
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = OwnedHandle::from_raw_handle(token);
        let mut buffer = [0usize; 128];
        let mut used = 0;
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buffer.as_mut_ptr().cast(),
            std::mem::size_of_val(&buffer) as u32,
            &mut used,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let user = (*buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid;
        let mut text = null_mut();
        if ConvertSidToStringSidW(user, &mut text) == 0 {
            return Err(io::Error::last_os_error());
        }
        let len = (0..256).find(|i| *text.add(*i) == 0);
        let sid = len.map(|len| String::from_utf16_lossy(std::slice::from_raw_parts(text, len)));
        LocalFree(text.cast());
        let sid = sid.ok_or_else(|| io::Error::other("test SID too long"))?;
        let extra = if private { "" } else { "(A;OICI;GR;;;WD)" };
        let sddl: Vec<u16> = format!("O:{sid}D:P(A;OICI;GA;;;{sid})(A;OICI;GA;;;SY){extra}")
            .encode_utf16()
            .chain([0])
            .collect();
        let mut sd = null_mut();
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }

        let sa = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd,
            bInheritHandle: 0,
        };
        let path: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
        let created = CreateDirectoryW(path.as_ptr(), &sa);
        let err = io::Error::last_os_error();
        LocalFree(sd);
        if created == 0 {
            return Err(err);
        }
    }
    Ok(())
}
