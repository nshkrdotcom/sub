//! Shared fixture for native tests and the test-only startup witness.
use std::{io, path::Path};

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
