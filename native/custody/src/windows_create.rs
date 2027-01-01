//! An elevated token's default owner can be Administrators. Supply TokenUser
//! at creation, retaining the verified parent's inheritable DACL.
use std::{
    fs::File,
    io,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    ptr::null_mut,
};
use windows_sys::Win32::{
    Foundation::{GENERIC_READ, GENERIC_WRITE, INVALID_HANDLE_VALUE},
    Security::*,
    Storage::FileSystem::*,
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

pub fn token_user(buffer: &mut [usize; 128]) -> io::Result<PSID> {
    // SAFETY: TokenUser stores the SID within the caller's aligned buffer.
    unsafe {
        let mut token = null_mut();
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = OwnedHandle::from_raw_handle(token);

        let mut used = 0;
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buffer.as_mut_ptr().cast(),
            std::mem::size_of_val(buffer) as u32,
            &mut used,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let user = (*buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid;

        Ok(user)
    }
}

/// Fresh local endpoints admit only the current token user and SYSTEM. The
/// descriptor is private to the synchronous creation call, never a caller ACL.
pub fn with_private_security<T>(
    create: impl FnOnce(&mut SECURITY_ATTRIBUTES) -> io::Result<T>,
) -> io::Result<T> {
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        },
    };
    let mut buffer = [0usize; 128];
    let user = token_user(&mut buffer)?;
    unsafe {
        let mut sid_text = null_mut();
        if ConvertSidToStringSidW(user, &mut sid_text) == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut len = 0;
        while *sid_text.add(len) != 0 {
            len += 1;
        }
        let sid = String::from_utf16(std::slice::from_raw_parts(sid_text, len));
        LocalFree(sid_text.cast());
        let sid = sid.map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
        let sddl: Vec<u16> = format!("O:{sid}D:P(A;;GA;;;{sid})(A;;GA;;;SY)")
            .encode_utf16()
            .chain([0])
            .collect();
        let mut descriptor = null_mut();
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            1,
            &mut descriptor,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let mut attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        let result = create(&mut attributes);
        LocalFree(descriptor);
        result
    }
}

fn with_owner<T>(
    path: &Path,
    create: impl FnOnce(*const u16, &SECURITY_ATTRIBUTES) -> io::Result<T>,
) -> io::Result<T> {
    let path: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    if path[..path.len() - 1].contains(&0) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut buffer = [0usize; 128];
    let user = token_user(&mut buffer)?;
    let mut descriptor = SECURITY_DESCRIPTOR::default();
    let sd = (&raw mut descriptor).cast();
    // SAFETY: revision 1 absolute descriptor and SID backing storage remain
    // live for the synchronous create call. No DACL is explicitly supplied.
    unsafe {
        if InitializeSecurityDescriptor(sd, 1) == 0 || SetSecurityDescriptorOwner(sd, user, 0) == 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    create(
        path.as_ptr(),
        &SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd,
            bInheritHandle: 0,
        },
    )
}

pub fn create_directory(path: &Path) -> io::Result<()> {
    with_owner(path, |name, sa| {
        // SAFETY: with_owner keeps both arguments live.
        if unsafe { CreateDirectoryW(name, sa) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    })
}

pub fn create_file(path: &Path, exclusive: bool, write: bool) -> io::Result<File> {
    with_owner(path, |name, sa| {
        // SAFETY: with_owner keeps both arguments live. Transfer only a valid
        // handle. OPEN_ALWAYS ignores the supplied descriptor on existing files.
        unsafe {
            let handle = CreateFileW(
                name,
                GENERIC_READ | if write { GENERIC_WRITE } else { 0 },
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                sa,
                if exclusive { CREATE_NEW } else { OPEN_ALWAYS },
                FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            );
            if handle == INVALID_HANDLE_VALUE {
                return Err(io::Error::last_os_error());
            }
            Ok(File::from_raw_handle(handle))
        }
    })
}
