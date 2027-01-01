//! Independent fixture reader for the one-shot launch record. Deliberately
//! does not call Sub's production parser or its digest implementation.
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

#[cfg(target_os = "linux")]
fn take_reader() -> io::Result<(File, serde_json::Value)> {
    use std::os::fd::FromRawFd;
    let value = std::env::var("SUB_BOOTSTRAP_FD").map_err(|_| invalid())?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let fd = value.parse::<i32>().map_err(|_| invalid())?;
    if fd < 3 {
        return Err(invalid());
    }
    let inventory = inherited(fd as usize)?;
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // This fixture has not started threads or loaded any foreign runtime.
    unsafe {
        std::env::remove_var("SUB_BOOTSTRAP_FD");
    }
    Ok((unsafe { File::from_raw_fd(fd) }, inventory))
}

#[cfg(windows)]
fn take_reader() -> io::Result<(File, serde_json::Value)> {
    use std::os::windows::io::FromRawHandle;
    use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};
    let value = std::env::var("SUB_BOOTSTRAP_HANDLE").map_err(|_| invalid())?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let raw = value.parse::<usize>().map_err(|_| invalid())?;
    if raw == 0 || raw == usize::MAX {
        return Err(invalid());
    }
    let inventory = inherited(raw)?;
    let handle = raw as *mut std::ffi::c_void;
    if unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) } == 0 {
        return Err(io::Error::last_os_error());
    }
    unsafe {
        std::env::remove_var("SUB_BOOTSTRAP_HANDLE");
    }
    Ok((unsafe { File::from_raw_handle(handle) }, inventory))
}

// Enumerate before opening the observation file, starting a child, or loading
// any foreign runtime. Check the three selected standard objects and this
// launch's one bootstrap reader before clearing its inheritance bit.
#[cfg(target_os = "linux")]
fn inherited(reader: usize) -> io::Result<serde_json::Value> {
    use std::collections::BTreeSet;
    // opendir's own descriptor is the sole temporary enumeration resource.
    let directory = unsafe { libc::opendir(c"/proc/self/fd".as_ptr()) };
    if directory.is_null() {
        return Err(io::Error::last_os_error());
    }
    struct Directory(*mut libc::DIR);
    impl Drop for Directory {
        fn drop(&mut self) {
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
    let directory = Directory(directory);
    let enumeration = unsafe { libc::dirfd(directory.0) };
    if enumeration < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut entries = Vec::new();
    let mut names = BTreeSet::new();
    loop {
        // errno distinguishes the terminal directory entry from an I/O error.
        unsafe {
            *libc::__errno_location() = 0;
        }
        let entry = unsafe { libc::readdir(directory.0) };
        if entry.is_null() {
            let code = unsafe { *libc::__errno_location() };
            if code != 0 {
                return Err(io::Error::from_raw_os_error(code));
            }
            break;
        }
        let name = unsafe { std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()) };
        let text = name.to_str().map_err(|_| invalid())?;
        if matches!(text, "." | "..") {
            continue;
        }
        let fd = text.parse::<i32>().map_err(|_| invalid())?;
        if fd == enumeration {
            continue;
        }
        if entries.len() == 256 || !names.insert(fd as usize) {
            return Err(invalid());
        }
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let stat = unsafe { stat.assume_init() };
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        entries.push(serde_json::json!({"locator":fd,"device":stat.st_dev,"inode":stat.st_ino,
            "kind":stat.st_mode & libc::S_IFMT,"rdev":stat.st_rdev,"cloexec":flags & libc::FD_CLOEXEC != 0}));
    }
    if names != BTreeSet::from([0, 1, 2, reader]) {
        return Err(invalid());
    }
    entries.sort_by_key(|entry| entry["locator"].as_u64());
    Ok(
        serde_json::json!({"schema":"sub.fixture.inheritance/1","platform":"linux","reader":reader,
        "standard":[0,1,2],"objects":entries,"exact":true,"enumeration_resource_closed":true}),
    )
}

#[cfg(windows)]
fn inherited(reader: usize) -> io::Result<serde_json::Value> {
    use std::collections::BTreeSet;
    use windows_sys::Win32::{
        Foundation::{GetHandleInformation, HANDLE_FLAG_INHERIT},
        Storage::FileSystem::{FILE_TYPE_PIPE, GetFileType},
        System::{
            Console::{GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE},
            Threading::GetCurrentProcess,
        },
    };
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Entry {
        handle: usize,
        handle_count: usize,
        pointer_count: usize,
        access: u32,
        object_type: u32,
        attributes: u32,
        reserved: u32,
    }
    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtQueryInformationProcess(
            process: *mut std::ffi::c_void,
            class: u32,
            information: *mut std::ffi::c_void,
            size: u32,
            returned: *mut u32,
        ) -> i32;
    }
    // ProcessHandleInformation uses a bounded, pointer-aligned header followed
    // by exactly the reported entries. No process-global handle scan or guessed
    // numeric range can accidentally omit a leaked high-valued handle.
    let bytes = 2 * size_of::<usize>() + 256 * size_of::<Entry>();
    let mut storage = vec![0usize; bytes.div_ceil(size_of::<usize>())];
    let mut returned = 0;
    let status = unsafe {
        NtQueryInformationProcess(
            GetCurrentProcess(),
            51,
            storage.as_mut_ptr().cast(),
            bytes as u32,
            &mut returned,
        )
    };
    if status < 0 || returned as usize > bytes {
        return Err(invalid());
    }
    let count = storage[0];
    if count > 256 || (returned as usize) < 2 * size_of::<usize>() + count * size_of::<Entry>() {
        return Err(invalid());
    }
    let standard = [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE]
        .map(|kind| unsafe { GetStdHandle(kind) } as usize);
    if standard.iter().any(|raw| *raw == 0 || *raw == usize::MAX) {
        return Err(invalid());
    }
    let expected: BTreeSet<usize> = standard
        .into_iter()
        .chain((reader != 0).then_some(reader))
        .collect();
    let records =
        unsafe { std::slice::from_raw_parts(storage.as_ptr().add(2).cast::<Entry>(), count) };
    let mut actual = BTreeSet::new();
    let mut entries = Vec::with_capacity(count);
    for entry in records {
        let mut flags = 0;
        if unsafe { GetHandleInformation(entry.handle as *mut _, &mut flags) } == 0 {
            return Err(invalid());
        }
        // The loader and CRT also open private handles before main. The
        // explicit launch list transfers inheritable duplicates. Check every
        // such handle and every pipe, even if its inheritance bit was reset.
        let kind = unsafe { GetFileType(entry.handle as *mut _) };
        if flags & HANDLE_FLAG_INHERIT == 0
            && kind != FILE_TYPE_PIPE
            && !expected.contains(&entry.handle)
        {
            continue;
        }
        if !actual.insert(entry.handle) {
            return Err(invalid());
        }
        entries.push(serde_json::json!({"locator":entry.handle,"flags":flags,
            "kind":kind,"object_type":entry.object_type,
            "granted_access":entry.access}));
    }
    if actual != expected {
        return Err(invalid());
    }
    entries.sort_by_key(|entry| entry["locator"].as_u64());
    Ok(
        serde_json::json!({"schema":"sub.fixture.inheritance/1","platform":"windows","reader":reader,
        "standard":standard,"objects":entries,"exact":true,"enumeration_resource_closed":true}),
    )
}

fn save_inventory(path: &Path, inventory: &serde_json::Value) -> io::Result<()> {
    let path = std::path::PathBuf::from(format!("{}.inheritance.json", path.display()));
    let mut file = create(&path)?;
    let mut inventory = inventory.clone();
    inventory["argv"] = serde_json::json!(std::env::args().collect::<Vec<_>>());
    inventory["environment_after_locator_removal"] =
        serde_json::json!(std::env::vars().collect::<std::collections::BTreeMap<_, _>>());
    serde_json::to_writer(&mut file, &inventory).map_err(io::Error::other)?;
    file.sync_all()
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
    consume_ready(path, descendant, None, None)
}

pub fn consume_ready(
    path: &Path,
    descendant: bool,
    ready: Option<&Path>,
    gate: Option<&Path>,
) -> io::Result<()> {
    let (mut reader, inventory) = take_reader()?;
    save_inventory(path, &inventory)?;
    if descendant {
        descendant_absent(path)?;
    }
    if let Some(ready) = ready {
        create(ready)?.write_all(b"ready")?;
    }
    if let Some(gate) = gate {
        super::marker::wait(gate, 1, std::time::Duration::from_secs(35))?;
    }
    let mut length = [0; 4];
    reader.read_exact(&mut length)?;
    let n = u32::from_be_bytes(length) as usize;
    if n > 4096 {
        return Err(invalid());
    }
    let mut bytes = vec![0; n];
    reader.read_exact(&mut bytes)?;
    let mut extra = [0];
    if reader.read(&mut extra)? != 0 {
        return Err(invalid());
    }
    drop(reader);
    create(path)?.write_all(&bytes)
}

fn descendant_absent(path: &Path) -> io::Result<()> {
    let report = std::path::PathBuf::from(format!("{}.descendant", path.display()));
    let mut command = std::process::Command::new(std::env::current_exe()?);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::{
            Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation},
            System::{
                Console::{GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE},
                Threading::DETACHED_PROCESS,
            },
        };
        // Command passes its own duplicates. Keep the originals out of the
        // child so that the inherited handle census stays exact.
        for kind in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
            if unsafe { SetHandleInformation(GetStdHandle(kind), HANDLE_FLAG_INHERIT, 0) } == 0 {
                return Err(io::Error::last_os_error());
            }
        }
        command.creation_flags(DETACHED_PROCESS);
    }
    let mut original = command
        .arg("bootstrap-descendant-probe")
        .arg(&report)
        .spawn()?;
    let mut first_failure = None;
    let status = loop {
        match original.wait() {
            Ok(status) => break status,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => {
                if first_failure.is_none() {
                    first_failure = Some(error);
                }
                // A failed wait or accepted kill cannot release this original
                // child. Keep its handle and retry its actual wait; a permanent
                // failure remains charged in this fixture and its outer owner.
                let _ = original.kill();
                std::thread::park_timeout(std::time::Duration::from_millis(25));
            }
        }
    };
    if let Some(error) = first_failure {
        return Err(error);
    }
    if !status.success() || std::fs::read(&report)? != b"descendant-reader-absent" {
        return Err(invalid());
    }
    let inventory: serde_json::Value = serde_json::from_slice(&std::fs::read(format!(
        "{}.inheritance.json",
        report.display()
    ))?)
    .map_err(io::Error::other)?;
    if inventory["exact"] != true || inventory["reader"] != serde_json::Value::Null {
        return Err(invalid());
    }
    Ok(())
}

pub fn close_midrecord(path: &Path, ready: &Path) -> io::Result<()> {
    let (mut reader, inventory) = take_reader()?;
    save_inventory(path, &inventory)?;
    descendant_absent(path)?;
    create(ready)?.write_all(b"ready")?;
    let mut prefix = [0; 2];
    reader.read_exact(&mut prefix)?;
    drop(reader);
    create(path)?.write_all(&prefix)
}

pub fn early_close(path: &Path) -> io::Result<()> {
    let (reader, inventory) = take_reader()?;
    drop(reader);
    save_inventory(path, &inventory)?;
    create(path)?.write_all(b"reader-closed")
}

pub fn absent(path: &Path) -> io::Result<()> {
    if std::env::var_os("SUB_BOOTSTRAP_FD").is_some()
        || std::env::var_os("SUB_BOOTSTRAP_HANDLE").is_some()
    {
        return Err(invalid());
    }
    let mut inventory = inherited(0)?;
    inventory["reader"] = serde_json::Value::Null;
    save_inventory(path, &inventory)?;
    if std::io::stdin().read(&mut [0])? != 0 {
        return Err(invalid());
    }
    create(path)?.write_all(b"no-bootstrap")
}

pub fn descendant_probe(path: &Path) -> io::Result<()> {
    if std::env::var_os("SUB_BOOTSTRAP_FD").is_some()
        || std::env::var_os("SUB_BOOTSTRAP_HANDLE").is_some()
    {
        return Err(invalid());
    }
    // Enumerate exact live objects, not the parent's numeric locator: a reused
    // descriptor/handle number cannot be mistaken for its original reader.
    let mut inventory = inherited(0)?;
    inventory["reader"] = serde_json::Value::Null;
    save_inventory(path, &inventory)?;
    create(path)?.write_all(b"descendant-reader-absent")
}
