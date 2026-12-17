//! Bounded native retention and session directory operations.
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Instant,
};
use sub_guardian_core::StreamState;
use sub_protocol::{fixed, invalid, parse_json, random};
pub const SEGMENT: usize = 256 * 1024;
pub const RESERVATION: u64 = 64 * 1024 * 1024;
pub const DISK_QUOTA: u64 = 2 * 1024 * 1024 * 1024;
pub const MAX_SESSIONS: usize = 256;
const MAX_ACTIVE: usize = (DISK_QUOTA / RESERVATION) as usize;
// Hard safety ceiling for directory enumeration, independent of configured quotas.
pub const MAX_RECORDS: usize = 1024;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Capacity {
    pub bytes: u64,
    pub max_active: usize,
    pub max_records: usize,
}
impl Default for Capacity {
    fn default() -> Self {
        Self {
            bytes: DISK_QUOTA,
            max_active: MAX_ACTIVE,
            max_records: MAX_SESSIONS,
        }
    }
}
impl Capacity {
    fn validate(self) -> io::Result<Self> {
        if self.max_active == 0
            || self.max_active > self.max_records
            || self.max_records > MAX_RECORDS
            || self.bytes < RESERVATION * self.max_active as u64
            || self.bytes > RESERVATION * self.max_records as u64
        {
            return Err(err("invalid_capacity"));
        }
        Ok(self)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct NamespaceIdentity {
    schema: u32,
    id: String,
    capacity: Capacity,
}

fn read_identity(path: &Path) -> io::Result<NamespaceIdentity> {
    let mut bytes = Vec::new();
    disk::record(path, false, false)?
        .take(1025)
        .read_to_end(&mut bytes)?;
    if bytes.len() == 32 {
        // Existing version-one namespaces used a bare ID and the default policy.
        let id = String::from_utf8(bytes).map_err(|_| invalid())?;
        safe_id(&id)?;
        return Ok(NamespaceIdentity {
            schema: 1,
            id,
            capacity: Capacity::default(),
        });
    }
    if bytes.len() > 1024 {
        return Err(invalid());
    }
    let record: NamespaceIdentity =
        serde_json::from_value(parse_json(&bytes)?).map_err(|_| invalid())?;
    safe_id(&record.id)?;
    record.capacity.validate()?;
    if record.schema != 1 {
        return Err(invalid());
    }
    Ok(record)
}

fn publish_identity(path: &Path, record: &NamespaceIdentity) -> io::Result<()> {
    // Keep the legacy default namespace envelope readable by existing helpers.
    // A nondefault policy cannot be silently ignored by a legacy helper.
    if record.capacity == Capacity::default() {
        atomic(path, record.id.as_bytes())
    } else {
        atomic(path, &serde_json::to_vec(record).map_err(io::Error::other)?)
    }
}
const MAX_SEGMENT_FILES: usize = 780;
const MAX_TEMP_FILES: usize = 4;
const MAX_MANIFEST_BYTES: u64 = 245_760;
// Separate filesystem overhead from the advertised logical output allowance.
// The upper bound covers record publication files and per-object allocation
// rounding, plus directory/index metadata allowance. It is computed from the
// actual allocation granularity of the namespace volume, never from a caller.
const CONTROL_RECORDS: u64 = MAX_TEMP_FILES as u64 + 8;

fn physical_overhead(unit: u64) -> io::Result<u64> {
    if unit == 0 || !unit.is_power_of_two() {
        return Err(invalid());
    }
    let objects = MAX_SEGMENT_FILES as u64 + CONTROL_RECORDS;
    unit.checked_mul(objects * 2)
        .and_then(|n| n.checked_add(MAX_MANIFEST_BYTES * (MAX_TEMP_FILES as u64 + 1)))
        .ok_or_else(invalid)
}

#[derive(Debug, Default)]
struct Accounting {
    records: usize,
    active: usize,
    logical: u64,
    physical: u64,
}
impl Accounting {
    fn reserve(&mut self, overhead: u64) -> io::Result<()> {
        self.active += 1;
        self.charge(
            RESERVATION,
            RESERVATION.checked_add(overhead).ok_or_else(invalid)?,
        )
    }
    fn charge(&mut self, logical: u64, physical: u64) -> io::Result<()> {
        self.logical = self.logical.checked_add(logical).ok_or_else(invalid)?;
        self.physical = self.physical.checked_add(physical).ok_or_else(invalid)?;
        Ok(())
    }
    #[cfg(test)]
    fn counts(&self) -> (usize, usize, u64) {
        (self.records, self.active, self.logical)
    }
}
fn err(s: &str) -> io::Error {
    io::Error::other(s)
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PublicationFault {
    Create,
    Write,
    Flush,
    Replace,
    AfterReplace,
}
#[cfg(test)]
thread_local! {
    static PUBLICATION_FAULT: std::cell::Cell<Option<PublicationFault>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
fn fault_at(stage: PublicationFault) -> io::Result<()> {
    if PUBLICATION_FAULT.with(|fault| {
        if fault.get() == Some(stage) {
            fault.set(None);
            true
        } else {
            false
        }
    }) {
        return Err(err("injected publication failure"));
    }
    Ok(())
}
#[cfg(target_os = "linux")]
mod disk {
    use super::{checked_file, err, invalid};
    use rustix::{
        fs::{self as rx, AtFlags, Mode, OFlags},
        io::Errno,
        process::geteuid,
    };
    use std::{
        ffi::{OsStr, OsString},
        fs::{self, File},
        io,
        os::{
            fd::AsRawFd,
            unix::{ffi::OsStrExt, fs::MetadataExt},
        },
        path::{Component, Path, PathBuf},
    };

    fn name(n: &OsStr) -> io::Result<&OsStr> {
        if n.is_empty()
            || n.as_bytes().contains(&b'/')
            || n.as_bytes().contains(&0)
            || n == "."
            || n == ".."
        {
            return Err(invalid());
        }
        Ok(n)
    }
    fn check_dir(f: &File, private: bool) -> io::Result<()> {
        let m = f.metadata()?;
        let uid = geteuid().as_raw();
        let mode = m.mode();
        let unsafe_permissions = if private {
            m.uid() != uid || mode & 0o077 != 0
        } else {
            // Foreign-owned ancestors can rename the next component. A
            // root/current-user-owned sticky directory (e.g. /tmp) is safe
            // only because every traversed child is also owner-checked.
            (m.uid() != 0 && m.uid() != uid) || (mode & 0o022 != 0 && mode & 0o1000 == 0)
        };
        if !m.is_dir() || unsafe_permissions {
            return Err(err("unsafe state directory ancestry"));
        }
        Ok(())
    }
    fn open_dir_at(parent: &File, n: &OsStr, private: bool) -> io::Result<File> {
        let f = File::from(rx::openat(
            parent,
            n,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        check_dir(&f, private)?;
        Ok(f)
    }
    fn directory(p: &Path, private: bool) -> io::Result<File> {
        let mut components = p.components();
        if components.next() != Some(Component::RootDir) {
            return Err(invalid());
        }
        let mut f = File::from(rx::open(
            "/",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        check_dir(&f, false)?;
        for component in components {
            match component {
                Component::Normal(n) => f = open_dir_at(&f, name(n)?, false)?,
                _ => return Err(invalid()),
            }
        }
        check_dir(&f, private)?;
        if private {
            check_local(&f)?;
        }
        Ok(f)
    }
    fn parent(p: &Path, private: bool) -> io::Result<(File, &OsStr)> {
        Ok((
            directory(p.parent().ok_or_else(invalid)?, private)?,
            name(p.file_name().ok_or_else(invalid)?)?,
        ))
    }
    fn check_local(f: &File) -> io::Result<()> {
        let info = rx::fstatfs(f)?;
        // Local Linux filesystems with native Unix permission and locking
        // semantics. Do not accept remote mounts or arbitrary FUSE providers.
        match info.f_type as u32 {
            0xef53 | 0x58465342 | 0x9123683e | 0x01021994 | 0x794c7630 | 0x2fc12fc1
            | 0xf2f52010 | 0x858458f6 => Ok(()),
            _ => Err(err(
                "state directory must be on a supported local filesystem",
            )),
        }
    }
    pub fn check_ancestry(p: &Path) -> io::Result<()> {
        // The last component may not exist. Resolve its parent safely first.
        let (d, n) = parent(p, false)?;
        match open_dir_at(&d, n, true) {
            Ok(f) => check_local(&f),
            Err(e) if e.kind() == io::ErrorKind::NotFound => check_local(&d),
            Err(e) => Err(e),
        }
    }
    pub fn private_dir(p: &Path, exclusive: bool) -> io::Result<()> {
        let (d, n) = parent(p, false)?;
        check_local(&d)?;
        match rx::mkdirat(&d, n, Mode::RWXU) {
            Ok(()) => d.sync_all()?,
            Err(Errno::EXIST) if !exclusive => {}
            Err(e) => return Err(e.into()),
        }
        check_local(&open_dir_at(&d, n, true)?)
    }
    pub fn check_private_dir(p: &Path) -> io::Result<()> {
        check_local(&directory(p, true)?)
    }
    pub fn volume(p: &Path) -> io::Result<fs2::FsStats> {
        let d = directory(p, true)?;
        fs2::statvfs(fd_path(&d))
    }
    fn open_file_at(d: &File, n: &OsStr, create: bool, exclusive: bool) -> io::Result<File> {
        let mut flags = OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
        if create || exclusive {
            flags |= OFlags::CREATE;
        }
        if exclusive {
            flags |= OFlags::EXCL;
        }
        checked_file(File::from(rx::openat(
            d,
            n,
            flags,
            Mode::RUSR | Mode::WUSR,
        )?))
    }
    pub fn record(p: &Path, create: bool, exclusive: bool) -> io::Result<File> {
        let (d, n) = parent(p, true)?;
        open_file_at(&d, n, create, exclusive)
    }
    fn exists_at(d: &File, n: &OsStr) -> io::Result<bool> {
        match rx::statat(d, n, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(true),
            Err(Errno::NOENT) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
    pub fn exists(p: &Path) -> io::Result<bool> {
        let (d, n) = parent(p, true)?;
        exists_at(&d, n)
    }
    pub fn remove_file(p: &Path) -> io::Result<()> {
        let (d, n) = parent(p, true)?;
        rx::unlinkat(&d, n, AtFlags::empty()).map_err(Into::into)
    }
    pub fn sync_dir(p: &Path) -> io::Result<()> {
        directory(p, true)?.sync_all()
    }
    fn fd_path(d: &File) -> PathBuf {
        // Only internally generated descriptor paths are used for directory
        // enumeration. Record I/O and publication use openat/renameat/unlinkat.
        PathBuf::from(format!("/proc/self/fd/{}", d.as_raw_fd()))
    }
    pub fn entries(p: &Path, limit: usize) -> io::Result<Vec<OsString>> {
        let d = directory(p, true)?;
        fs::read_dir(fd_path(&d))?
            .take(limit + 1)
            .map(|e| e.map(|e| e.file_name()))
            .collect::<io::Result<Vec<_>>>()
            .and_then(|v| {
                if v.len() > limit {
                    Err(err("record limit"))
                } else {
                    Ok(v)
                }
            })
    }
    pub fn atomic(p: &Path, temp: &Path, data: &[u8]) -> io::Result<()> {
        use std::io::Write;
        let (d, target) = parent(p, true)?;
        if exists_at(&d, target)? {
            // Publication must not overwrite an unsafe or substituted record.
            drop(open_file_at(&d, target, false, false)?);
        }
        let tmp = name(temp.file_name().ok_or_else(invalid)?)?;
        #[cfg(test)]
        super::fault_at(super::PublicationFault::Create)?;
        let mut f = open_file_at(&d, tmp, true, true)?;
        let result = (|| {
            #[cfg(test)]
            super::fault_at(super::PublicationFault::Write)?;
            f.write_all(data)?;
            #[cfg(test)]
            super::fault_at(super::PublicationFault::Flush)?;
            f.sync_all()?;
            drop(f);
            #[cfg(test)]
            super::fault_at(super::PublicationFault::Replace)?;
            rx::renameat(&d, tmp, &d, target)?;
            #[cfg(test)]
            super::fault_at(super::PublicationFault::AfterReplace)?;
            d.sync_all()
        })();
        if result.is_err() {
            let _ = rx::unlinkat(&d, tmp, AtFlags::empty());
        }
        result
    }
    pub fn delete_tree(p: &Path, dst: &Path) -> io::Result<()> {
        let (from, source) = parent(p, true)?;
        let (to, target) = parent(dst, true)?;
        // Open and verify the actual session directory before moving it.
        let _session = open_dir_at(&from, source, true)?;
        if exists_at(&to, target)? {
            return Err(err("quota_exceeded"));
        }
        rx::renameat(&from, source, &to, target)?;
        from.sync_all()?;
        to.sync_all()?;
        // Rust's Unix remove_dir_all uses descriptor-relative, no-follow
        // traversal. Anchor its starting path in the open deletion directory.
        fs::remove_dir_all(fd_path(&to).join(dst.file_name().ok_or_else(invalid)?))?;
        to.sync_all()
    }
}

#[cfg(not(target_os = "linux"))]
fn private_dir(p: &Path, exclusive: bool) -> io::Result<()> {
    #[cfg(windows)]
    let _pins =
        sub_platform::windows_security::pin_directory(p.parent().ok_or_else(invalid)?, false)?;
    if exclusive || !p.exists() {
        #[cfg(unix)]
        let result = {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(p)
        };
        #[cfg(windows)]
        let result = sub_platform::windows_security::create_directory(p);
        #[cfg(not(any(unix, windows)))]
        let result = fs::create_dir(p);
        match result {
            Ok(()) => {}
            Err(e) if !exclusive && e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    check_private_dir(p)
}
#[cfg(not(target_os = "linux"))]
fn check_private_dir(p: &Path) -> io::Result<()> {
    let m = fs::symlink_metadata(p)?;
    if !m.is_dir() || m.file_type().is_symlink() {
        return Err(err("unsafe state directory"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if m.mode() & 0o077 != 0 || m.uid() != unsafe { libc::geteuid() } {
            return Err(err(
                "state directory must be private and owned by current user",
            ));
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if m.file_attributes() & 0x400 != 0 {
            return Err(err("reparse point"));
        }
        sub_platform::windows_security::check_directory(p)?;
    }
    Ok(())
}
#[cfg(not(target_os = "linux"))]
fn options() -> fs::OpenOptions {
    let mut o = fs::OpenOptions::new();
    o.read(true).write(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        o.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
    }
    o
}
#[cfg(not(target_os = "linux"))]
mod disk {
    use super::check_private_dir;
    use super::{File, Path, checked_file, err, fs, io, options};
    #[cfg(windows)]
    fn pin_parent(p: &Path) -> io::Result<Vec<File>> {
        sub_platform::windows_security::pin_directory(p.parent().ok_or_else(super::invalid)?, true)
    }
    fn open_record(p: &Path, create: bool, exclusive: bool) -> io::Result<File> {
        #[cfg(windows)]
        if create || exclusive {
            return sub_platform::windows_security::create_record(p, exclusive);
        }
        options().create(create).create_new(exclusive).open(p)
    }
    pub fn record(p: &Path, create: bool, exclusive: bool) -> io::Result<File> {
        #[cfg(windows)]
        let _pins = pin_parent(p)?;
        checked_file(open_record(p, create, exclusive)?)
    }
    // Windows file scanners can briefly deny a sharing mode. Retry only the
    // pre-write open, never a write, rollback, deletion or ambiguous mutation.
    #[cfg(windows)]
    fn retry_sharing<T>(mut operation: impl FnMut() -> io::Result<T>) -> io::Result<T> {
        use std::time::{Duration, Instant};
        let deadline = Instant::now() + Duration::from_millis(200);
        let mut delay = Duration::from_millis(2);
        loop {
            match operation() {
                Err(error)
                    if matches!(error.raw_os_error(), Some(32 | 33))
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(
                        delay.min(deadline.saturating_duration_since(Instant::now())),
                    );
                    delay = (delay * 2).min(Duration::from_millis(20));
                }
                result => return result,
            }
        }
    }
    #[cfg(all(windows, test))]
    #[test]
    fn prewrite_retry_is_limited_to_explicit_sharing_errors() {
        let mut calls = 0;
        assert_eq!(
            retry_sharing(|| {
                calls += 1;
                if calls == 1 {
                    Err(io::Error::from_raw_os_error(32))
                } else {
                    Ok(7)
                }
            })
            .unwrap(),
            7
        );
        assert_eq!(calls, 2);
        let mut denied = 0;
        let error = retry_sharing(|| -> io::Result<()> {
            denied += 1;
            Err(io::Error::from_raw_os_error(5))
        })
        .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(5));
        assert_eq!(denied, 1);
    }
    #[cfg(windows)]
    pub fn append_record(p: &Path, new: bool) -> io::Result<File> {
        let _pins = retry_sharing(|| pin_parent(p))?;
        let file = retry_sharing(|| open_record(p, new, new))?;
        checked_file(file)
    }
    pub fn exists(p: &Path) -> io::Result<bool> {
        #[cfg(windows)]
        let _pins = pin_parent(p)?;
        match fs::symlink_metadata(p) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }
    #[cfg(windows)]
    pub fn remove_file(p: &Path) -> io::Result<()> {
        use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
        use windows_sys::Win32::Storage::FileSystem::{
            DELETE, FILE_DISPOSITION_INFO, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE,
            FileDispositionInfo, READ_CONTROL, SetFileInformationByHandle,
        };
        let _pins = pin_parent(p)?;
        // Authorize the actual opened object, then delete through that handle.
        // A path-based unlink would reopen the name after validation.
        let f = checked_file(
            options()
                .access_mode(DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .open(p)?,
        )?;
        let disposition = FILE_DISPOSITION_INFO { DeleteFile: 1 };
        if unsafe {
            SetFileInformationByHandle(
                f.as_raw_handle(),
                FileDispositionInfo,
                (&disposition as *const FILE_DISPOSITION_INFO).cast(),
                std::mem::size_of::<FILE_DISPOSITION_INFO>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        drop(f);
        // Keep the charge if a separate open handle delays physical deletion.
        if exists(p)? {
            return Err(err("retained file deletion pending"));
        }
        Ok(())
    }
    #[cfg(not(windows))]
    pub fn remove_file(p: &Path) -> io::Result<()> {
        drop(record(p, false, false)?);
        fs::remove_file(p)
    }
    pub fn entries(p: &Path, limit: usize) -> io::Result<Vec<std::ffi::OsString>> {
        #[cfg(windows)]
        let _pins = sub_platform::windows_security::pin_directory(p, true)?;
        #[cfg(not(windows))]
        check_private_dir(p)?;
        let v = fs::read_dir(p)?
            .take(limit + 1)
            .map(|e| e.map(|e| e.file_name()))
            .collect::<io::Result<Vec<_>>>()?;
        if v.len() > limit {
            Err(err("record limit"))
        } else {
            Ok(v)
        }
    }
    pub fn volume(p: &Path) -> io::Result<fs2::FsStats> {
        #[cfg(windows)]
        let _pins = sub_platform::windows_security::pin_directory(p, true)?;
        fs2::statvfs(p)
    }
    #[cfg(unix)]
    pub fn sync_dir(p: &Path) -> io::Result<()> {
        File::open(p)?.sync_all()
    }
    #[cfg(not(unix))]
    pub fn sync_dir(_: &Path) -> io::Result<()> {
        Ok(())
    }
    pub fn atomic(p: &Path, temp: &Path, data: &[u8]) -> io::Result<()> {
        use std::io::Write;
        #[cfg(windows)]
        let _pins = pin_parent(p)?;
        if exists(p)? {
            drop(record(p, false, false)?);
        }
        #[cfg(test)]
        super::fault_at(super::PublicationFault::Create)?;
        let mut f = record(temp, true, true)?;
        let result = (|| {
            #[cfg(test)]
            super::fault_at(super::PublicationFault::Write)?;
            f.write_all(data)?;
            #[cfg(test)]
            super::fault_at(super::PublicationFault::Flush)?;
            f.sync_all()?;
            drop(f);
            #[cfg(test)]
            super::fault_at(super::PublicationFault::Replace)?;
            super::replace(temp, p)?;
            #[cfg(test)]
            super::fault_at(super::PublicationFault::AfterReplace)?;
            sync_dir(p.parent().ok_or_else(super::invalid)?)
        })();
        if result.is_err() {
            let _ = remove_file(temp);
        }
        result
    }
    pub fn delete_tree(p: &Path, dst: &Path) -> io::Result<()> {
        #[cfg(windows)]
        let (_source_parent, _destination_parent) = (pin_parent(p)?, pin_parent(dst)?);
        check_private_dir(p)?;
        if exists(dst)? {
            return Err(err("quota_exceeded"));
        }
        // The parent directories remain pinned; the source itself must be
        // closed before Windows can rename it. Both parents are private.
        fs::rename(p, dst)?;
        check_private_dir(dst)?;
        fs::remove_dir_all(dst)
    }
}
#[cfg(target_os = "linux")]
use disk::{check_ancestry, check_private_dir, private_dir};
pub fn locked(p: &Path, create: bool) -> io::Result<File> {
    let f = disk::record(p, create, false)?;
    f.try_lock()?;
    Ok(f)
}
// Admission is a short-lived critical section, not the session lifetime lock.
// On Linux a concurrent fork can temporarily inherit the open file description
// despite CLOEXEC. Unlock explicitly at the end of the critical section so the
// inherited descriptor cannot extend admission past its owner's scope.
struct AdmissionLock(File);
impl Drop for AdmissionLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}
fn admission_lock(root: &Path, create: bool) -> io::Result<AdmissionLock> {
    locked(&root.join("admission.lock"), create).map(AdmissionLock)
}

pub fn is_contention(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::WouldBlock
        || (cfg!(windows) && matches!(e.raw_os_error(), Some(32 | 33)))
}
fn regular(m: &fs::Metadata) -> bool {
    if !m.is_file() || m.file_type().is_symlink() {
        return false;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if m.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if m.nlink() != 1 || m.mode() & 0o077 != 0 || m.uid() != unsafe { libc::geteuid() } {
            return false;
        }
    }
    true
}
// Validate the opened object, not merely the path used to open it.
fn checked_file(f: File) -> io::Result<File> {
    if !regular(&f.metadata()?) {
        return Err(err("unsafe state file"));
    }
    #[cfg(windows)]
    sub_platform::windows_security::check_record(&f)?;
    Ok(f)
}
#[cfg(not(target_os = "linux"))]
fn check_ancestry(p: &Path) -> io::Result<()> {
    use std::path::Component;
    if !p.is_absolute() || p.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(invalid());
    }
    #[cfg(windows)]
    {
        use std::path::Prefix;
        if !matches!(p.components().next(), Some(Component::Prefix(prefix)) if matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)))
        {
            return Err(err("state directory must be on a local drive"));
        }
        sub_platform::windows_security::check_local_drive(p)?;
    }
    // Existing ancestors may be shared (e.g. /tmp), but not links or reparse
    // points. The namespace itself and every child directory must be private.
    let mut ancestors: Vec<_> = p.ancestors().collect();
    ancestors.reverse();
    for path in ancestors {
        #[cfg(windows)]
        if !path.has_root() {
            continue;
        }
        match fs::symlink_metadata(path) {
            Ok(m) => {
                if !m.is_dir() || m.file_type().is_symlink() {
                    return Err(err("unsafe state directory ancestry"));
                }
                #[cfg(windows)]
                {
                    use std::os::windows::fs::MetadataExt;
                    if m.file_attributes() & 0x400 != 0 {
                        return Err(err("reparse point in state directory ancestry"));
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && path == p => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
fn safe_id(s: &str) -> io::Result<()> {
    fixed::<16>(&Value::String(s.into())).map(|_| ())
}
fn atomic(p: &Path, data: &[u8]) -> io::Result<()> {
    let temp = p.with_file_name(format!(".manifest.tmp-{}", hex_string(&random::<16>())));
    disk::atomic(p, &temp, data)
}
#[cfg(not(any(windows, target_os = "linux")))]
fn replace(a: &Path, b: &Path) -> io::Result<()> {
    fs::rename(a, b)
}
#[cfg(windows)]
fn replace(a: &Path, b: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };
    let a: Vec<_> = a.as_os_str().encode_wide().chain(Some(0)).collect();
    let b: Vec<_> = b.as_os_str().encode_wide().chain(Some(0)).collect();
    if unsafe {
        MoveFileExW(
            a.as_ptr(),
            b.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    } == 0
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
pub fn hex_string(b: &[u8]) -> String {
    hex::encode(b)
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Segment {
    pub start: u64,
    pub len: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct Retained {
    pub state: StreamState,
    pub segments: VecDeque<Segment>,
}
pub struct Channel {
    pub index: Retained,
    memory: VecDeque<u8>,
    dir: Option<PathBuf>,
    code: u8,
    unreclaimed: u64,
}
impl Channel {
    pub fn new(code: u8, dir: Option<PathBuf>) -> Self {
        Self {
            index: Retained::default(),
            memory: VecDeque::new(),
            dir,
            code,
            unreclaimed: 0,
        }
    }
    pub fn retained(code: u8, dir: PathBuf, index: Retained) -> Self {
        Self {
            index,
            memory: VecDeque::new(),
            dir: Some(dir),
            code,
            unreclaimed: 0,
        }
    }
    fn file(&self, start: u64) -> PathBuf {
        self.dir
            .as_ref()
            .unwrap()
            .join(format!("{}-{start:020}.bin", self.code))
    }
    pub fn retained_end(&self) -> u64 {
        if self.dir.is_some() {
            self.index
                .segments
                .back()
                .map(|s| s.start + s.len)
                .unwrap_or(self.index.state.earliest)
        } else {
            self.index.state.earliest + self.memory.len() as u64
        }
    }
    pub fn physical(&self) -> u64 {
        if self.dir.is_some() {
            self.index.segments.iter().map(|s| s.len).sum::<u64>() + self.unreclaimed
        } else {
            self.memory.len() as u64
        }
    }
    pub fn append(&mut self, mut data: &[u8]) -> io::Result<()> {
        if self.dir.is_none() {
            self.memory.extend(data);
            self.index.state.next += data.len() as u64;
            return Ok(());
        }
        while !data.is_empty() {
            let start = self.index.state.next;
            let new = self
                .index
                .segments
                .back()
                .is_none_or(|s| s.len >= SEGMENT as u64 || s.start + s.len != start);
            let (segment_start, len) = if new {
                (start, 0)
            } else {
                let s = self.index.segments.back().unwrap();
                (s.start, s.len)
            };
            let n = data.len().min(SEGMENT - len as usize);
            let p = self.file(segment_start);
            #[cfg(windows)]
            let mut f = disk::append_record(&p, new)?;
            #[cfg(not(windows))]
            let mut f = disk::record(&p, new, new)?;
            f.seek(SeekFrom::Start(len))?;
            if let Err(e) = f.write_all(&data[..n]) {
                // Keep the last known prefix. A failed rollback leaves a file
                // that admission must conservatively charge or reject.
                let _ = f.set_len(len);
                drop(f);
                if new {
                    let _ = disk::remove_file(&p);
                }
                return Err(e);
            }
            if new {
                self.index.segments.push_back(Segment {
                    start,
                    len: n as u64,
                });
            } else {
                self.index.segments.back_mut().unwrap().len += n as u64;
            }
            self.index.state.next += n as u64;
            data = &data[n..];
        }
        Ok(())
    }
    pub fn flush(&self) -> io::Result<()> {
        if let Some(dir) = &self.dir {
            for s in &self.index.segments {
                disk::record(&self.file(s.start), false, false)?.sync_all()?;
            }
            disk::sync_dir(dir)?;
        }
        Ok(())
    }
    pub fn read(&self, cursor: u64, max: usize) -> io::Result<Vec<u8>> {
        let s = &self.index.state;
        if cursor < s.earliest || cursor > s.next {
            return Err(invalid());
        }
        let n = self.retained_end().saturating_sub(cursor).min(max as u64) as usize;
        if self.dir.is_none() {
            return Ok(self
                .memory
                .iter()
                .skip((cursor - s.earliest) as usize)
                .take(n)
                .copied()
                .collect());
        }
        let mut out = Vec::with_capacity(n);
        let mut pos = cursor;
        for seg in &self.index.segments {
            if seg.start + seg.len <= pos {
                continue;
            }
            if seg.start > pos {
                break;
            }
            let count = (seg.start + seg.len - pos).min((n - out.len()) as u64) as usize;
            let mut f = disk::record(&self.file(seg.start), false, false)?;
            f.seek(SeekFrom::Start(pos - seg.start))?;
            let old = out.len();
            out.resize(old + count, 0);
            f.read_exact(&mut out[old..])?;
            pos += count as u64;
            if out.len() == n {
                break;
            }
        }
        if out.len() != n {
            return Err(err("retained range incomplete"));
        }
        Ok(out)
    }
    pub fn trim(&mut self, through: u64) -> io::Result<()> {
        if through < self.index.state.earliest || through > self.index.state.next {
            return Err(invalid());
        }
        if self.dir.is_none() {
            let n = (through - self.index.state.earliest).min(self.memory.len() as u64);
            self.memory.drain(..n as usize);
            // Direct admission charges retained bytes, not a historical
            // allocation high-water mark. Release an empty ring completely
            // and amortize partial reductions to avoid copying on every ACK.
            if self.memory.is_empty() {
                self.memory = VecDeque::new();
            } else if self.memory.capacity() > self.memory.len().saturating_mul(2) {
                self.memory.shrink_to_fit();
            }
        } else {
            let mut failure = None;
            while self
                .index
                .segments
                .front()
                .is_some_and(|s| s.start + s.len <= through)
            {
                let segment = self.index.segments.pop_front().unwrap();
                if let Err(e) = disk::remove_file(&self.file(segment.start)) {
                    self.unreclaimed += segment.len;
                    failure = Some(e);
                }
            }
            self.index.state.earliest = through;
            if let Some(e) = failure {
                return Err(e);
            }
        }
        self.index.state.earliest = through;
        Ok(())
    }
    pub fn discard(&mut self, n: usize, reason: &str) {
        self.index.state.next += n as u64;
        self.index.state.truncated = true;
        self.index.state.reason = Some(reason.into());
    }
}
/// Immutable identity of the native executable that created a recoverable record.
/// This is a selector, not a trust anchor or executable pathname.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactIdentity {
    pub version: String,
    pub target: String,
    pub sha256: String,
    pub size: u64,
    pub wire_major: u8,
    pub wire_minor: u8,
}
impl ArtifactIdentity {
    pub fn validate(&self) -> io::Result<()> {
        fixed::<32>(&json!(self.sha256))?;
        if self.version.is_empty()
            || self.version.len() > 64
            || !self
                .version
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
            || !matches!(
                self.target.as_str(),
                "x86_64-unknown-linux-gnu" | "x86_64-pc-windows-msvc"
            )
            || self.size == 0
            || self.size > 64 * 1024 * 1024
            || self.wire_major != 1
            || self.wire_minor != 0
        {
            return Err(invalid());
        }
        Ok(())
    }
}

/// Stable version-one discovery fields. Unknown snapshot/stream schemas are
/// never deserialized, rewritten, reclaimed or used as terminal evidence here.
#[derive(Deserialize)]
pub struct Discovery {
    pub schema: u32,
    pub namespace_id: String,
    pub session_id: String,
    pub incarnation: String,
    pub secret: String,
    pub endpoint: String,
    pub phase: String,
    #[serde(default)]
    pub artifact: Option<ArtifactIdentity>,
    #[serde(default = "recovery_lifetime")]
    pub lifetime: String,
}
fn recovery_lifetime() -> String {
    "recover".into()
}
impl Discovery {
    fn validate(&self, id: &str, ns: &str) -> io::Result<()> {
        safe_id(id)?;
        safe_id(ns)?;
        safe_id(&self.incarnation)?;
        fixed::<32>(&json!(self.secret))?;
        if self.schema == 0
            || self.session_id != id
            || self.namespace_id != ns
            || self.lifetime != "recover"
            || !matches!(
                self.phase.as_str(),
                "prepared" | "starting" | "running" | "finalized"
            )
            || self.endpoint.is_empty()
            || self.endpoint.len() > 4096
            || (self.schema != 1 && self.artifact.is_none())
        {
            return Err(invalid());
        }
        if let Some(artifact) = &self.artifact {
            artifact.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub schema: u32,
    pub namespace_id: String,
    pub session_id: String,
    pub incarnation: String,
    pub secret: String,
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<ArtifactIdentity>,
    #[serde(default = "recovery_lifetime")]
    pub lifetime: String,
    pub phase: String,
    pub revision: u64,
    pub reservation: u64,
    pub snapshot: Value,
    pub streams: BTreeMap<u8, Retained>,
    pub start_op: Option<String>,
    pub spec_digest: Option<String>,
    pub created_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_identity: Option<String>,
    pub retention_until: Option<u64>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}
fn valid_boot_identity(value: &str) -> bool {
    match value.split_once(':') {
        Some(("linux", id)) => safe_id(id).is_ok(),
        Some(("windows", id)) => id.parse::<u32>().is_ok_and(|n| n.to_string() == id),
        _ => false,
    }
}
impl Manifest {
    /// Compare only positively observed, same-platform boot evidence. Old
    /// manifests and unavailable providers remain uncertain, not restarted.
    pub fn host_restarted(&self) -> bool {
        self.boot_identity.as_deref().is_some_and(|stored| {
            sub_platform::boot_identity().is_ok_and(|current| {
                valid_boot_identity(stored)
                    && valid_boot_identity(&current)
                    && stored.split_once(':').map(|(kind, _)| kind)
                        == current.split_once(':').map(|(kind, _)| kind)
                    && stored != current
            })
        })
    }
    pub fn validate(&self, id: &str, ns: &str) -> io::Result<()> {
        safe_id(id)?;
        safe_id(ns)?;
        safe_id(&self.incarnation)?;
        fixed::<32>(&Value::String(self.secret.clone()))?;
        if let Some(artifact) = &self.artifact {
            artifact.validate()?;
        }
        if self.schema != 1
            || self.lifetime != "recover"
            || self.session_id != id
            || self.namespace_id != ns
            || !matches!(
                self.phase.as_str(),
                "prepared" | "starting" | "running" | "finalized"
            )
            || !self.snapshot.is_object()
            || self.reservation > RESERVATION
            || self.streams.len() > 3
            || self
                .boot_identity
                .as_deref()
                .is_some_and(|id| !valid_boot_identity(id))
        {
            return Err(invalid());
        }
        if self.phase == "finalized" {
            let result = &self.snapshot["final"];
            if !result.is_object()
                || result["id"] != self.session_id
                || result["incarnation"] != self.incarnation
            {
                return Err(invalid());
            }
        }
        let mut bytes = 0u64;
        for (code, r) in &self.streams {
            if !(1..=3).contains(code)
                || r.state.earliest > r.state.next
                || r.state.ack > r.state.earliest
                || r.state.ack > r.state.delivered
                || r.state.delivered > r.state.next
                || r.segments.len() > 260
            {
                return Err(invalid());
            }
            let mut end = None;
            for s in &r.segments {
                if end.map_or(s.start > r.state.earliest, |prior| s.start != prior)
                    || s.len == 0
                    || s.len > SEGMENT as u64
                {
                    return Err(invalid());
                }
                bytes = bytes.checked_add(s.len).ok_or_else(invalid)?;
                let next = s.start.checked_add(s.len).ok_or_else(invalid)?;
                if next > r.state.next {
                    return Err(invalid());
                }
                end = Some(next);
            }
            // Only a recorded truncated tail may lack retained bytes. An
            // interior hole is never a valid retained index.
            if end.unwrap_or(r.state.earliest) < r.state.next && !r.state.truncated {
                return Err(invalid());
            }
        }
        if bytes > RESERVATION {
            return Err(invalid());
        }
        Ok(())
    }
    fn deletable(&self) -> bool {
        self.phase == "prepared" || self.cleanup_confirmed()
    }
    fn cleanup_confirmed(&self) -> bool {
        if self.phase != "finalized" {
            return false;
        }
        let final_result = &self.snapshot["final"];
        let cleanup = &final_result["cleanup"];
        (cleanup[0] == "confirmed"
            && matches!(cleanup[1].as_str(), Some("root" | "group" | "strong")))
            || (cleanup[0] == "not_requested"
                && final_result["root_exit"] == json!(["unknown", "spawn_failed"]))
    }
    fn expired(&self, now: u64) -> bool {
        self.cleanup_confirmed()
            && self.snapshot["final"]["finished_at_wall_ms"]
                .as_u64()
                .zip(self.retention_until)
                .is_some_and(|(finished, until)| {
                    self.created_ms <= finished && finished <= until && now >= until
                })
    }
    /// A terminal result is immutable, but retained output may be acknowledged
    /// after finalization. The persisted stream indexes are the cursor authority.
    pub fn observation(&self) -> Value {
        let mut snapshot = self.snapshot.clone();
        if self.phase == "finalized" {
            // This observation is used only after acquiring the lifetime lock.
            snapshot["attached"] = json!(false);
            let streams = self
                .streams
                .iter()
                .map(|(code, stream)| {
                    let name = match code {
                        1 => "stdout",
                        2 => "stderr",
                        _ => "terminal",
                    };
                    (name.to_owned(), stream.state.value())
                })
                .collect();
            snapshot["streams"] = Value::Object(streams);
            snapshot["retained_bytes"] = json!(
                self.streams
                    .values()
                    .flat_map(|r| r.segments.iter())
                    .map(|s| s.len)
                    .sum::<u64>()
            );
        }
        snapshot
    }
    pub fn public(&self) -> Value {
        json!({"namespace_id":self.namespace_id,"session_id":self.session_id,"incarnation":self.incarnation,"artifact":self.artifact,"snapshot":self.observation(),"phase":self.phase})
    }
}
struct TerminalAllocation {
    id: String,
    lock: File,
    manifest: Manifest,
    logical: u64,
    physical: u64,
}
pub struct Namespace {
    pub root: PathBuf,
    pub id: String,
    pub capacity: Capacity,
}
impl Namespace {
    /// Discovery uses the persisted policy; admission supplies an explicit policy.
    pub fn open(root: &Path) -> io::Result<Self> {
        Self::open_with_capacity(root, None)
    }
    /// Read existing namespace identity without creating any storage objects.
    pub fn open_existing(root: &Path) -> io::Result<Self> {
        check_ancestry(root)?;
        check_private_dir(root)?;
        let _a = admission_lock(root, false)?;
        check_private_dir(&root.join("sessions"))?;
        check_private_dir(&root.join(".deleting"))?;
        let record = read_identity(&root.join("namespace.id"))?;
        Ok(Self {
            root: root.to_owned(),
            id: record.id,
            capacity: record.capacity,
        })
    }
    pub fn open_with_capacity(root: &Path, requested: Option<Capacity>) -> io::Result<Self> {
        let requested = requested.map(Capacity::validate).transpose()?;
        check_ancestry(root)?;
        private_dir(root, false)?;
        let existing = disk::exists(&root.join("namespace.id"))?;
        let _admission = admission_lock(root, !existing)?;
        let sessions = root.join("sessions");
        let deleting = root.join(".deleting");
        let p = root.join("namespace.id");
        let empty = || -> io::Result<bool> {
            Ok(disk::entries(&sessions, MAX_RECORDS)?.is_empty()
                && disk::entries(&deleting, MAX_RECORDS)?.is_empty())
        };
        let record = if disk::exists(&p)? {
            // A previously initialized namespace must not silently replace
            // missing directories or its identity.
            check_private_dir(&sessions)?;
            check_private_dir(&deleting)?;
            let mut record = read_identity(&p)?;
            if let Some(capacity) = requested
                && capacity != record.capacity
            {
                if !empty()? {
                    return Err(err("capacity_conflict"));
                }
                record.capacity = capacity;
                publish_identity(&p, &record)?;
            }
            record
        } else {
            private_dir(&sessions, false)?;
            private_dir(&deleting, false)?;
            if !empty()? {
                return Err(err("namespace_unverifiable"));
            }
            let record = NamespaceIdentity {
                schema: 1,
                id: hex_string(&random::<16>()),
                capacity: requested.unwrap_or_default(),
            };
            publish_identity(&p, &record)?;
            record
        };
        Ok(Self {
            root: root.to_owned(),
            id: record.id,
            capacity: record.capacity,
        })
    }
    // A helper may have opened an empty namespace just before another helper
    // changed its policy. Recheck under admission before making any reservation.
    fn check_identity(&self) -> io::Result<()> {
        let record = read_identity(&self.root.join("namespace.id"))?;
        if record.id != self.id || record.capacity != self.capacity {
            return Err(err("capacity_conflict"));
        }
        Ok(())
    }
    pub fn session(&self, id: &str) -> io::Result<PathBuf> {
        safe_id(id)?;
        Ok(self.root.join("sessions").join(id))
    }
    pub fn entries(&self) -> io::Result<Vec<String>> {
        let mut v = vec![];
        for name in disk::entries(&self.root.join("sessions"), MAX_RECORDS)? {
            let id = name.into_string().map_err(|_| invalid())?;
            safe_id(&id)?;
            v.push(id);
        }
        v.sort();
        Ok(v)
    }
    /// Stable opaque keys for discovery, including evidence that cannot be
    /// interpreted as a session. Never open or expose arbitrary entry names.
    pub fn inspection_records(&self) -> io::Result<Vec<(String, Option<String>)>> {
        let _a = admission_lock(&self.root, false)?;
        self.check_identity()?;
        let mut records = Vec::new();
        for name in disk::entries(&self.root.join("sessions"), MAX_RECORDS)? {
            if let Some(id) = name.to_str().filter(|s| safe_id(s).is_ok()) {
                records.push((format!("0{id}"), Some(id.to_owned())));
            } else {
                records.push((
                    format!("1{}", sub_protocol::digest(name.as_encoded_bytes())),
                    None,
                ));
            }
        }
        for name in disk::entries(&self.root.join(".deleting"), MAX_RECORDS)? {
            records.push((
                format!("2{}", sub_protocol::digest(name.as_encoded_bytes())),
                None,
            ));
        }
        records.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(records)
    }
    fn manifest_value(&self, id: &str) -> io::Result<Value> {
        let p = self.session(id)?;
        check_private_dir(&p)?;
        let mut b = Vec::new();
        let file = disk::record(&p.join("manifest.json"), false, false)?;
        file.take(MAX_MANIFEST_BYTES + 1).read_to_end(&mut b)?;
        if b.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(invalid());
        }
        parse_json(&b)
    }
    fn decode_discovery(&self, id: &str, value: Value) -> io::Result<Discovery> {
        let discovery: Discovery = serde_json::from_value(value).map_err(|_| invalid())?;
        discovery.validate(id, &self.id)?;
        Ok(discovery)
    }
    pub fn load(&self, id: &str) -> io::Result<Manifest> {
        let value = self.manifest_value(id)?;
        if value["schema"] != 1 {
            self.decode_discovery(id, value)?;
            return Err(err("incompatible_manifest"));
        }
        let m: Manifest = serde_json::from_value(value).map_err(|_| invalid())?;
        m.validate(id, &self.id)?;
        Ok(m)
    }
    /// Observe the stable discovery identity and lifetime-lock predicate under
    /// admission, without interpreting an incompatible storage schema.
    pub fn discover(&self, id: &str) -> io::Result<(Discovery, bool)> {
        let _a = admission_lock(&self.root, false)?;
        self.check_identity()?;
        let path = self.session(id)?;
        check_private_dir(&path)?;
        let lock = match locked(&path.join("lock"), false) {
            Ok(lock) => Some(lock),
            Err(e) if is_contention(&e) => None,
            Err(e) => return Err(e),
        };
        let d = self.decode_discovery(id, self.manifest_value(id)?)?;
        Ok((d, lock.is_none()))
    }
    pub fn create(
        &self,
        id: &str,
        incarnation: String,
        secret: String,
        endpoint: String,
        created_ms: u64,
        artifact: Option<ArtifactIdentity>,
    ) -> io::Result<Session> {
        if let Some(pin) = &artifact {
            pin.validate()?;
        }
        let _a = admission_lock(&self.root, false)?;
        self.check_identity()?;
        let p = self.session(id)?;
        if disk::exists(&p)? {
            return Err(err("session_exists"));
        }
        let charge = self.account(created_ms)?;
        let volume = disk::volume(&self.root)?;
        let overhead = physical_overhead(volume.allocation_granularity())?;
        let live = RESERVATION.checked_add(overhead).ok_or_else(invalid)?;
        let physical_limit = overhead
            .checked_mul(self.capacity.max_records as u64)
            .and_then(|n| n.checked_add(self.capacity.bytes))
            .ok_or_else(invalid)?;
        if charge.records >= self.capacity.max_records
            || charge.active >= self.capacity.max_active
            || charge.logical > self.capacity.bytes - RESERVATION
            || charge.physical > physical_limit - live
            || volume.available_space() < live
        {
            return Err(err("quota_exceeded"));
        }
        private_dir(&p, true)?;
        let lock = locked(&p.join("lock"), true)?;
        private_dir(&p.join("output"), true)?;
        let m = Manifest {
            schema: 1,
            namespace_id: self.id.clone(),
            session_id: id.into(),
            incarnation,
            secret,
            endpoint,
            artifact,
            lifetime: recovery_lifetime(),
            phase: "prepared".into(),
            revision: 0,
            reservation: RESERVATION,
            snapshot: json!({"phase":"prepared"}),
            streams: BTreeMap::new(),
            start_op: None,
            spec_digest: None,
            created_ms,
            boot_identity: sub_platform::boot_identity()
                .ok()
                .filter(|id| valid_boot_identity(id)),
            retention_until: None,
            metadata: BTreeMap::new(),
        };
        let mut session = Session {
            dir: p,
            manifest: m,
            _lock: lock,
        };
        session.publish()?;
        Ok(session)
    }
    fn account(&self, now: u64) -> io::Result<Accounting> {
        let unit = disk::volume(&self.root)?.allocation_granularity();
        let overhead = physical_overhead(unit)?;
        // A failed deletion can contain an unknown amount of storage. Preserve
        // evidence and refuse admission rather than silently release its charge.
        if !disk::entries(&self.root.join(".deleting"), MAX_RECORDS)?.is_empty() {
            return Err(err("quota_exceeded"));
        }
        let mut charge = Accounting::default();
        for id in self.entries().map_err(|_| err("quota_exceeded"))? {
            let path = self.session(&id)?;
            check_private_dir(&path)?;
            match locked(&path.join("lock"), false) {
                Ok(lock) => {
                    let m = self.load(&id).map_err(|_| err("quota_exceeded"))?;
                    if m.cleanup_confirmed() {
                        let (bytes, physical) = retained_allocation(&path, &m, unit)
                            .map_err(|_| err("quota_exceeded"))?;
                        if m.expired(now) {
                            self.delete_locked(&id, lock)?;
                            continue;
                        }
                        charge.charge(bytes, physical)?;
                    } else {
                        // No verified terminal cleanup: preserve the full reservation.
                        charge.reserve(overhead)?;
                    }
                }
                Err(e) if is_contention(&e) => {
                    // A writer or retained reader holds this record. Never shrink
                    // its charge from a snapshot that could be changing.
                    charge.reserve(overhead)?;
                }
                Err(_) => return Err(err("quota_exceeded")),
            }
            charge.records += 1;
        }
        Ok(charge)
    }
    /// A bounded administrative scan. Accounting uses the same reservation
    /// and retained-allocation rules as admission. Unknown layouts remain
    /// charged conservatively and are never deleted by expiry maintenance.
    pub fn maintenance(&self, now: u64, deadline: Instant, read_only: bool) -> io::Result<Value> {
        let _admission = admission_lock(&self.root, false)?;
        self.check_identity()?;
        let volume = disk::volume(&self.root)?;
        let unit = volume.allocation_granularity();
        let overhead = physical_overhead(unit)?;
        let names = disk::entries(&self.root.join("sessions"), MAX_RECORDS)?;
        let remnants = disk::entries(&self.root.join(".deleting"), MAX_RECORDS)?.len();
        let mut charge = Accounting::default();
        let mut quarantined = 0usize;
        let mut locked_records = 0usize;
        let mut expired = 0usize;
        let mut reclaimed = 0usize;
        let mut deletion_failures = 0usize;
        let mut ack_reclaimed_bytes = 0u64;
        let mut ack_reclamation_failures = 0usize;
        let mut temporary_records = 0usize;
        let mut complete = true;
        for name in names {
            if Instant::now() >= deadline {
                complete = false;
                break;
            }
            let terminal = (|| -> io::Result<Option<TerminalAllocation>> {
                let id = name.to_str().ok_or_else(invalid)?;
                let path = self.session(id)?;
                check_private_dir(&path)?;
                let lock = match locked(&path.join("lock"), false) {
                    Ok(lock) => lock,
                    Err(e) if is_contention(&e) => {
                        locked_records += 1;
                        return Ok(None);
                    }
                    Err(e) => return Err(e),
                };
                let m = self.load(id)?;
                if !m.cleanup_confirmed() {
                    return Ok(None);
                }
                let (logical, physical) = retained_allocation(&path, &m, unit)?;
                if disk::entries(&path, MAX_TEMP_FILES + 3)?
                    .iter()
                    .any(|n| n.to_str().is_some_and(|s| s.starts_with(".manifest.tmp-")))
                {
                    temporary_records += 1;
                }
                Ok(Some(TerminalAllocation {
                    id: id.to_owned(),
                    lock,
                    manifest: m,
                    logical,
                    physical,
                }))
            })();
            match terminal {
                Ok(Some(TerminalAllocation {
                    id,
                    lock,
                    manifest,
                    mut logical,
                    mut physical,
                })) => {
                    if manifest.expired(now) {
                        expired += 1;
                        if !read_only && Instant::now() < deadline {
                            if self.delete_locked(&id, lock).is_ok() {
                                reclaimed += 1;
                                continue;
                            }
                            deletion_failures += 1;
                            // A failed rename/remove may have left an unknown
                            // amount of data in .deleting. Do not release charge.
                            charge.reserve(overhead)?;
                            charge.records += 1;
                            continue;
                        }
                    }
                    let indexed: u64 = manifest
                        .streams
                        .values()
                        .flat_map(|stream| &stream.segments)
                        .map(|seg| seg.len)
                        .sum();
                    if !read_only && logical > indexed && Instant::now() < deadline {
                        let path = self.session(&id)?;
                        match reclaim_published_prefixes(&path, &manifest, deadline).and_then(
                            |bytes| {
                                retained_allocation(&path, &manifest, unit)
                                    .map(|allocation| (bytes, allocation))
                            },
                        ) {
                            Ok((bytes, (remaining, allocated))) => {
                                ack_reclaimed_bytes += bytes;
                                logical = remaining;
                                physical = allocated;
                            }
                            Err(_) => ack_reclamation_failures += 1,
                        }
                    }
                    charge.charge(logical, physical)?;
                }
                Ok(None) => charge.reserve(overhead)?,
                Err(_) => {
                    quarantined += 1;
                    charge.reserve(overhead)?;
                }
            }
            charge.records += 1;
        }
        Ok(json!({
            "namespace_id": self.id,
            "capacity": self.capacity,
            "records": charge.records,
            "reserved_records": charge.active,
            "locked_records": locked_records,
            "quarantined_records": quarantined,
            "deletion_remnants": remnants,
            "temporary_records": temporary_records,
            "expired_records": expired,
            "reclaimed_records": reclaimed,
            "deletion_failures": deletion_failures,
            "ack_reclaimed_bytes": ack_reclaimed_bytes,
            "ack_reclamation_failures": ack_reclamation_failures,
            "scan_complete": complete,
            "accounting_complete": complete && quarantined == 0 && remnants == 0 && deletion_failures == 0 && ack_reclamation_failures == 0,
            "logical_charge_bytes": charge.logical,
            "physical_charge_bytes": charge.physical,
            "volume_available_bytes": volume.available_space(),
            "read_only": read_only
        }))
    }
    pub fn inspect(&self, id: &str) -> io::Result<(Manifest, &'static str)> {
        let _a = admission_lock(&self.root, false)?;
        self.check_identity()?;
        let p = self.session(id)?;
        if !disk::exists(&p)? {
            return Err(io::ErrorKind::NotFound.into());
        }
        check_private_dir(&p)?;
        match locked(&p.join("lock"), false) {
            Ok(_l) => {
                let m = self.load(id).map_err(|e| {
                    if e.kind() == io::ErrorKind::NotFound {
                        invalid()
                    } else {
                        e
                    }
                })?;
                let outcome = match m.phase.as_str() {
                    "prepared" => "never_started",
                    "starting" => "outcome_unknown",
                    "running" => "lost",
                    "finalized"
                        if m.snapshot["final"]["cleanup"] == json!(["not_requested"])
                            && m.snapshot["final"]["root_exit"]
                                == json!(["unknown", "spawn_failed"]) =>
                    {
                        "never_started"
                    }
                    "finalized" => "finished",
                    _ => return Err(invalid()),
                };
                Ok((m, outcome))
            }
            Err(e) if is_contention(&e) => {
                let m = self.load(id).map_err(|e| {
                    if e.kind() == io::ErrorKind::NotFound {
                        invalid()
                    } else {
                        e
                    }
                })?;
                Ok((m, "unreachable"))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Err(invalid()),
            Err(e) => Err(e),
        }
    }
    pub fn retained(&self, id: &str) -> io::Result<Session> {
        let _a = admission_lock(&self.root, false)?;
        self.check_identity()?;
        let p = self.session(id)?;
        check_private_dir(&p)?;
        let lock = locked(&p.join("lock"), false)?;
        let m = self.load(id)?;
        if m.phase != "finalized" {
            return Err(err("not_finalized"));
        }
        check_private_dir(&p.join("output"))?;
        Ok(Session {
            dir: p,
            manifest: m,
            _lock: lock,
        })
    }
    pub fn forget(&self, id: &str, incarnation: &str) -> io::Result<()> {
        let _a = admission_lock(&self.root, false)?;
        self.check_identity()?;
        let p = self.session(id)?;
        check_private_dir(&p)?;
        let lock = locked(&p.join("lock"), false)?;
        let m = self.load(id)?;
        if m.incarnation != incarnation || !m.deletable() {
            return Err(err("not_finalized"));
        }
        self.delete_locked(id, lock)
    }
    // All cooperating openers take admission before resolving a session path.
    // Windows may require closing the session lock before rename; the admission
    // lock remains held throughout rename and removal.
    fn delete_locked(&self, id: &str, lock: File) -> io::Result<()> {
        let p = self.session(id)?;
        let dst = self.root.join(".deleting").join(id);
        #[cfg(windows)]
        drop(lock);
        let result = disk::delete_tree(&p, &dst);
        #[cfg(not(windows))]
        drop(lock);
        result
    }
}
// Called only after validated allocation and with admission and lifetime locks.
// Reconfirm the visible record before reclaiming whole, unreferenced segments
// wholly below its published retained floor. Unknown tails are evidence.
fn reclaim_published_prefixes(
    path: &Path,
    manifest: &Manifest,
    deadline: Instant,
) -> io::Result<u64> {
    let output = path.join("output");
    let mut eligible = Vec::new();
    for entry in disk::entries(&output, MAX_SEGMENT_FILES)? {
        if Instant::now() >= deadline {
            return Err(err("maintenance deadline"));
        }
        let name = entry.into_string().map_err(|_| invalid())?;
        let (code, offset) = name.split_once('-').ok_or_else(invalid)?;
        let code = code.parse::<u8>().map_err(|_| invalid())?;
        let start = offset
            .strip_suffix(".bin")
            .ok_or_else(invalid)?
            .parse::<u64>()
            .map_err(|_| invalid())?;
        if name != format!("{code}-{start:020}.bin") {
            return Err(invalid());
        }
        let Some(stream) = manifest.streams.get(&code) else {
            continue;
        };
        if stream.segments.iter().any(|s| s.start == start) {
            continue;
        }
        let file = output.join(name);
        let len = disk::record(&file, false, false)?.metadata()?.len();
        if len > 0
            && start
                .checked_add(len)
                .is_some_and(|end| end <= stream.state.earliest)
        {
            eligible.push((file, len));
        }
    }
    if eligible.is_empty() {
        return Ok(0);
    }
    disk::record(&path.join("manifest.json"), false, false)?.sync_all()?;
    disk::sync_dir(path)?;
    let mut reclaimed = 0;
    for (file, len) in eligible {
        if Instant::now() >= deadline {
            return Err(err("maintenance deadline"));
        }
        disk::remove_file(&file)?;
        reclaimed += len;
    }
    disk::sync_dir(&output)?;
    Ok(reclaimed)
}

// Reconstruct terminal charge from actual segment files, including files left
// behind by a crash after durable ACK publication. Charge entire files, not
// just their unacknowledged suffix. Refuse unknown allocation or file layouts.
fn retained_allocation(path: &Path, manifest: &Manifest, unit: u64) -> io::Result<(u64, u64)> {
    let output = path.join("output");
    check_private_dir(&output)?;
    let mut expected = BTreeMap::new();
    for (code, stream) in &manifest.streams {
        for segment in &stream.segments {
            expected.insert(format!("{code}-{:020}.bin", segment.start), segment.len);
        }
    }
    let mut total = 0u64;
    // Allow directory and filesystem index metadata in addition to each
    // file's observed allocation. Resident/compressed data can report less
    // than logical length; never use that to reduce the logical charge.
    let mut physical = unit.checked_mul(CONTROL_RECORDS).ok_or_else(invalid)?;
    for entry in disk::entries(&output, MAX_SEGMENT_FILES)? {
        let name = entry.into_string().map_err(|_| invalid())?;
        let file = disk::record(&output.join(&name), false, false)?;
        let metadata = file.metadata()?;
        physical = physical
            .checked_add(FileExt::allocated_size(&file)?.max(metadata.len()))
            .and_then(|n| n.checked_add(unit))
            .ok_or_else(invalid)?;
        if metadata.len() > SEGMENT as u64 {
            return Err(invalid());
        }
        let name_bytes = name.as_bytes();
        if name_bytes.len() != 26
            || !matches!(name_bytes[0], b'1'..=b'3')
            || name_bytes[1] != b'-'
            || !name_bytes[2..22].iter().all(u8::is_ascii_digit)
            || &name_bytes[22..] != b".bin"
        {
            return Err(invalid());
        }
        if let Some(len) = expected.remove(&name)
            && metadata.len() != len
        {
            return Err(invalid());
        }
        total = total.checked_add(metadata.len()).ok_or_else(invalid)?;
    }
    if !expected.is_empty() || total > RESERVATION {
        return Err(invalid());
    }
    // The control and publication overhead is separate from logical output.
    // Bound it as well; unknown objects cannot release their reservation.
    let mut temporary = 0;
    for entry in disk::entries(path, MAX_TEMP_FILES + 3)? {
        let name = entry.into_string().map_err(|_| invalid())?;
        if name == "output" {
            continue;
        }
        let file = disk::record(&path.join(&name), false, false)?;
        let metadata = file.metadata()?;
        physical = physical
            .checked_add(FileExt::allocated_size(&file)?.max(metadata.len()))
            .and_then(|n| n.checked_add(unit))
            .ok_or_else(invalid)?;
        if name == "lock" && metadata.len() == 0
            || name == "manifest.json" && metadata.len() <= MAX_MANIFEST_BYTES
        {
            continue;
        }
        if let Some(suffix) = name.strip_prefix(".manifest.tmp-")
            && safe_id(suffix).is_ok()
            && metadata.len() <= MAX_MANIFEST_BYTES
            && temporary < MAX_TEMP_FILES
        {
            temporary += 1;
            continue;
        }
        return Err(invalid());
    }
    let bound = total
        .checked_add(physical_overhead(unit)?)
        .ok_or_else(invalid)?;
    if physical > bound {
        return Err(invalid());
    }
    Ok((total, physical))
}
/// Outcome of a native stream-index publication attempt. Only Confirmed
/// authorizes physical deletion; Pending must be reconciled before another
/// snapshot can publish a different index.
#[derive(Debug, PartialEq, Eq)]
pub enum StreamPublication {
    Confirmed,
    Unchanged,
    Pending,
}
pub struct Session {
    pub dir: PathBuf,
    pub manifest: Manifest,
    _lock: File,
}
impl Session {
    pub fn publish(&mut self) -> io::Result<()> {
        self.manifest
            .validate(&self.manifest.session_id, &self.manifest.namespace_id)?;
        self.manifest.revision = self.manifest.revision.checked_add(1).ok_or_else(invalid)?;
        let data = serde_json::to_vec(&self.manifest).map_err(|_| invalid())?;
        if data.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(invalid());
        }
        atomic(&self.dir.join("manifest.json"), &data)
    }
    fn visible_bytes(&self) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        disk::record(&self.dir.join("manifest.json"), false, false)?
            .take(MAX_MANIFEST_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(invalid());
        }
        Ok(bytes)
    }

    pub fn publish_streams(&mut self, streams: BTreeMap<u8, Retained>) -> StreamPublication {
        let before = self.visible_bytes().ok();
        let previous = std::mem::replace(&mut self.manifest.streams, streams);
        if self.publish().is_ok() {
            return StreamPublication::Confirmed;
        }
        self.manifest.streams = previous;
        // The lifetime lock excludes other writers. Only exact equality of
        // the complete prior record proves replacement did not become visible.
        if before.is_some() && before == self.visible_bytes().ok() {
            StreamPublication::Unchanged
        } else {
            StreamPublication::Pending
        }
    }

    pub fn output(&self) -> PathBuf {
        self.dir.join("output")
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    struct TestRoot(PathBuf);
    impl TestRoot {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("sub-test-{}", hex_string(&random::<16>()))))
        }
    }
    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn create(ns: &Namespace, now: u64) -> io::Result<Session> {
        ns.create(
            &hex_string(&random::<16>()),
            hex_string(&random::<16>()),
            hex_string(&random::<32>()),
            "private".into(),
            now,
            None,
        )
    }
    #[test]
    fn hex_encoding_preserves_all_bytes_and_identity_widths() {
        // The old implementation is an independent oracle, not a dependency
        // of the runtime. Include leading zeroes and every possible byte.
        let bytes: Vec<u8> = (0..=255).collect();
        for input in [
            &bytes[..0],
            &bytes[..1],
            &bytes[..16],
            &bytes[..32],
            &bytes[..],
        ] {
            let expected: String = input.iter().map(|x| format!("{x:02x}")).collect();
            assert_eq!(hex_string(input), expected);
            assert_eq!(hex_string(input).len(), input.len() * 2);
        }
        assert_eq!(hex_string(&[0, 1, 15, 16, 171, 255]), "00010f10abff");
    }

    #[test]
    fn hex_encoded_identity_and_secret_survive_native_discovery() {
        // Compare to independently authored v1 discovery values, including
        // a leading-zero secret. No new record format or decoder is involved.
        let raw = include_bytes!("../tests/fixtures/discovery-v1.json");
        let golden: Discovery = serde_json::from_slice(raw).unwrap();
        let namespace_bytes: Vec<u8> = (0..16).map(|n| n * 17).collect();
        let mut id_bytes = namespace_bytes.clone();
        id_bytes.rotate_left(1);
        let id = hex_string(&id_bytes);
        id_bytes.rotate_left(1);
        let incarnation = hex_string(&id_bytes);
        let secret = hex_string(&(0..32).collect::<Vec<u8>>());
        assert_eq!(id, golden.session_id);
        assert_eq!(incarnation, golden.incarnation);
        assert_eq!(secret, golden.secret);
        assert_eq!(hex_string(&namespace_bytes), golden.namespace_id);

        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let session = ns
            .create(
                &id,
                incarnation.clone(),
                secret.clone(),
                golden.endpoint,
                100,
                None,
            )
            .unwrap();
        drop(session);
        let reopened = Namespace::open(&root.0).unwrap();
        assert_eq!(reopened.id, ns.id);
        assert_eq!(reopened.entries().unwrap(), vec![id.clone()]);
        let (record, held) = reopened.discover(&id).unwrap();
        assert!(!held);
        assert_eq!(record.namespace_id, ns.id);
        assert_eq!(record.session_id, id);
        assert_eq!(record.incarnation, incarnation);
        assert_eq!(record.secret, secret);
        reopened.forget(&id, &incarnation).unwrap();
        assert!(reopened.entries().unwrap().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn descriptor_relative_records_preserve_flags_and_native_errors() {
        use rustix::io::fcntl_getfd;
        use std::os::unix::fs::{MetadataExt, symlink};

        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let path = ns.root.join("record-test");
        let file = disk::record(&path, true, true).unwrap();
        assert!(
            fcntl_getfd(&file)
                .unwrap()
                .contains(rustix::io::FdFlags::CLOEXEC)
        );
        assert!(
            rustix::fs::fcntl_getfl(&file)
                .unwrap()
                .contains(rustix::fs::OFlags::NONBLOCK)
        );
        assert_eq!(file.metadata().unwrap().mode() & 0o777, 0o600);
        assert_eq!(
            disk::record(&path, true, true).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        drop(file);
        disk::remove_file(&path).unwrap();
        assert!(!disk::exists(&path).unwrap());
        assert_eq!(
            disk::record(&path, false, false).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        symlink(ns.root.join("absent-target"), &path).unwrap();
        assert!(disk::exists(&path).unwrap());
        assert_eq!(
            disk::record(&path, false, false)
                .unwrap_err()
                .raw_os_error(),
            Some(libc::ELOOP)
        );
        disk::remove_file(&path).unwrap();
        assert!(!ns.root.join("absent-target").exists());
    }

    #[test]
    fn exclusive_lock_distinguishes_contention_from_missing_record() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let path = ns.root.join("admission.lock");
        let owner = locked(&path, false).unwrap();
        let busy = locked(&path, false).unwrap_err();
        assert_eq!(busy.kind(), io::ErrorKind::WouldBlock);
        assert!(is_contention(&busy));
        let missing = locked(&ns.root.join("absent.lock"), false).unwrap_err();
        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
        assert!(!is_contention(&missing));
        drop(owner);
        assert!(locked(&path, false).is_ok());
    }

    #[test]
    fn lifetime_lock_is_held_independently_of_admission() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let session = create(&ns, 100).unwrap();
        let id = session.manifest.session_id.clone();
        let incarnation = session.manifest.incarnation.clone();
        let lock = session.dir.join("lock");
        assert!(is_contention(&locked(&lock, false).unwrap_err()));
        assert!(ns.discover(&id).unwrap().1);
        assert!(admission_lock(&ns.root, false).is_ok());
        drop(session);
        assert!(!ns.discover(&id).unwrap().1);
        assert!(locked(&lock, false).is_ok());
        ns.forget(&id, &incarnation).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn admission_scope_releases_even_if_a_fork_inherited_the_descriptor() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let admission = admission_lock(&ns.root, false).unwrap();
        // dup shares the same open file description, as fork does. Hold it
        // across the owner's drop without relying on process scheduling.
        let inherited = admission.0.try_clone().unwrap();
        assert!(matches!(admission_lock(&ns.root, false), Err(e) if is_contention(&e)));
        drop(admission);
        let next = admission_lock(&ns.root, false).unwrap();
        drop(inherited);
        assert!(matches!(admission_lock(&ns.root, false), Err(e) if is_contention(&e)));
        drop(next);
        assert!(admission_lock(&ns.root, false).is_ok());
    }

    #[test]
    fn frozen_discovery_envelope_is_independent_of_record_schema() {
        let raw = include_bytes!("../tests/fixtures/discovery-v1.json");
        let mut value = parse_json(raw).unwrap();
        let id = "112233445566778899aabbccddeeff00";
        let ns = "00112233445566778899aabbccddeeff";
        let d: Discovery = serde_json::from_value(value.clone()).unwrap();
        d.validate(id, ns).unwrap();
        assert_eq!(d.incarnation, "2233445566778899aabbccddeeff0011");
        assert_eq!(d.artifact.unwrap().size, 1_048_576);
        value["schema"] = json!(2);
        value["streams"] = json!(["unfamiliar", 1]);
        let d: Discovery = serde_json::from_value(value.clone()).unwrap();
        d.validate(id, ns).unwrap();
        assert!(d.validate(id, id).is_err());
        let mut bad = value.clone();
        bad["artifact"]["wire_minor"] = json!(1);
        assert!(
            serde_json::from_value::<Discovery>(bad)
                .unwrap()
                .validate(id, ns)
                .is_err()
        );
        let mut bad = value.clone();
        bad["artifact"]["path"] = json!("not-a-selector");
        assert!(serde_json::from_value::<Discovery>(bad).is_err());
        value.as_object_mut().unwrap().remove("artifact");
        assert!(
            serde_json::from_value::<Discovery>(value.clone())
                .unwrap()
                .validate(id, ns)
                .is_err()
        );
        value["schema"] = json!(1);
        // An existing pre-pin v1 record remains readable by its own decoder.
        serde_json::from_value::<Discovery>(value)
            .unwrap()
            .validate(id, ns)
            .unwrap();
    }
    fn finalize(s: &mut Session, cleanup: Value, until: u64) {
        s.manifest.phase = "finalized".into();
        s.manifest.snapshot = json!({"phase":"finalized", "final":{
            "id":s.manifest.session_id,"incarnation":s.manifest.incarnation,
            "root_exit":["code",0], "cleanup":cleanup,
            "finished_at_wall_ms":200
        }});
        s.manifest.retention_until = Some(until);
        s.publish().unwrap();
    }

    #[test]
    fn default_namespace_reserves_thirty_two_records_and_rejects_the_next() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut sessions: Vec<_> = (0..32).map(|_| create(&ns, 100).unwrap()).collect();
        let deadline = || Instant::now() + std::time::Duration::from_secs(15);
        let report = ns.maintenance(100, deadline(), true).unwrap();
        assert_eq!(report["reserved_records"], 32);
        assert_eq!(report["locked_records"], 32);
        assert_eq!(report["logical_charge_bytes"], DISK_QUOTA);
        assert_eq!(
            create(&ns, 100).err().unwrap().to_string(),
            "quota_exceeded"
        );

        // Releasing the lifetime lock alone is not a durable cleanup proof.
        let first = sessions.pop().unwrap();
        let id = first.manifest.session_id.clone();
        let inc = first.manifest.incarnation.clone();
        drop(first);
        assert_eq!(
            create(&ns, 100).err().unwrap().to_string(),
            "quota_exceeded"
        );
        ns.forget(&id, &inc).unwrap();
        sessions.push(create(&ns, 100).unwrap());
        assert_eq!(
            ns.maintenance(100, deadline(), true).unwrap()["logical_charge_bytes"],
            DISK_QUOTA
        );
        for session in sessions {
            let id = session.manifest.session_id.clone();
            let inc = session.manifest.incarnation.clone();
            drop(session);
            ns.forget(&id, &inc).unwrap();
        }
        let report = ns.maintenance(100, deadline(), true).unwrap();
        assert_eq!(report["records"], 0);
        assert_eq!(report["logical_charge_bytes"], 0);
        assert_eq!(report["physical_charge_bytes"], 0);
    }

    #[test]
    fn configured_capacity_is_persisted_and_cannot_change_with_records() {
        let root = TestRoot::new();
        let small = Capacity {
            bytes: RESERVATION,
            max_active: 1,
            max_records: 2,
        };
        let larger = Capacity {
            bytes: 2 * RESERVATION,
            max_active: 2,
            max_records: 2,
        };
        assert!(
            Namespace::open_with_capacity(&root.0, Some(Capacity { bytes: 1, ..small })).is_err()
        );
        assert!(!root.0.exists());
        let ns = Namespace::open_with_capacity(&root.0, Some(small)).unwrap();
        assert_eq!(Namespace::open_existing(&root.0).unwrap().capacity, small);
        let mut first = create(&ns, 100).unwrap();
        assert_eq!(
            create(&ns, 101).err().unwrap().to_string(),
            "quota_exceeded"
        );
        assert_eq!(
            Namespace::open_with_capacity(&root.0, Some(larger))
                .err()
                .unwrap()
                .to_string(),
            "capacity_conflict"
        );
        let id = first.manifest.session_id.clone();
        let inc = first.manifest.incarnation.clone();
        finalize(&mut first, json!(["confirmed", "group"]), 1000);
        drop(first);
        let mut second = create(&ns, 300).unwrap();
        let id2 = second.manifest.session_id.clone();
        let inc2 = second.manifest.incarnation.clone();
        finalize(&mut second, json!(["confirmed", "group"]), 1000);
        drop(second);
        assert_eq!(
            create(&ns, 301).err().unwrap().to_string(),
            "quota_exceeded"
        );
        assert_eq!(
            Namespace::open_with_capacity(&root.0, Some(larger))
                .err()
                .unwrap()
                .to_string(),
            "capacity_conflict"
        );
        ns.forget(&id, &inc).unwrap();
        ns.forget(&id2, &inc2).unwrap();
        let changed = Namespace::open_with_capacity(&root.0, Some(larger)).unwrap();
        assert_eq!(changed.id, ns.id);
        assert_eq!(
            create(&ns, 400).err().unwrap().to_string(),
            "capacity_conflict"
        );
        let _first = create(&changed, 400).unwrap();
        let _second = create(&changed, 400).unwrap();
        assert_eq!(
            create(&changed, 401).err().unwrap().to_string(),
            "quota_exceeded"
        );
    }

    #[test]
    fn read_only_namespace_and_opaque_quarantine_keys_preserve_evidence() {
        let root = TestRoot::new();
        assert!(Namespace::open_existing(&root.0).is_err());
        assert!(!root.0.exists());
        let ns = Namespace::open(&root.0).unwrap();
        let s = create(&ns, 100).unwrap();
        let invalid = ns.root.join("sessions").join("invalid-name");
        let remnant = ns.root.join(".deleting").join("failed-deletion");
        private_dir(&invalid, false).unwrap();
        private_dir(&remnant, false).unwrap();
        let keys = Namespace::open_existing(&root.0)
            .unwrap()
            .inspection_records()
            .unwrap();
        assert_eq!(keys.len(), 3);
        assert_eq!(
            keys[0],
            (
                format!("0{}", s.manifest.session_id),
                Some(s.manifest.session_id.clone())
            )
        );
        assert!(keys[1].0.starts_with('1') && keys[1].1.is_none());
        assert!(keys[2].0.starts_with('2') && keys[2].1.is_none());
        assert_eq!(keys, ns.inspection_records().unwrap());
        assert!(invalid.exists() && remnant.exists());
        assert!(create(&ns, 101).is_err());
    }

    #[test]
    fn failed_publication_preserves_previous_revision_until_retry() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut s = create(&ns, 100).unwrap();
        let id = s.manifest.session_id.clone();
        let old = serde_json::to_value(ns.load(&id).unwrap()).unwrap();
        s.manifest.phase = "running".into();
        s.manifest.snapshot = json!({"phase":"running"});
        for stage in [
            PublicationFault::Create,
            PublicationFault::Write,
            PublicationFault::Flush,
            PublicationFault::Replace,
        ] {
            PUBLICATION_FAULT.with(|fault| fault.set(Some(stage)));
            assert_eq!(
                s.publish().unwrap_err().to_string(),
                "injected publication failure"
            );
            assert_eq!(serde_json::to_value(ns.load(&id).unwrap()).unwrap(), old);
            assert!(
                !disk::entries(&s.dir, MAX_TEMP_FILES + 8)
                    .unwrap()
                    .iter()
                    .any(|n| n.to_string_lossy().starts_with(".manifest.tmp-"))
            );
        }
        // A replacement may become visible before a later durability error.
        // Do not report successful publication or restore old bytes in place.
        PUBLICATION_FAULT.with(|fault| fault.set(Some(PublicationFault::AfterReplace)));
        assert!(s.publish().is_err());
        let visible = ns.load(&id).unwrap();
        assert_eq!(visible.phase, "running");
        assert!(visible.revision > old["revision"].as_u64().unwrap());
        assert!(ns.retained(&id).is_err());
        s.publish().unwrap();
        let new = ns.load(&id).unwrap();
        assert_eq!(new.phase, "running");
        assert!(new.revision > visible.revision);
    }

    #[test]
    fn stream_publication_distinguishes_rejected_and_visible_unconfirmed_ack() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut session = create(&ns, 100).unwrap();
        let id = session.manifest.session_id.clone();
        let mut channel = Channel::new(1, Some(session.output()));
        channel.append(b"retained").unwrap();
        channel.flush().unwrap();
        session.manifest.streams.insert(1, channel.index.clone());
        session.publish().unwrap();
        let mut index = channel.index.clone();
        index.state.deliver(0, 8).unwrap();
        index.state.acknowledge(8).unwrap();
        index.state.earliest = 8;
        index.segments.clear();
        let planned = BTreeMap::from([(1, index)]);
        PUBLICATION_FAULT.with(|fault| fault.set(Some(PublicationFault::Replace)));
        assert_eq!(
            session.publish_streams(planned.clone()),
            StreamPublication::Unchanged
        );
        assert_eq!(ns.load(&id).unwrap().streams[&1].state.ack, 0);
        PUBLICATION_FAULT.with(|fault| fault.set(Some(PublicationFault::AfterReplace)));
        assert_eq!(
            session.publish_streams(planned.clone()),
            StreamPublication::Pending
        );
        assert_eq!(session.manifest.streams[&1].state.ack, 0);
        assert_eq!(ns.load(&id).unwrap().streams[&1].state.ack, 8);
        assert_eq!(channel.read(0, 8).unwrap(), b"retained");
        assert_eq!(
            session.publish_streams(planned),
            StreamPublication::Confirmed
        );
        channel.trim(8).unwrap();
        assert_eq!(channel.physical(), 0);
        assert_eq!(ns.load(&id).unwrap().streams[&1].state.ack, 8);
    }

    #[cfg(unix)]
    #[test]
    fn state_paths_and_records_reject_links_and_foreign_permissions() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let linked = TestRoot::new();
        symlink(&root.0, &linked.0).unwrap();
        assert!(Namespace::open(&linked.0).is_err());
        assert!(Namespace::open(&linked.0.join("nested")).is_err());
        fs::remove_file(&linked.0).unwrap();
        let id = root.0.join("namespace.id");
        fs::set_permissions(&id, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Namespace::open(&root.0).is_err());
        fs::set_permissions(&id, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(Namespace::open(&root.0).unwrap().id, ns.id);
        let alias = root.0.join("alias");
        fs::hard_link(&id, &alias).unwrap();
        assert!(Namespace::open(&root.0).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn replacing_output_directory_with_symlink_cannot_read_or_write_elsewhere() {
        use std::os::unix::fs::symlink;
        let root = TestRoot::new();
        let other = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        private_dir(&other.0, true).unwrap();
        let s = create(&ns, 100).unwrap();
        let output = s.output();
        let mut channel = Channel::new(1, Some(output.clone()));
        channel.append(b"original").unwrap();
        channel.flush().unwrap();
        let segment = channel.file(0).file_name().unwrap().to_owned();
        let foreign = other.0.join(&segment);
        let mut file = disk::record(&foreign, true, true).unwrap();
        file.write_all(b"outside!").unwrap();
        drop(file);
        fs::rename(&output, s.dir.join("saved-output")).unwrap();
        symlink(&other.0, &output).unwrap();
        assert!(channel.read(0, 8).is_err());
        assert!(channel.append(b"must not escape").is_err());
        assert!(channel.trim(8).is_err());
        assert!(channel.flush().is_err());
        assert_eq!(fs::read(&foreign).unwrap(), b"outside!");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn publication_rejects_a_substituted_manifest_and_shared_ancestor() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = TestRoot::new();
        let other = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut session = create(&ns, 100).unwrap();
        private_dir(&other.0, true).unwrap();
        let target = other.0.join("unrelated");
        let mut file = disk::record(&target, true, true).unwrap();
        file.write_all(b"preserve").unwrap();
        drop(file);
        let manifest = session.dir.join("manifest.json");
        fs::rename(&manifest, session.dir.join("saved-manifest")).unwrap();
        symlink(&target, &manifest).unwrap();
        assert!(session.publish().is_err());
        assert_eq!(fs::read(&target).unwrap(), b"preserve");
        assert!(
            fs::symlink_metadata(&manifest)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        fs::set_permissions(&other.0, fs::Permissions::from_mode(0o777)).unwrap();
        assert!(Namespace::open(&other.0.join("nested")).is_err());
        fs::set_permissions(&other.0, fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn missing_namespace_identity_is_not_recreated_over_existing_records() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let session = create(&ns, 100).unwrap();
        let manifest = session.dir.join("manifest.json");
        drop(session);
        fs::remove_file(root.0.join("namespace.id")).unwrap();
        assert!(Namespace::open(&root.0).is_err());
        assert!(!root.0.join("namespace.id").exists());
        assert!(manifest.exists());
    }

    #[test]
    fn invalid_stream_indexes_cannot_be_published() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let session = create(&ns, 100).unwrap();
        let mut manifest = session.manifest.clone();
        let mut stream = Retained::default();
        stream.state.next = 12;
        stream.segments.push_back(Segment { start: 0, len: 4 });
        stream.segments.push_back(Segment { start: 8, len: 4 });
        manifest.streams.insert(1, stream.clone());
        assert!(manifest.validate(&manifest.session_id, &ns.id).is_err());
        stream.segments[0].len = 8;
        manifest.streams.insert(1, stream.clone());
        assert!(manifest.validate(&manifest.session_id, &ns.id).is_ok());
        stream.state.ack = 1;
        manifest.streams.insert(1, stream);
        assert!(manifest.validate(&manifest.session_id, &ns.id).is_err());
    }

    #[test]
    fn admission_charges_live_reservations_and_entire_retained_segments() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut live: Vec<_> = (0..MAX_ACTIVE).map(|_| create(&ns, 100).unwrap()).collect();
        assert_eq!(
            ns.account(100).unwrap().counts(),
            (MAX_ACTIVE, MAX_ACTIVE, DISK_QUOTA)
        );
        assert_eq!(
            create(&ns, 100).err().unwrap().to_string(),
            "quota_exceeded"
        );

        let mut finished = live.pop().unwrap();
        let id = finished.manifest.session_id.clone();
        let mut c = Channel::new(1, Some(finished.output()));
        c.append(b"hello").unwrap();
        c.index.state.eof = true;
        c.flush().unwrap();
        finished.manifest.streams.insert(1, c.index.clone());
        finalize(&mut finished, json!(["confirmed", "group"]), 1000);
        drop(finished);
        let expected = DISK_QUOTA - RESERVATION + 5;
        assert_eq!(
            ns.account(300).unwrap().counts(),
            (MAX_ACTIVE, MAX_ACTIVE - 1, expected)
        );
        // One byte retained still prevents a new full reservation.
        assert_eq!(
            create(&ns, 300).err().unwrap().to_string(),
            "quota_exceeded"
        );

        let mut finished = ns.retained(&id).unwrap();
        c.index.state.deliver(0, 5).unwrap();
        c.index.state.acknowledge(4).unwrap();
        c.index.state.earliest = 4;
        finished.manifest.streams.insert(1, c.index.clone());
        finished.publish().unwrap();
        drop(finished);
        assert_eq!(ns.account(300).unwrap().logical, expected);

        let mut finished = ns.retained(&id).unwrap();
        c.index.state.acknowledge(5).unwrap();
        let mut planned = c.index.clone();
        planned.state.earliest = 5;
        planned.segments.clear();
        finished.manifest.streams.insert(1, planned);
        finished.publish().unwrap();
        // Simulate death between ACK publication and deletion: the actual file
        // remains charged even though no current manifest descriptor names it.
        drop(finished);
        assert_eq!(ns.account(300).unwrap().logical, expected);
        assert!(create(&ns, 300).is_err());
        c.trim(5).unwrap();
        assert_eq!(ns.account(300).unwrap().logical, DISK_QUOTA - RESERVATION);
        live.push(create(&ns, 300).unwrap());
        assert_eq!(
            ns.account(300).unwrap().counts(),
            (MAX_ACTIVE + 1, MAX_ACTIVE, DISK_QUOTA)
        );
    }

    #[test]
    fn physical_charge_includes_allocated_segments_and_publication_files() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut session = create(&ns, 100).unwrap();
        let mut c = Channel::new(1, Some(session.output()));
        c.append(&[0x5a; 8193]).unwrap();
        c.flush().unwrap();
        session.manifest.streams.insert(1, c.index.clone());
        finalize(&mut session, json!(["confirmed", "group"]), 1000);
        let manifest_path = session.dir.join("manifest.json");
        let temporary_path = session
            .dir
            .join(format!(".manifest.tmp-{}", hex_string(&random::<16>())));
        let mut temporary = disk::record(&temporary_path, true, true).unwrap();
        temporary.write_all(&[0x3a; 4097]).unwrap();
        temporary.sync_all().unwrap();
        let temporary_bytes = FileExt::allocated_size(&temporary).unwrap().max(4097);
        drop(temporary);
        let unit = disk::volume(&ns.root).unwrap().allocation_granularity();
        let live_charge = ns.account(300).unwrap();
        assert_eq!(
            live_charge.physical,
            RESERVATION + physical_overhead(unit).unwrap()
        );
        drop(session);
        let segment = disk::record(&c.file(0), false, false).unwrap();
        let manifest = disk::record(&manifest_path, false, false).unwrap();
        let measured = FileExt::allocated_size(&segment).unwrap()
            + FileExt::allocated_size(&manifest).unwrap();
        drop(segment);
        drop(manifest);
        let terminal = ns.account(300).unwrap();
        assert_eq!(terminal.active, 0);
        assert_eq!(terminal.logical, 8193);
        assert!(terminal.physical >= measured + temporary_bytes);
        assert!(terminal.physical > terminal.logical);
        assert!(terminal.physical < live_charge.physical);
        disk::remove_file(&temporary_path).unwrap();
        let reclaimed = ns.account(300).unwrap();
        assert_eq!(reclaimed.logical, terminal.logical);
        assert_eq!(
            terminal.physical - reclaimed.physical,
            temporary_bytes + unit
        );
    }

    #[test]
    fn expiry_reclaims_only_unlocked_records_with_confirmed_cleanup() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut expired = create(&ns, 100).unwrap();
        let expired_id = expired.manifest.session_id.clone();
        finalize(&mut expired, json!(["confirmed", "group"]), 1000);
        drop(expired);
        let mut held = create(&ns, 100).unwrap();
        let held_id = held.manifest.session_id.clone();
        finalize(&mut held, json!(["confirmed", "group"]), 1000);
        let mut uncertain = create(&ns, 100).unwrap();
        let uncertain_id = uncertain.manifest.session_id.clone();
        let uncertain_inc = uncertain.manifest.incarnation.clone();
        finalize(
            &mut uncertain,
            json!(["unconfirmed", "cleanup_timeout", {}]),
            1000,
        );
        drop(uncertain);
        let mut running = create(&ns, 100).unwrap();
        let running_id = running.manifest.session_id.clone();
        running.manifest.phase = "running".into();
        running.publish().unwrap();
        drop(running);

        // Backward wall time must not be treated as expiry.
        assert_eq!(ns.account(150).unwrap().records, 4);
        assert!(ns.forget(&uncertain_id, &uncertain_inc).is_err());
        let fresh = create(&ns, 1000).unwrap();
        assert!(!ns.session(&expired_id).unwrap().exists());
        assert!(ns.session(&held_id).unwrap().exists());
        assert!(ns.session(&uncertain_id).unwrap().exists());
        assert_eq!(ns.inspect(&running_id).unwrap().1, "lost");
        drop(held);
        drop(fresh);
        assert_eq!(ns.account(1001).unwrap().records, 3);
        assert!(!ns.session(&held_id).unwrap().exists());
        assert!(ns.session(&uncertain_id).unwrap().exists());
    }

    #[test]
    fn maintenance_reports_and_reclaims_only_verified_expired_records() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut expired = create(&ns, 100).unwrap();
        let expired_id = expired.manifest.session_id.clone();
        finalize(&mut expired, json!(["confirmed", "group"]), 300);
        drop(expired);
        let mut held = create(&ns, 100).unwrap();
        let held_id = held.manifest.session_id.clone();
        finalize(&mut held, json!(["confirmed", "group"]), 300);
        let invalid_path = ns.root.join("sessions").join("unverifiable-name");
        private_dir(&invalid_path, true).unwrap();
        let deadline = || Instant::now() + std::time::Duration::from_secs(10);
        let report = ns.maintenance(300, deadline(), true).unwrap();
        assert_eq!(report["expired_records"], 1);
        assert_eq!(report["reclaimed_records"], 0);
        assert_eq!(report["locked_records"], 1);
        assert_eq!(report["quarantined_records"], 1);
        assert_eq!(report["accounting_complete"], false);
        assert!(ns.session(&expired_id).unwrap().exists());
        let report = ns.maintenance(300, deadline(), false).unwrap();
        assert_eq!(report["reclaimed_records"], 1);
        assert!(!ns.session(&expired_id).unwrap().exists());
        assert!(ns.session(&held_id).unwrap().exists());
        assert!(invalid_path.exists());
        drop(held);
        let report = ns.maintenance(301, deadline(), false).unwrap();
        assert_eq!(report["reclaimed_records"], 1);
        assert!(!ns.session(&held_id).unwrap().exists());
        assert!(invalid_path.exists());
    }

    #[test]
    fn maintenance_reclaims_only_durably_published_unreferenced_prefixes() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut session = create(&ns, 100).unwrap();
        let id = session.manifest.session_id.clone();
        let mut c = Channel::new(1, Some(session.output()));
        c.append(b"hello").unwrap();
        c.flush().unwrap();
        c.index.state.deliver(0, 5).unwrap();
        c.index.state.acknowledge(5).unwrap();
        c.index.state.earliest = 5;
        c.index.state.eof = true;
        let mut planned = c.index.clone();
        planned.segments.clear();
        session.manifest.streams.insert(1, planned);
        finalize(&mut session, json!(["confirmed", "group"]), 1000);
        // A crash after publication may leave the acknowledged file. An
        // unrelated tail is not proven reclaimable, even if unreferenced.
        let prefix = c.file(0);
        let tail = c.file(100);
        let mut extra = disk::record(&tail, true, true).unwrap();
        extra.write_all(b"evidence").unwrap();
        extra.sync_all().unwrap();
        drop(extra);
        let deadline = || Instant::now() + std::time::Duration::from_secs(10);
        assert_eq!(
            ns.maintenance(300, deadline(), false).unwrap()["ack_reclaimed_bytes"],
            0
        );
        drop(session);
        assert_eq!(
            ns.maintenance(300, deadline(), true).unwrap()["logical_charge_bytes"],
            13
        );
        assert!(prefix.exists());
        let report = ns.maintenance(300, deadline(), false).unwrap();
        assert_eq!(report["ack_reclaimed_bytes"], 5);
        assert_eq!(report["logical_charge_bytes"], 8);
        assert!(!prefix.exists() && tail.exists());
        assert_eq!(ns.load(&id).unwrap().streams[&1].state.ack, 5);
    }

    #[test]
    fn invalid_retained_allocation_and_deletion_remnants_refuse_admission() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let mut finished = create(&ns, 100).unwrap();
        let id = finished.manifest.session_id.clone();
        let inc = finished.manifest.incarnation.clone();
        let mut c = Channel::new(1, Some(finished.output()));
        c.append(b"hello").unwrap();
        c.flush().unwrap();
        finished.manifest.streams.insert(1, c.index.clone());
        finalize(&mut finished, json!(["confirmed", "group"]), 1000);
        drop(finished);
        fs::remove_file(c.file(0)).unwrap();
        assert!(create(&ns, 300).is_err());
        assert!(ns.session(&id).unwrap().exists());
        // An explicit, identity-checked forget is still allowed for confirmed
        // cleanup. It does not assert that missing output was intact.
        ns.forget(&id, &inc).unwrap();
        let remnant = ns.root.join(".deleting").join(hex_string(&random::<16>()));
        private_dir(&remnant, false).unwrap();
        assert!(create(&ns, 300).is_err());
        assert!(remnant.exists());
    }

    #[test]
    fn malformed_snapshot_is_not_valid_recovery_evidence() {
        let root = TestRoot::new();
        let ns = Namespace::open(&root.0).unwrap();
        let s = create(&ns, 100).unwrap();
        let id = s.manifest.session_id.clone();
        let mut m = s.manifest.clone();
        m.snapshot = json!("not a snapshot");
        assert!(m.validate(&id, &ns.id).is_err());
        m.phase = "finalized".into();
        m.snapshot = json!({"final":"not a result"});
        assert!(m.validate(&id, &ns.id).is_err());
        m.snapshot = json!({"final":{"id":id,"incarnation":hex_string(&random::<16>())}});
        assert!(m.validate(&id, &ns.id).is_err());
    }

    #[test]
    fn memory_replay() {
        let mut c = Channel::new(1, None);
        c.append(b"abc\0def").unwrap();
        assert_eq!(c.read(2, 3).unwrap(), b"c\0d");
        c.trim(3).unwrap();
        assert!(c.read(0, 1).is_err());
        assert_eq!(c.read(3, 99).unwrap(), b"\0def");
        c.trim(7).unwrap();
        assert_eq!(c.memory.capacity(), 0);
        c.append(&vec![b'x'; 1024 * 1024]).unwrap();
        let original = c.memory.capacity();
        c.trim(7 + 1024 * 1024 - 16).unwrap();
        assert_eq!(c.read(7 + 1024 * 1024 - 16, 16).unwrap(), [b'x'; 16]);
        assert_eq!(c.physical(), 16);
        assert!(c.memory.capacity() < original);
        c.trim(7 + 1024 * 1024).unwrap();
        assert_eq!(c.memory.capacity(), 0);
    }
    #[test]
    fn native_manifest_lock_and_final() {
        let p = std::env::temp_dir().join(format!("sub-test-{}", hex_string(&random::<16>())));
        let ns = Namespace::open(&p).unwrap();
        let id = hex_string(&random::<16>());
        let inc = hex_string(&random::<16>());
        let mut s = ns
            .create(
                &id,
                inc.clone(),
                hex_string(&random::<32>()),
                "private".into(),
                0,
                None,
            )
            .unwrap();
        assert_eq!(ns.inspect(&id).unwrap().1, "unreachable");
        assert!(ns.forget(&id, &inc).is_err());
        let mut channel = Channel::new(1, Some(s.output()));
        channel.append(b"hello").unwrap();
        channel.index.state.eof = true;
        channel.flush().unwrap();
        let summary = json!({"stdout":channel.index.state.value()});
        s.manifest.phase = "finalized".into();
        s.manifest.snapshot = json!({"streams":summary,"retained_bytes":5,"final":{"id":s.manifest.session_id,"incarnation":s.manifest.incarnation,"root_exit":["code",0],"cleanup":["confirmed","group"],"stream_summaries":summary}});
        s.manifest.streams.insert(1, channel.index.clone());
        s.publish().unwrap();
        let final_result = s.manifest.snapshot["final"].clone();
        drop(s);
        let mut s = ns.retained(&id).unwrap();
        let mut channel = Channel::retained(1, s.output(), s.manifest.streams[&1].clone());
        assert_eq!(channel.read(0, 5).unwrap(), b"hello");
        channel.index.state.deliver(0, 5).unwrap();
        channel.index.state.acknowledge(5).unwrap();
        // Publish the ACK and updated retained index before removing the data.
        let mut planned = channel.index.clone();
        planned.state.earliest = 5;
        planned.segments.clear();
        s.manifest.streams.insert(1, planned);
        s.publish().unwrap();
        channel.trim(5).unwrap();
        drop(s);
        let (m, outcome) = ns.inspect(&id).unwrap();
        assert_eq!(outcome, "finished");
        assert_eq!(m.snapshot["streams"]["stdout"]["ack"], "0");
        assert_eq!(m.observation()["streams"]["stdout"]["ack"], "5");
        assert_eq!(m.observation()["streams"]["stdout"]["earliest"], "5");
        assert_eq!(m.observation()["retained_bytes"], 0);
        assert_eq!(m.observation()["final"], final_result);
        ns.forget(&id, &inc).unwrap();
        fs::remove_dir_all(p).unwrap();
    }
}
