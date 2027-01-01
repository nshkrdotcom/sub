use super::{denied, invalid};
use rustix::process;
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io,
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        process::CommandExt,
    },
    path::Path,
    process::{Child, Command, Stdio},
};

pub(super) fn principal() -> io::Result<String> {
    Ok(process::geteuid().as_raw().to_string())
}

pub(super) fn open_file(
    path: &Path,
    create: bool,
    exclusive: bool,
    write: bool,
) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(write)
        .create(create && !exclusive)
        .create_new(exclusive)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}
fn private_metadata(m: &fs::Metadata, directory: bool) -> io::Result<()> {
    let mode = if directory { 0o700 } else { 0o600 };
    let regular = if directory {
        m.is_dir()
    } else {
        m.is_file() && m.nlink() == 1
    };
    if m.uid() != process::geteuid().as_raw() || m.mode() & 0o7777 != mode || !regular {
        return Err(denied("namespace metadata is not private and regular"));
    }
    Ok(())
}
pub(super) fn check_file(file: &File, directory: bool) -> io::Result<()> {
    private_metadata(&file.metadata()?, directory)
}
pub(super) fn check_directory(path: &Path) -> io::Result<()> {
    private_metadata(&fs::symlink_metadata(path)?, true)
}
pub(super) fn check_namespace(path: &Path) -> io::Result<()> {
    check_directory(path)?;
    // Reject mutable parents owned by other users. A root/current-user sticky
    // directory (e.g. /tmp) is allowed; it cannot rename our private child.
    for parent in path.ancestors().skip(1) {
        let m = fs::symlink_metadata(parent)?;
        if !m.is_dir()
            || (m.uid() != 0 && m.uid() != process::geteuid().as_raw())
            || (m.mode() & 0o022 != 0 && m.mode() & 0o1000 == 0)
        {
            return Err(denied("untrusted namespace ancestor"));
        }
    }
    if path.canonicalize()? != path {
        return Err(invalid("noncanonical namespace path"));
    }
    Ok(())
}
pub(super) fn create_directory(path: &Path) -> io::Result<()> {
    DirBuilder::new().mode(0o700).create(path)?;
    check_directory(path)
}
pub(super) fn sync_directory(path: &Path) -> io::Result<()> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?;
    check_file(&file, true)?;
    file.sync_all()
}
pub(super) fn check_owner_placement() -> io::Result<()> {
    // Refuse an invocation that is not a detached session leader. This is
    // VM-process independence, NOT a claim about systemd or PID namespaces.
    if process::getsid(None)? != process::getpid() || process::getpid().as_raw_pid() == 1 {
        return Err(denied("owner is not a detached session leader"));
    }
    Ok(())
}
pub(super) fn child_pid(child: &Child) -> io::Result<u32> {
    Ok(child.id())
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
        .stdin(Stdio::from(reader))
        .stdout(Stdio::from(notify))
        .stderr(Stdio::null());
    // SAFETY: no allocation/locks between fork and exec. Mark all unrelated
    // FDs close-on-exec, including inherited non-CLOEXEC descriptors. Leave
    // std's exec-error pipe open until exec itself. Fail closed on old kernels.
    unsafe {
        command.pre_exec(|| {
            process::setsid()?;
            process::set_parent_process_death_signal(None)?;
            if libc::syscall(
                libc::SYS_close_range,
                3u32,
                u32::MAX,
                libc::CLOSE_RANGE_CLOEXEC,
            ) != 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    command.spawn()
}

pub(super) fn endpoint(dir: &Path, _commitment: &str) -> io::Result<String> {
    let path = dir.join("socket");
    let text = path.to_str().ok_or_else(|| invalid("non-UTF8 endpoint"))?;
    if text.len() >= 108 {
        return Err(invalid("local socket path too long"));
    }
    Ok(text.into())
}
pub(super) fn check_socket(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::FileTypeExt;
    let m = fs::symlink_metadata(path)?;
    if !m.file_type().is_socket()
        || m.uid() != process::geteuid().as_raw()
        || m.mode() & 0o7777 != 0o600
    {
        return Err(denied("invalid rendezvous socket"));
    }
    Ok(())
}
pub(super) fn bootstrap_reader() -> io::Result<File> {
    use std::os::fd::FromRawFd;
    // SAFETY: this internal command is the only reader of inherited stdin;
    // transfer it once, close on completion, never use std::stdin afterwards.
    Ok(unsafe { File::from_raw_fd(0) })
}

pub(super) fn retire_stale_endpoint(dir: &Path) -> io::Result<()> {
    for name in ["socket", "data"] {
        let path = dir.join(name);
        match check_socket(&path) {
            Ok(()) => fs::remove_file(path)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
