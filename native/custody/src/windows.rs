//! One private, kill-on-close Job per launch. Root exit leaves descendants alone
//! until the owner terminates the Job or drops the last handle.
use std::{
    fs::File,
    io,
    os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle},
    process::ExitStatus,
    ptr::{null, null_mut},
    sync::Arc,
};
use sub_core::lifecycle::Population;
use tokio::sync::Notify;
use windows_spawn::{Child, Command, CreationFlags, Job, SpawnOptions};
use windows_sys::Win32::System::{
    JobObjects::{
        JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
        QueryInformationJobObject,
    },
    Threading::*,
};

struct Watch {
    wait: PTP_WAIT,
    ready: Arc<Notify>,
}
impl Watch {
    fn new() -> io::Result<Self> {
        let ready = Arc::new(Notify::new());
        // SAFETY: Watch retains a strong reference through disarm and drain.
        // The callback borrows the shared Notify and never takes ownership.
        let wait = unsafe {
            CreateThreadpoolWait(Some(exited), Arc::as_ptr(&ready).cast_mut().cast(), null())
        };
        if wait == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { wait, ready })
    }
}
impl Drop for Watch {
    fn drop(&mut self) {
        // SAFETY: disarm then drain callbacks before releasing context or process.
        unsafe {
            SetThreadpoolWait(self.wait, null_mut(), null());
            WaitForThreadpoolWaitCallbacks(self.wait, 1);
            CloseThreadpoolWait(self.wait);
        }
    }
}
unsafe extern "system" fn exited(
    _: PTP_CALLBACK_INSTANCE,
    ctx: *mut std::ffi::c_void,
    _: PTP_WAIT,
    _: u32,
) {
    // SAFETY: Watch owns this allocation until all callbacks have returned.
    unsafe { &*ctx.cast::<Notify>() }.notify_one();
}

/// A process-only wait prepared before creating a standalone product helper.
/// It owns no workload Job and grants no workload custody. Registration after
/// creation is infallible and the returned exact Child is committed first.
pub struct PreparedWait {
    watch: Watch,
}
pub struct ChildWait {
    watch: Watch,
    process: Child,
}
impl PreparedWait {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            watch: Watch::new()?,
        })
    }
    pub fn own(self, process: Child) -> ChildWait {
        let child = ChildWait {
            watch: self.watch,
            process,
        };
        // SAFETY: both the preallocated callback context and exact returned
        // process handle are now owned by child through disarm/drain/wait.
        unsafe {
            SetThreadpoolWait(
                child.watch.wait,
                child.process.as_handle().as_raw_handle(),
                null(),
            )
        }
        child
    }
}
impl ChildWait {
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.process.try_wait()? {
            return Ok(status);
        }
        self.watch.ready.notified().await;
        self.process.wait()
    }
}

pub struct Root {
    // Field order drains callbacks before the process handle can close.
    watch: Watch,
    process: Child,
    job: Job,
}

/// Prepared creation attributes keep Job and wait ownership beside the
/// child bindings. Additional platform attributes belong in this transaction.
pub struct Prepared {
    command: Command,
    flags: CreationFlags,
    watch: Watch,
    job: Job,
}
impl Prepared {
    pub fn new(
        mut command: Command,
        [input, output, error]: [File; 3],
        bootstrap: Option<crate::bootstrap::BootstrapReader>,
    ) -> io::Result<Self> {
        if let Some(reader) = bootstrap {
            command.env_handle(crate::bootstrap::HANDLE_ENV, &reader.0)?;
        }
        command.stdin(input).stdout(output).stderr(error);
        let watch = Watch::new()?;
        let job = Job::create()?;
        job.set_kill_on_close(true)?;
        Ok(Self {
            command,
            flags: CreationFlags::DETACHED_PROCESS,
            watch,
            job,
        })
    }
    pub fn launch(mut self) -> io::Result<Root> {
        let process = self.command.spawn_with(
            SpawnOptions::new()
                .creation_flags(self.flags)
                .job(&self.job),
        )?;
        // SAFETY: the prebuilt wait context and exact process remain owned
        // through registration and subsequent Root teardown, including errors.
        unsafe { SetThreadpoolWait(self.watch.wait, process.as_handle().as_raw_handle(), null()) }
        Ok(Root {
            watch: self.watch,
            process,
            job: self.job,
        })
    }
}

impl Root {
    pub fn pid(&self) -> io::Result<u32> {
        // SAFETY: the owned process handle stays live during the query.
        let pid = unsafe { GetProcessId(self.process.as_handle().as_raw_handle()) };
        if pid == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(pid)
        }
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.process.try_wait()
    }

    /// Dropping a pending wait leaves the registration armed. Repeated waits return the same status.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.try_wait()? {
            return Ok(status);
        }
        self.watch.ready.notified().await;
        // Only a signalled process can trigger this one-shot callback.
        self.process.wait()
    }

    pub fn population(&self) -> io::Result<Population> {
        let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: the Job is live and the output size and type match the information class.
        if unsafe {
            QueryInformationJobObject(
                self.job().as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&raw mut info).cast(),
                std::mem::size_of_val(&info) as u32,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(if info.ActiveProcesses == 0 {
            Population::Empty
        } else {
            Population::Populated
        })
    }

    // Pipe-mode Jobs have no general cooperative containment signal.
    pub fn grace_signal(&self, _stage: &str) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Request termination of the whole Job. Success does not establish emptiness.
    pub fn terminate(&self) -> io::Result<()> {
        self.job.terminate(1)
    }

    pub fn job(&self) -> BorrowedHandle<'_> {
        self.job.as_handle()
    }
}

impl AsHandle for Root {
    fn as_handle(&self) -> BorrowedHandle<'_> {
        self.process.as_handle()
    }
}

fn vm_handle(pid: u32) -> io::Result<OwnedHandle> {
    if pid == 0 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // SAFETY: transfer a successful, non-inheritable handle exactly once.
    unsafe {
        let h = OpenProcess(
            PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
            0,
            pid,
        );
        if h.is_null() {
            Err(io::Error::last_os_error())
        } else {
            Ok(OwnedHandle::from_raw_handle(h))
        }
    }
}
fn identity(handle: &OwnedHandle) -> io::Result<String> {
    use windows_sys::Win32::Foundation::FILETIME;
    let [mut created, mut exited, mut kernel, mut user] = [FILETIME::default(); 4];
    // SAFETY: all four outputs are writable, and the handle remains live.
    if unsafe {
        GetProcessTimes(
            handle.as_raw_handle(),
            &mut created,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(((u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime)).to_string())
}
fn vm_dead(handle: &OwnedHandle) -> io::Result<bool> {
    use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
    // SAFETY: the pinned handle is valid for the entire nonblocking wait.
    match unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) } {
        WAIT_OBJECT_0 => Ok(true),
        WAIT_TIMEOUT => Ok(false),
        _ => Err(io::Error::last_os_error()),
    }
}
pub fn vm_identity(pid: u32) -> io::Result<String> {
    let handle = vm_handle(pid)?;
    if vm_dead(&handle)? {
        return Err(io::ErrorKind::NotFound.into());
    }
    identity(&handle)
}
#[cfg(feature = "direct-watch")]
mod watch {
    use super::*;
    pub fn vm_watch_available() -> bool {
        vm_handle(std::process::id()).is_ok()
    }

    pub struct VmWatch {
        watch: Watch,
        handle: OwnedHandle,
    }
    impl VmWatch {
        pub fn open(pid: u32, expected: &str) -> io::Result<Self> {
            let handle = vm_handle(pid)?;
            let watch = Watch::new()?;
            let this = Self { watch, handle };
            if identity(&this.handle)? != expected || this.dead()? {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            // SAFETY: field order drains the registration before closing its handle.
            unsafe { SetThreadpoolWait(this.watch.wait, this.handle.as_raw_handle(), null()) };
            Ok(this)
        }
        pub fn dead(&self) -> io::Result<bool> {
            vm_dead(&self.handle)
        }
        pub async fn wait(&self) -> io::Result<()> {
            if !self.dead()? {
                self.watch.ready.notified().await;
            }
            Ok(())
        }
    }
}
#[cfg(feature = "direct-watch")]
pub use watch::*;

/// Stop and wait the exact auxiliary bridge process selected by its original
/// creation identity. This does not discover, signal, or release a Root scope.
pub async fn stop_bridge_process(pid: u32, expected: &str) -> io::Result<()> {
    let handle = unsafe {
        let raw = OpenProcess(
            PROCESS_SYNCHRONIZE
                | PROCESS_QUERY_LIMITED_INFORMATION
                | windows_sys::Win32::System::Threading::PROCESS_TERMINATE,
            0,
            pid,
        );
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        OwnedHandle::from_raw_handle(raw)
    };
    if identity(&handle)? != expected {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let watch = Watch::new()?;
    unsafe {
        SetThreadpoolWait(watch.wait, handle.as_raw_handle(), null());
    }
    if !vm_dead(&handle)? {
        // The original handle, not a later PID lookup, selects this auxiliary.
        if unsafe {
            windows_sys::Win32::System::Threading::TerminateProcess(handle.as_raw_handle(), 1)
        } == 0
            && !vm_dead(&handle)?
        {
            return Err(io::Error::last_os_error());
        }
    }
    if !vm_dead(&handle)? {
        watch.ready.notified().await;
    }
    if !vm_dead(&handle)? {
        return Err(io::ErrorKind::Other.into());
    }
    Ok(())
}
