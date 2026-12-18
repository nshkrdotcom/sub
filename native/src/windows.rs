//! One private, kill-on-close Job per launch. Root exit leaves descendants alone
//! until the owner terminates the Job or drops the last handle.
use crate::lifecycle::Population;
use std::{
    fs::File,
    io,
    os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle},
    process::ExitStatus,
    ptr::{null, null_mut},
};
use tokio::sync::Notify;
use windows_spawn::{AsPseudoConsole, Child, Command, Job, SpawnOptions};
use windows_sys::Win32::System::{
    JobObjects::{
        JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
        QueryInformationJobObject,
    },
    Threading::*,
};

struct Watch {
    wait: PTP_WAIT,
    ready: Box<Notify>,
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

pub struct Root {
    // Field order drains callbacks before the process handle can close.
    watch: Watch,
    process: Child,
    job: Job,
}

impl Root {
    /// Consume the command so its copies of the child ends close on return.
    pub fn pipes(mut command: Command, [input, output, error]: [File; 3]) -> io::Result<Self> {
        command.stdin(input).stdout(output).stderr(error);
        Self::spawn(command, SpawnOptions::new())
    }

    /// The caller owns the console, including output drain and close.
    pub fn terminal(command: Command, console: &impl AsPseudoConsole) -> io::Result<Self> {
        Self::spawn(command, SpawnOptions::new().pseudoconsole(console))
    }

    fn spawn(mut command: Command, options: SpawnOptions<'_>) -> io::Result<Self> {
        let ready = Box::new(Notify::new());
        // SAFETY: stable callback context until Watch disarms and drains the wait.
        let wait = unsafe {
            CreateThreadpoolWait(
                Some(exited),
                std::ptr::from_ref(&*ready).cast_mut().cast(),
                null(),
            )
        };
        if wait == 0 {
            return Err(io::Error::last_os_error());
        }
        let watch = Watch { wait, ready };
        let job = Job::create()?;
        job.set_kill_on_close(true)?;
        let process = command.spawn_with(options.job(&job))?;
        // SAFETY: process outlives the single registration, including on early drop.
        unsafe { SetThreadpoolWait(wait, process.as_handle().as_raw_handle(), null()) }
        Ok(Self {
            watch,
            process,
            job,
        })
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

    pub(crate) fn population(&self) -> io::Result<Population> {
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
