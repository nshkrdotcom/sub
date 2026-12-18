use std::{
    env,
    fs::File,
    io,
    mem::{size_of, size_of_val},
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    ptr::{null, null_mut},
};
use tokio::sync::Notify;
use windows_sys::Win32::{
    Foundation::*,
    System::{JobObjects::*, Threading::*},
};

fn check(ok: i32) -> io::Result<()> {
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

struct Attributes(Vec<usize>);
impl Drop for Attributes {
    fn drop(&mut self) {
        // SAFETY: only constructed after initialization. The backing allocation is stable.
        unsafe { DeleteProcThreadAttributeList(self.0.as_mut_ptr().cast()) }
    }
}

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

pub(super) struct Root {
    watch: Watch,
    process: OwnedHandle,
    job: OwnedHandle,
}
impl Root {
    pub(super) fn launch(mode: &str, stdio: [File; 3]) -> io::Result<Self> {
        // Only the fixture itself and a fixed token. No shell or general argument encoder.
        assert!(mode.bytes().all(|b| b.is_ascii_lowercase()));
        let exe: Vec<_> = env::current_exe()?
            .as_os_str()
            .encode_wide()
            .chain([0])
            .collect();
        let mut cmd = vec![b'"' as u16];
        cmd.extend_from_slice(&exe[..exe.len() - 1]);
        cmd.extend(format!("\" {mode}\0").encode_utf16());
        let ready = Box::new(Notify::new());
        // SAFETY: stable context, single registration, drained by Watch before handle close.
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
        // SAFETY: all structures and arrays are live through creation. Only the three
        // child pipe ends are inheritable in this single-launcher process. Job and
        // process handles have one owner each. Errors before spawn release all state.
        unsafe {
            let raw = CreateJobObjectW(null(), null());
            if raw.is_null() {
                return Err(io::Error::last_os_error());
            }
            let job = OwnedHandle::from_raw_handle(raw);
            let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            check(SetInformationJobObject(
                raw,
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            ))?;
            let handles = stdio.each_ref().map(AsRawHandle::as_raw_handle);
            for h in handles {
                check(SetHandleInformation(
                    h,
                    HANDLE_FLAG_INHERIT,
                    HANDLE_FLAG_INHERIT,
                ))?;
            }
            let jobs = [raw];
            let mut size = 0;
            InitializeProcThreadAttributeList(null_mut(), 2, 0, &mut size);
            if size == 0 {
                return Err(io::Error::last_os_error());
            }
            let mut memory = vec![0usize; size.div_ceil(size_of::<usize>())];
            let list = memory.as_mut_ptr().cast();
            check(InitializeProcThreadAttributeList(list, 2, 0, &mut size))?;
            let _attributes = Attributes(memory);
            for (key, values) in [
                (PROC_THREAD_ATTRIBUTE_HANDLE_LIST, &handles[..]),
                (PROC_THREAD_ATTRIBUTE_JOB_LIST, &jobs[..]),
            ] {
                check(UpdateProcThreadAttribute(
                    list,
                    0,
                    key as usize,
                    values.as_ptr().cast(),
                    size_of_val(values),
                    null_mut(),
                    null(),
                ))?;
            }
            let startup = STARTUPINFOEXW {
                lpAttributeList: list,
                StartupInfo: STARTUPINFOW {
                    cb: size_of::<STARTUPINFOEXW>() as u32,
                    dwFlags: STARTF_USESTDHANDLES,
                    hStdInput: handles[0],
                    hStdOutput: handles[1],
                    hStdError: handles[2],
                    ..Default::default()
                },
            };
            let mut pi = PROCESS_INFORMATION::default();
            check(CreateProcessW(
                exe.as_ptr(),
                cmd.as_mut_ptr(),
                null(),
                null(),
                1,
                EXTENDED_STARTUPINFO_PRESENT,
                null(),
                null(),
                &startup.StartupInfo,
                &mut pi,
            ))?;
            drop(OwnedHandle::from_raw_handle(pi.hThread));
            let process = OwnedHandle::from_raw_handle(pi.hProcess);
            SetThreadpoolWait(wait, pi.hProcess, null());
            let root = Self {
                watch,
                process,
                job,
            };
            let mut member = 0;
            check(IsProcessInJob(pi.hProcess, raw, &mut member))?;
            assert_ne!(member, 0);
            Ok(root)
        }
    }
    pub(super) async fn success(&mut self) -> io::Result<bool> {
        self.watch.ready.notified().await;
        let mut code = 0;
        // SAFETY: the root process was signalled and is still owned.
        check(unsafe { GetExitCodeProcess(self.process.as_raw_handle(), &mut code) })?;
        Ok(code == 0)
    }
    pub(super) fn terminate(&self) -> io::Result<()> {
        // SAFETY: this private job covers only the fixture tree.
        check(unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) })
    }
}
pub(super) fn inherit(file: &File) -> io::Result<()> {
    // SAFETY: the test keeps this extra pipe alive across launch.
    check(unsafe {
        SetHandleInformation(
            file.as_raw_handle(),
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAG_INHERIT,
        )
    })
}

pub(super) fn observe(pid: u32) -> io::Result<OwnedHandle> {
    // SAFETY: retain wait-only handles before the owner is killed, never signal by PID.
    unsafe {
        let h = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
        if h.is_null() {
            return Err(io::Error::last_os_error());
        }
        let h = OwnedHandle::from_raw_handle(h);
        assert_eq!(WaitForSingleObject(h.as_raw_handle(), 0), WAIT_TIMEOUT);
        Ok(h)
    }
}
pub(super) fn verify_death(handles: [OwnedHandle; 2]) -> io::Result<()> {
    let raw = handles.each_ref().map(AsRawHandle::as_raw_handle);
    // SAFETY: this independent witness owns both handles for the entire finite wait.
    assert_eq!(
        unsafe { WaitForMultipleObjects(2, raw.as_ptr(), 1, 3000) },
        WAIT_OBJECT_0
    );
    println!("abrupt launcher death closed the Job and both processes exited");
    Ok(())
}
