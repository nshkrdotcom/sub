//! Win32 creation-time job containment and explicit inherited handle lists.
use super::*;
use std::{
    ffi::c_void,
    fs::File,
    mem::{size_of, zeroed},
    os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    process::Command,
    ptr::{null, null_mut},
};
use windows_sys::Win32::{
    Foundation::*,
    Security::*,
    Storage::FileSystem::*,
    System::{Console::*, JobObjects::*, Pipes::*, ProcessStatus::*, Threading::*},
};
fn win(n: i32) -> io::Result<()> {
    if n == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}
fn owned(h: HANDLE) -> io::Result<OwnedHandle> {
    if h.is_null() || h == INVALID_HANDLE_VALUE {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: successful Win32 creation transfers ownership of a unique handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(h) })
    }
}
fn raw(h: &OwnedHandle) -> HANDLE {
    h.as_raw_handle()
}
fn pipe() -> io::Result<(OwnedHandle, OwnedHandle)> {
    let (mut r, mut w) = (null_mut(), null_mut());
    let a = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: null_mut(),
        bInheritHandle: 0,
    };
    win(unsafe { CreatePipe(&mut r, &mut w, &a, 0) })?;
    Ok((owned(r)?, owned(w)?))
}
fn inheritable(h: &OwnedHandle) -> io::Result<()> {
    win(unsafe { SetHandleInformation(raw(h), HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) })
}
fn nul(read: bool) -> io::Result<OwnedHandle> {
    let n = wide("NUL");
    owned(unsafe {
        CreateFileW(
            n.as_ptr(),
            if read { GENERIC_READ } else { GENERIC_WRITE },
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            null(),
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    })
}
struct Attributes {
    storage: Vec<usize>,
    list: LPPROC_THREAD_ATTRIBUTE_LIST,
}
impl Attributes {
    fn new(n: u32) -> io::Result<Self> {
        let mut bytes = 0;
        unsafe { InitializeProcThreadAttributeList(null_mut(), n, 0, &mut bytes) };
        if bytes == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut storage = vec![0usize; bytes.div_ceil(size_of::<usize>())];
        let list = storage.as_mut_ptr().cast();
        win(unsafe { InitializeProcThreadAttributeList(list, n, 0, &mut bytes) })?;
        Ok(Self { storage, list })
    }
    fn set(&mut self, attr: usize, p: *const c_void, len: usize) -> io::Result<()> {
        win(unsafe {
            UpdateProcThreadAttribute(self.list, 0, attr, p, len, null_mut(), null_mut())
        })
    }
}
impl Drop for Attributes {
    fn drop(&mut self) {
        let _ = &self.storage;
        unsafe { DeleteProcThreadAttributeList(self.list) }
    }
}
struct Console(HPCON, Option<OwnedHandle>);
// SAFETY: HPCON is owned by one process object; resize and close are serialized by reactor.
unsafe impl Send for Console {}
impl Drop for Console {
    fn drop(&mut self) {
        // The initializer is in its own kill-on-close job. Release it before
        // closing the pseudoconsole, even if the workload never attached.
        drop(self.1.take());
        let h = self.0 as usize;
        std::thread::spawn(move || unsafe { ClosePseudoConsole(h as HPCON) });
    }
}
fn quote(s: &str) -> String {
    if !s.is_empty() && !s.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
        return s.into();
    }
    let mut out = String::from("\"");
    let mut n = 0;
    for c in s.chars() {
        if c == '\\' {
            n += 1;
            continue;
        }
        if c == '"' {
            out.extend(std::iter::repeat_n('\\', n * 2 + 1));
            out.push('"')
        } else {
            out.extend(std::iter::repeat_n('\\', n));
            out.push(c)
        }
        n = 0;
    }
    out.extend(std::iter::repeat_n('\\', n * 2));
    out.push('"');
    out
}
struct Watch(OwnedHandle);
impl VmWatch for Watch {
    fn dead(&self) -> io::Result<bool> {
        match unsafe { WaitForSingleObject(raw(&self.0), 0) } {
            WAIT_OBJECT_0 => Ok(true),
            WAIT_TIMEOUT => Ok(false),
            _ => Err(io::Error::last_os_error()),
        }
    }
}
fn process_identity(handle: HANDLE) -> io::Result<String> {
    let (mut created, mut exit, mut kernel, mut user) = (
        unsafe { zeroed::<FILETIME>() },
        unsafe { zeroed::<FILETIME>() },
        unsafe { zeroed::<FILETIME>() },
        unsafe { zeroed::<FILETIME>() },
    );
    win(unsafe { GetProcessTimes(handle, &mut created, &mut exit, &mut kernel, &mut user) })?;
    Ok(((u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime)).to_string())
}
pub fn boot_identity() -> io::Result<String> {
    use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};
    // ProcessTelemetryIdInformation (64) includes the OS boot sequence in
    // PROCESS_TELEMETRY_ID_INFORMATION_TYPE. Resolve the NT entry point at
    // runtime and validate the returned header before reading BootId. The
    // BCD boot entry GUID is not a per-boot identity.
    type Query = unsafe extern "system" fn(HANDLE, u32, *mut c_void, u32, *mut u32) -> i32;
    let module = unsafe { GetModuleHandleW(wide("ntdll.dll").as_ptr()) };
    if module.is_null() {
        return Err(io::Error::last_os_error());
    }
    let function = unsafe { GetProcAddress(module, c"NtQueryInformationProcess".as_ptr().cast()) }
        .ok_or_else(unsupported)?;
    // SAFETY: the resolved export has the documented NT query signature.
    let query: Query = unsafe { std::mem::transmute(function) };
    // The structure has variable trailing strings. Use an aligned bounded
    // buffer and never expose its contents (including command-line text).
    let mut buffer = vec![0u64; 32 * 1024];
    let mut returned = 0u32;
    let status = unsafe {
        query(
            GetCurrentProcess(),
            64,
            buffer.as_mut_ptr().cast(),
            (buffer.len() * size_of::<u64>()) as u32,
            &mut returned,
        )
    };
    let header = buffer[0] as u32;
    let pid = (buffer[0] >> 32) as u32;
    if status < 0 || header < 64 || returned < header || pid != std::process::id() {
        return Err(io::Error::other("boot identity unavailable"));
    }
    // BootId is the ULONG at byte offset 60, on the supported little-endian ABI.
    Ok(format!("windows:{}", (buffer[7] >> 32) as u32))
}
pub fn identity(pid: u32) -> io::Result<String> {
    let h = owned(unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) })?;
    process_identity(raw(&h))
}
pub fn watch(pid: u32) -> io::Result<Box<dyn VmWatch>> {
    Ok(Box::new(Watch(owned(unsafe {
        OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, 0, pid)
    })?)))
}
pub fn watch_identity(pid: u32, expected: &str) -> io::Result<Box<dyn VmWatch>> {
    let h = owned(unsafe { OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) })?;
    if process_identity(raw(&h))? != expected {
        return Err(io::Error::other("VM creation time mismatch"));
    }
    let w = Watch(h);
    if w.dead()? {
        return Err(io::Error::other("VM has exited"));
    }
    Ok(Box::new(w))
}
pub fn detach(c: &mut Command) {
    c.creation_flags(CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS);
}
fn configured_credentials() -> Vec<Value> {
    std::env::var("SUB_WINDOWS_CREDENTIAL_POLICY")
        .ok()
        .filter(|s| s.len() <= 16_384)
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}
fn credential_token(request: &Value, policy: &[Value]) -> io::Result<OwnedHandle> {
    if !policy.contains(request) {
        return Err(unsupported());
    }
    let pid = request["pid"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .filter(|n| *n != 0)
        .ok_or_else(unsupported)?;
    let creation = request["creation_time"].as_str().ok_or_else(unsupported)?;
    let sid = request["sid"].as_str().ok_or_else(unsupported)?;
    let open = || {
        let process =
            owned(unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) })?;
        if process_identity(raw(&process))? != creation
            || unsafe { WaitForSingleObject(raw(&process), 0) } != WAIT_TIMEOUT
        {
            return Err(unsupported());
        }
        // The source process is pinned by its handle across the identity and
        // token checks. PID reuse cannot redirect the credential request.
        super::windows_security::primary_token(&process, sid)
    };
    open().map_err(|e| io::Error::new(io::ErrorKind::Unsupported, e))
}
pub fn capabilities() -> Value {
    let policy = configured_credentials();
    let credentials = if policy
        .iter()
        .any(|request| credential_token(request, &policy).is_ok())
    {
        vec!["current", "windows_token"]
    } else {
        vec!["current"]
    };
    json!({"platform":"windows","supported":true,"pipe_binary":true,"independent_stderr":true,"stdin_half_close":true,"terminal":"conpty","terminal_resize":true,"containment_available":["root","group","strong"],"cleanup_on_guardian_death":"kernel_job","vm_death_watch":true,"recoverable":true,"interrupt_modes":["terminal_control_byte"],"terminate_modes":[],"resource_limits":["memory_bytes","pids","cpu_seconds"],"accounting_fields":["pid","root_cpu_100ns","cpu_100ns","working_set_bytes","job_processes"],"credentials":credentials,"limitations":["headless_graceful_unsupported","outer_job_policy","windows_token_requires_pipes_and_explicit_environment","windows_token_privilege_required"]})
}
struct Process {
    pid: u32,
    root: OwnedHandle,
    job: OwnedHandle,
    actual: &'static str,
    console: Option<Console>,
    exit: Option<Value>,
}
impl ManagedChild for Process {
    fn pid(&self) -> u32 {
        self.pid
    }
    fn actual(&self) -> &'static str {
        self.actual
    }
    fn root_exit(&mut self) -> io::Result<Option<Value>> {
        if self.exit.is_some() {
            return Ok(self.exit.clone());
        }
        match unsafe { WaitForSingleObject(raw(&self.root), 0) } {
            WAIT_TIMEOUT => Ok(None),
            WAIT_OBJECT_0 => {
                let mut n = 0;
                win(unsafe { GetExitCodeProcess(raw(&self.root), &mut n) })?;
                self.exit = Some(json!(["windows_code", n]));
                Ok(self.exit.clone())
            }
            _ => Err(io::Error::last_os_error()),
        }
    }
    fn signal(&mut self, stage: &str, scope: &str) -> io::Result<()> {
        if stage != "kill" {
            return Err(unsupported());
        }
        if scope == "root" || self.actual == "root" {
            if self.root_exit()?.is_some() {
                Ok(())
            } else {
                win(unsafe { TerminateProcess(raw(&self.root), 1) })
            }
        } else {
            win(unsafe { TerminateJobObject(raw(&self.job), 1) })
        }
    }
    fn empty(&mut self) -> io::Result<bool> {
        if self.actual == "root" {
            return Ok(self.root_exit()?.is_some());
        }
        job_empty(&self.job)
    }
    fn resize(&mut self, r: u16, c: u16) -> io::Result<()> {
        if r == 0 || c == 0 || r > 32767 || c > 32767 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "terminal size"));
        }
        let h = self.console.as_ref().ok_or_else(unsupported)?.0;
        let hr = unsafe {
            ResizePseudoConsole(
                h,
                COORD {
                    X: c as i16,
                    Y: r as i16,
                },
            )
        };
        if hr < 0 {
            Err(io::Error::from_raw_os_error(hr))
        } else {
            Ok(())
        }
    }
    fn stats(&mut self) -> Value {
        let mut a: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { zeroed() };
        let mut v = json!({"pid":self.pid,"source":"win32","freshness":"sampled"});
        if unsafe {
            QueryInformationJobObject(
                raw(&self.job),
                JobObjectBasicAccountingInformation,
                (&mut a as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                null_mut(),
            )
        } != 0
        {
            v["cpu_100ns"] = json!(a.TotalKernelTime + a.TotalUserTime);
            v["job_processes"] = json!(a.ActiveProcesses)
        }
        let (mut created, mut exited, mut kernel, mut user): (
            FILETIME,
            FILETIME,
            FILETIME,
            FILETIME,
        ) = unsafe { zeroed() };
        if unsafe {
            GetProcessTimes(
                raw(&self.root),
                &mut created,
                &mut exited,
                &mut kernel,
                &mut user,
            )
        } != 0
        {
            let ticks =
                |t: FILETIME| (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime);
            v["root_cpu_100ns"] = json!(ticks(kernel).saturating_add(ticks(user)));
        }
        let mut m: PROCESS_MEMORY_COUNTERS = unsafe { zeroed() };
        m.cb = size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
        if unsafe {
            GetProcessMemoryInfo(
                raw(&self.root),
                &mut m,
                size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
            )
        } != 0
        {
            v["working_set_bytes"] = json!(m.WorkingSetSize)
        }
        v
    }
    fn finish(&mut self) -> io::Result<()> {
        self.console.take();
        Ok(())
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.signal("kill", "containment");
        self.console.take();
    }
}
fn job_empty(job: &OwnedHandle) -> io::Result<bool> {
    let mut a: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { zeroed() };
    win(unsafe {
        QueryInformationJobObject(
            raw(job),
            JobObjectBasicAccountingInformation,
            (&mut a as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
            size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
            null_mut(),
        )
    })?;
    Ok(a.ActiveProcesses == 0)
}
// Called only with handles returned by this launch. Termination requests
// alone do not establish cleanup; observe both the root and the private job.
fn rollback_launch(
    job: &OwnedHandle,
    root: &OwnedHandle,
    cause: io::Error,
    actual: Option<&'static str>,
) -> io::Error {
    use std::time::{Duration, Instant};
    unsafe {
        TerminateJobObject(raw(job), 1);
        // Also terminate the original process if membership was not verified.
        if actual.is_none() {
            TerminateProcess(raw(root), 1);
        }
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let root_exited = unsafe { WaitForSingleObject(raw(root), 5000) } == WAIT_OBJECT_0;
    let confirmed = if root_exited {
        loop {
            match job_empty(job) {
                Ok(true) => break Some(actual.unwrap_or("root")),
                Ok(false) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                _ => break None,
            }
        }
    } else {
        None
    };
    LaunchFailure::wrap(cause, actual, confirmed)
}
fn suspended_handles(
    job: &OwnedHandle,
    pi: PROCESS_INFORMATION,
    actual: &'static str,
) -> io::Result<(OwnedHandle, OwnedHandle)> {
    let root = owned(pi.hProcess);
    let primary = owned(pi.hThread);
    let root = match root {
        Ok(root) => root,
        Err(error) => {
            unsafe { TerminateJobObject(raw(job), 1) };
            return Err(LaunchFailure::wrap(error, None, None));
        }
    };
    let mut assigned = 0;
    if unsafe { IsProcessInJob(raw(&root), raw(job), &mut assigned) } == 0 || assigned == 0 {
        return Err(rollback_launch(
            job,
            &root,
            io::Error::other("containment_unavailable"),
            None,
        ));
    }
    let primary = primary.map_err(|error| rollback_launch(job, &root, error, Some(actual)))?;
    if unsafe { GetProcessId(raw(&root)) } != pi.dwProcessId {
        return Err(rollback_launch(
            job,
            &root,
            io::Error::other("process identity mismatch"),
            Some(actual),
        ));
    }
    process_identity(raw(&root))
        .map_err(|error| rollback_launch(job, &root, error, Some(actual)))?;
    Ok((root, primary))
}
fn job(limits: &BTreeMap<String, u64>) -> io::Result<OwnedHandle> {
    let j = owned(unsafe { CreateJobObjectW(null(), null()) })?;
    let mut i: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    i.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    for (k, v) in limits {
        match k.as_str() {
            "memory_bytes" => {
                i.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
                i.JobMemoryLimit = usize::try_from(*v).map_err(|_| unsupported())?
            }
            "pids" => {
                i.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
                i.BasicLimitInformation.ActiveProcessLimit =
                    u32::try_from(*v).map_err(|_| unsupported())?
            }
            "cpu_seconds" => {
                i.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_JOB_TIME;
                i.BasicLimitInformation.PerJobUserTimeLimit =
                    i64::try_from(v.checked_mul(10_000_000).ok_or_else(unsupported)?)
                        .map_err(|_| unsupported())?
            }
            _ => return Err(unsupported()),
        }
    }
    win(unsafe {
        SetInformationJobObject(
            raw(&j),
            JobObjectExtendedLimitInformation,
            (&i as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    })?;
    let mut observed: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    win(unsafe {
        QueryInformationJobObject(
            raw(&j),
            JobObjectExtendedLimitInformation,
            (&mut observed as *mut JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            null_mut(),
        )
    })?;
    let flags = observed.BasicLimitInformation.LimitFlags;
    if flags & i.BasicLimitInformation.LimitFlags != i.BasicLimitInformation.LimitFlags
        || flags & (JOB_OBJECT_LIMIT_BREAKAWAY_OK | JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK) != 0
        || flags & JOB_OBJECT_LIMIT_JOB_MEMORY != 0 && observed.JobMemoryLimit != i.JobMemoryLimit
        || flags & JOB_OBJECT_LIMIT_ACTIVE_PROCESS != 0
            && observed.BasicLimitInformation.ActiveProcessLimit
                != i.BasicLimitInformation.ActiveProcessLimit
        || flags & JOB_OBJECT_LIMIT_JOB_TIME != 0
            && observed.BasicLimitInformation.PerJobUserTimeLimit
                != i.BasicLimitInformation.PerJobUserTimeLimit
    {
        return Err(unsupported());
    }
    Ok(j)
}
// Diagnostic output is never written to the framed stdout transport.
fn terminal_trace(stage: &str) {
    if std::env::var_os("SUB_NATIVE_DIAGNOSTICS").is_some_and(|v| v == "1") {
        let _ = writeln!(io::stderr().lock(), "sub: ConPTY {stage}");
    }
}
// A suspended console process has not necessarily connected to conhost yet.
// Keep the initializer connected across ResumeThread: exiting the last console
// client before the workload connects can reset the mode. The private job
// guarantees initializer cleanup without using the workload's process quota.
fn configure_echo(console: HPCON, root: &OwnedHandle, echo: bool) -> io::Result<OwnedHandle> {
    let init_job = job(&BTreeMap::new())?;
    let ready = owned(unsafe { CreateEventW(null(), 1, 0, null()) })?;
    inheritable(&ready)?;
    let mut watch = null_mut();
    let current = unsafe { GetCurrentProcess() };
    win(unsafe {
        DuplicateHandle(
            current,
            raw(root),
            current,
            &mut watch,
            SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
            1,
            0,
        )
    })?;
    let watch = owned(watch)?;
    let jobs = [raw(&init_job)];
    let handles = [raw(&ready), raw(&watch)];
    let mut attrs = Attributes::new(3)?;
    attrs.set(0x0002000d, jobs.as_ptr().cast(), size_of::<HANDLE>())?;
    attrs.set(0x00020016, console as *const c_void, size_of::<HPCON>())?;
    // Only this trusted initializer receives the two synchronization handles;
    // the user workload still has bInheritHandles=FALSE in terminal mode.
    attrs.set(
        0x00020002,
        handles.as_ptr().cast(),
        std::mem::size_of_val(&handles),
    )?;
    let mut startup: STARTUPINFOEXW = unsafe { zeroed() };
    startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
    startup.lpAttributeList = attrs.list;
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup.StartupInfo.hStdInput = INVALID_HANDLE_VALUE;
    startup.StartupInfo.hStdOutput = INVALID_HANDLE_VALUE;
    startup.StartupInfo.hStdError = INVALID_HANDLE_VALUE;
    let exe = std::env::current_exe()?;
    let exe = exe.to_str().ok_or_else(unsupported)?;
    let app = wide(exe);
    let mut cmd = wide(&format!(
        "{} console-echo {} {} {}",
        quote(exe),
        if echo { "on" } else { "off" },
        raw(&ready) as usize,
        raw(&watch) as usize,
    ));
    let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
    win(unsafe {
        CreateProcessW(
            app.as_ptr(),
            cmd.as_mut_ptr(),
            null(),
            null(),
            1,
            CREATE_SUSPENDED | EXTENDED_STARTUPINFO_PRESENT,
            null(),
            null(),
            &startup.StartupInfo,
            &mut pi,
        )
    })?;
    let (process, primary) = suspended_handles(&init_job, pi, "strong")?;
    // Inheritance is no longer necessary after creation. The ready event is
    // private and the limited root handle cannot terminate the workload.
    let initialize = (|| {
        win(unsafe { SetHandleInformation(raw(&ready), HANDLE_FLAG_INHERIT, 0) })?;
        resume(&primary)?;
        let wait = [raw(&process), raw(&ready)];
        match unsafe { WaitForMultipleObjects(wait.len() as u32, wait.as_ptr(), 0, 5000) } {
            n if n == WAIT_OBJECT_0 + 1 => Ok(()),
            WAIT_OBJECT_0 => Err(io::Error::other(
                "terminal initializer exited before readiness",
            )),
            WAIT_TIMEOUT => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "terminal initialization",
            )),
            _ => Err(io::Error::last_os_error()),
        }
    })();
    initialize.map_err(|error| rollback_launch(&init_job, &process, error, Some("strong")))?;
    Ok(init_job)
}

fn resume(thread: &OwnedHandle) -> io::Result<()> {
    match unsafe { ResumeThread(raw(thread)) } {
        1 => Ok(()),
        u32::MAX => Err(io::Error::last_os_error()),
        _ => Err(io::Error::other("unexpected primary thread suspend count")),
    }
}

// Only used by the fixed native console initialization entry point. The
// client is connected to the newly created private pseudoconsole by Win32.
pub fn console_echo(echo: bool, ready: usize, root: usize) -> io::Result<()> {
    // The handle list transfers only an event and a limited process watch.
    let ready = owned(ready as HANDLE)?;
    let root = owned(root as HANDLE)?;
    let pid = unsafe { GetProcessId(raw(&root)) };
    if pid == 0 {
        return Err(io::Error::last_os_error());
    }
    // Terminal Ctrl+C belongs to the workload, not the trusted initializer.
    win(unsafe { SetConsoleCtrlHandler(None, 1) })?;
    let input = wide("CONIN$");
    let handle = owned(unsafe {
        CreateFileW(
            input.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            null(),
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    })?;
    let mut mode = 0;
    win(unsafe { GetConsoleMode(raw(&handle), &mut mode) })?;
    let requested = if echo {
        mode | ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT
    } else {
        mode & !ENABLE_ECHO_INPUT
    };
    win(unsafe { SetConsoleMode(raw(&handle), requested) })?;
    win(unsafe { GetConsoleMode(raw(&handle), &mut mode) })?;
    if (mode & ENABLE_ECHO_INPUT != 0) != echo {
        return Err(unsupported());
    }
    win(unsafe { SetEvent(raw(&ready)) })?;
    // Do not change the mode after readiness: the workload owns subsequent
    // console settings. Wait for observed attachment or root exit, rather
    // than guessing how long the Windows loader takes to connect.
    let mut processes = [0u32; 64];
    loop {
        let count =
            unsafe { GetConsoleProcessList(processes.as_mut_ptr(), processes.len() as u32) };
        if count != 0
            && count as usize <= processes.len()
            && processes[..count as usize].contains(&pid)
        {
            return Ok(());
        }
        match unsafe { WaitForSingleObject(raw(&root), 20) } {
            WAIT_OBJECT_0 => return Ok(()),
            WAIT_TIMEOUT => (),
            _ => return Err(io::Error::last_os_error()),
        }
    }
}

pub fn spawn(spec: &Spec, start_reader: impl FnMut(u8, Reader)) -> io::Result<Launched> {
    let token = if spec.credentials == json!("current") {
        None
    } else {
        if spec.terminal.is_some() {
            return Err(unsupported());
        }
        Some(credential_token(
            &spec.credentials,
            &configured_credentials(),
        )?)
    };
    spawn_with_token(spec, token.as_ref(), start_reader)
}
fn spawn_with_token(
    spec: &Spec,
    token: Option<&OwnedHandle>,
    mut start_reader: impl FnMut(u8, Reader),
) -> io::Result<Launched> {
    let exe = spec.executable_path()?;
    let exe = exe.to_str().ok_or_else(unsupported)?;
    let app = wide(exe);
    let cwd = wide(&spec.cwd);
    let mut cmd = wide(
        &std::iter::once(exe)
            .chain(spec.args.iter().map(String::as_str))
            .map(quote)
            .collect::<Vec<_>>()
            .join(" "),
    );
    if cmd.len() > 32767 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "argv too long"));
    }
    let mut env: Vec<_> = spec.env.iter().collect();
    env.sort_by_key(|(k, _)| k.to_uppercase());
    if env
        .windows(2)
        .any(|x| x[0].0.to_uppercase() == x[1].0.to_uppercase())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "duplicate environment key",
        ));
    }
    let mut block = vec![];
    for (k, v) in env {
        block.extend(wide(&format!("{k}={v}")));
    }
    block.push(0);
    if block.len() == 1 {
        block.push(0);
    }
    let job = job(&spec.limits)?;
    let mut attrs = Attributes::new(2)?;
    let jobs = [raw(&job)];
    attrs.set(0x0002000d, jobs.as_ptr().cast(), size_of::<HANDLE>())?;
    let mut startup: STARTUPINFOEXW = unsafe { zeroed() };
    startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
    startup.lpAttributeList = attrs.list;
    let mut readers: Vec<(u8, Reader)> = vec![];
    let mut input: Option<Writer> = None;
    let mut child_handles: Vec<OwnedHandle> = vec![];
    let mut list: Vec<HANDLE> = vec![];
    let mut console = None;
    if let Some(t) = &spec.terminal {
        // The console host owns child stdio. Explicitly exclude the guardian's
        // redirected control pipes, including the Windows standard-handle
        // inheritance special cases.
        startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startup.StartupInfo.hStdInput = INVALID_HANDLE_VALUE;
        startup.StartupInfo.hStdOutput = INVALID_HANDLE_VALUE;
        startup.StartupInfo.hStdError = INVALID_HANDLE_VALUE;
        let (rin, winp) = pipe()?;
        let (rout, wout) = pipe()?;
        // The normal output reader must be running before the console host
        // or the child can write. It uses the same retention worker as pipes.
        start_reader(3, Box::new(File::from(rout)));
        terminal_trace("CreatePseudoConsole: begin");
        let mut h: HPCON = unsafe { zeroed() };
        let hr = unsafe {
            CreatePseudoConsole(
                COORD {
                    X: t.columns as i16,
                    Y: t.rows as i16,
                },
                raw(&rin),
                raw(&wout),
                0,
                &mut h,
            )
        };
        if hr < 0 {
            return Err(io::Error::from_raw_os_error(hr));
        }
        terminal_trace("CreatePseudoConsole: returned");
        console = Some(Console(h, None));
        attrs.set(0x00020016, h as *const c_void, size_of::<HPCON>())?;
        // Keep the console-side handles alive through CreateProcessW, then
        // close our redundant copies, as required by the ConPTY API.
        child_handles.push(rin);
        child_handles.push(wout);
        input = Some(Box::new(File::from(winp)));
    } else {
        let ci = if spec.stdin == "pipe" {
            let (r, w) = pipe()?;
            input = Some(Box::new(File::from(w)));
            r
        } else {
            nul(true)?
        };
        let co = if spec.stdout == "capture" {
            let (r, w) = pipe()?;
            readers.push((1, Box::new(File::from(r))));
            w
        } else {
            nul(false)?
        };
        let ce = if spec.stderr == "merge" {
            None
        } else if spec.stderr == "capture" {
            let (r, w) = pipe()?;
            readers.push((2, Box::new(File::from(r))));
            Some(w)
        } else {
            Some(nul(false)?)
        };
        startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startup.StartupInfo.hStdInput = raw(&ci);
        startup.StartupInfo.hStdOutput = raw(&co);
        startup.StartupInfo.hStdError = ce.as_ref().map(raw).unwrap_or(raw(&co));
        child_handles.push(ci);
        child_handles.push(co);
        if let Some(ce) = ce {
            child_handles.push(ce)
        }
        for h in &child_handles {
            inheritable(h)?;
            list.push(raw(h));
        }
        attrs.set(
            0x00020002,
            list.as_ptr().cast(),
            list.len() * size_of::<HANDLE>(),
        )?;
    }
    let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
    let flags = CREATE_SUSPENDED
        | CREATE_UNICODE_ENVIRONMENT
        | EXTENDED_STARTUPINFO_PRESENT
        | if console.is_none() {
            CREATE_NO_WINDOW
        } else {
            0
        };
    if console.is_some() {
        terminal_trace("CreateProcessW: begin");
    }
    #[cfg(test)]
    crate::launch_tests::windows_gate("before_create", 0);
    // SAFETY: argument buffers and attribute storage remain live until CreateProcessW returns.
    let created = unsafe {
        if let Some(token) = token {
            // Same-session, headless token launch. The same atomic job-list
            // and handle-list attributes apply before the workload can run.
            CreateProcessAsUserW(
                raw(token),
                app.as_ptr(),
                cmd.as_mut_ptr(),
                null(),
                null(),
                1,
                flags,
                block.as_ptr().cast(),
                cwd.as_ptr(),
                &startup.StartupInfo,
                &mut pi,
            )
        } else {
            CreateProcessW(
                app.as_ptr(),
                cmd.as_mut_ptr(),
                null(),
                null(),
                i32::from(console.is_none()),
                flags,
                block.as_ptr().cast(),
                cwd.as_ptr(),
                &startup.StartupInfo,
                &mut pi,
            )
        }
    };
    if created == 0 {
        let error = io::Error::last_os_error();
        if token.is_some() && matches!(error.raw_os_error(), Some(5 | 1314)) {
            return Err(io::Error::new(io::ErrorKind::Unsupported, error));
        }
        return Err(error);
    }
    if console.is_some() {
        terminal_trace("CreateProcessW: returned");
    }
    let actual = if spec.containment == "root" {
        "root"
    } else {
        "strong"
    };
    #[cfg(test)]
    crate::launch_tests::windows_gate("created_suspended", pi.dwProcessId);
    let (root, thread) = suspended_handles(&job, pi, actual)?;
    if let Some(token) = token {
        super::windows_security::verify_process_token(&root, token)
            .map_err(|error| rollback_launch(&job, &root, error, Some(actual)))?;
    }
    drop(child_handles);
    for (channel, reader) in readers {
        start_reader(channel, reader);
    }
    if let (Some(console), Some(terminal)) = (&mut console, &spec.terminal) {
        terminal_trace("configure echo: begin");
        console.1 = Some(
            configure_echo(console.0, &root, terminal.echo)
                .map_err(|error| rollback_launch(&job, &root, error, Some(actual)))?,
        );
        terminal_trace("configure echo: returned");
        terminal_trace("ResumeThread: begin");
    }
    #[cfg(test)]
    crate::launch_tests::windows_gate("before_resume", pi.dwProcessId);
    if let Err(error) = resume(&thread) {
        return Err(rollback_launch(&job, &root, error, Some(actual)));
    }
    #[cfg(test)]
    crate::launch_tests::windows_gate("after_resume", pi.dwProcessId);
    drop(thread);
    if console.is_some() {
        terminal_trace("ResumeThread: returned");
    }
    Ok(Launched {
        child: Box::new(Process {
            pid: pi.dwProcessId,
            root,
            job,
            actual,
            console,
            exit: None,
        }),
        stdin: input,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_suspended_launch_observes_original_process_exit_and_job_empty() {
        let job = job(&BTreeMap::new()).unwrap();
        let jobs = [raw(&job)];
        let mut attrs = Attributes::new(1).unwrap();
        attrs
            .set(0x0002000d, jobs.as_ptr().cast(), size_of::<HANDLE>())
            .unwrap();
        let mut startup: STARTUPINFOEXW = unsafe { zeroed() };
        startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
        startup.lpAttributeList = attrs.list;
        startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startup.StartupInfo.hStdInput = INVALID_HANDLE_VALUE;
        startup.StartupInfo.hStdOutput = INVALID_HANDLE_VALUE;
        startup.StartupInfo.hStdError = INVALID_HANDLE_VALUE;
        // Use this real executable, but never resume its primary thread.
        let exe = std::env::current_exe().unwrap();
        let exe = exe.to_str().unwrap();
        let app = wide(exe);
        let mut cmd = wide(&quote(exe));
        let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
        win(unsafe {
            CreateProcessW(
                app.as_ptr(),
                cmd.as_mut_ptr(),
                null(),
                null(),
                0,
                CREATE_SUSPENDED | CREATE_NO_WINDOW | EXTENDED_STARTUPINFO_PRESENT,
                null(),
                null(),
                &startup.StartupInfo,
                &mut pi,
            )
        })
        .unwrap();
        let (root, _primary) = suspended_handles(&job, pi, "strong").unwrap();
        let alive_before = unsafe { WaitForSingleObject(raw(&root), 0) } == WAIT_TIMEOUT;
        let nonempty_before = !job_empty(&job).unwrap();
        let error = rollback_launch(&job, &root, io::Error::from_raw_os_error(5), Some("strong"));
        let failure = LaunchFailure::get(&error).unwrap();
        assert!(alive_before && nonempty_before);
        assert_eq!(failure.native_code(), Some(5));
        assert_eq!(failure.cleanup, json!(["confirmed", "strong"]));
        assert_eq!(unsafe { WaitForSingleObject(raw(&root), 0) }, WAIT_OBJECT_0);
        assert!(job_empty(&job).unwrap());
    }
    #[test]
    fn authorized_token_pins_source_identity_and_checks_real_launch() {
        use std::time::{Duration, Instant};
        let pid = std::process::id();
        let request = json!({
            "pid": pid,
            "creation_time": identity(pid).unwrap(),
            "sid": super::super::windows_security::current_sid().unwrap(),
        });
        assert!(credential_token(&request, &[]).is_err());
        let mut stale = request.clone();
        stale["creation_time"] = json!("1");
        assert!(credential_token(&stale, std::slice::from_ref(&stale)).is_err());
        let mut wrong_user = request.clone();
        wrong_user["sid"] = json!("S-1-5-18");
        if wrong_user["sid"] == request["sid"] {
            wrong_user["sid"] = json!("S-1-5-19");
        }
        assert!(credential_token(&wrong_user, std::slice::from_ref(&wrong_user)).is_err());
        let token = credential_token(&request, std::slice::from_ref(&request)).unwrap();
        let spec = Spec {
            executable: std::env::current_exe()
                .unwrap()
                .into_os_string()
                .into_string()
                .unwrap(),
            args: vec!["--list".into()],
            cwd: std::env::current_dir()
                .unwrap()
                .into_os_string()
                .into_string()
                .unwrap(),
            env: BTreeMap::from([("SystemRoot".into(), std::env::var("SystemRoot").unwrap())]),
            containment: "strong".into(),
            stdin: "closed".into(),
            stdout: "discard".into(),
            stderr: "discard".into(),
            terminal: None,
            deadline_ms: None,
            idle_timeout_ms: None,
            drain_timeout_ms: 5000,
            on_root_exit: "terminate_containment".into(),
            limits: BTreeMap::new(),
            credentials: request,
            required_capabilities: vec![],
            cgroup_dir: None,
            overflow: "terminate".into(),
            output_bytes: 65_536,
            retention_ms: crate::DEFAULT_RETENTION_MS,
            cancel_plan: vec![("kill".into(), 0)],
            metadata: BTreeMap::new(),
        };
        spec.validate().unwrap();
        match spawn_with_token(&spec, Some(&token), |_, _| {
            panic!("unexpected output reader")
        }) {
            Ok(mut launched) => {
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    if let Some(exit) = launched.child.root_exit().unwrap() {
                        assert_eq!(exit, json!(["windows_code", 0]));
                        if launched.child.empty().unwrap() {
                            break;
                        }
                    }
                    assert!(
                        Instant::now() < deadline,
                        "authorized workload did not finish"
                    );
                    std::thread::yield_now();
                }
                launched.child.finish().unwrap();
            }
            Err(error) => {
                // A real unprivileged host may refuse CreateProcessAsUserW.
                // Require the actual native privilege/access result, not an
                // arbitrary failure or an unconditional test skip.
                assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{error:?}");
                let code = error
                    .get_ref()
                    .and_then(|e| e.downcast_ref::<io::Error>())
                    .and_then(io::Error::raw_os_error);
                assert!(matches!(code, Some(5 | 1314)), "{error:?}");
                eprintln!("CreateProcessAsUserW denied by Windows: {code:?}");
            }
        }
    }
    #[test]
    fn quote_rules() {
        assert_eq!(quote(""), "\"\"");
        assert_eq!(quote("a b\\"), "\"a b\\\\\"");
        assert_eq!(quote("a\"b"), "\"a\\\"b\"");
    }
}
