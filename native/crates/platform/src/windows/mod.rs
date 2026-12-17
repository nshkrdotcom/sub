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
struct Console(HPCON);
// SAFETY: HPCON is owned by one process object; resize and close are serialized by reactor.
unsafe impl Send for Console {}
impl Drop for Console {
    fn drop(&mut self) {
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
pub fn capabilities() -> Value {
    json!({"platform":"windows","supported":true,"pipe_binary":true,"independent_stderr":true,"stdin_half_close":true,"terminal":"conpty","terminal_resize":true,"containment_available":["root","group","strong"],"cleanup_on_guardian_death":"kernel_job","vm_death_watch":true,"recoverable":true,"interrupt_modes":["terminal_control_byte"],"terminate_modes":[],"resource_limits":["memory_bytes","pids","cpu_seconds"],"accounting_fields":["pid","root_cpu_100ns","cpu_100ns","working_set_bytes","job_processes"],"credentials":["current"],"limitations":["headless_graceful_unsupported","outer_job_policy"]})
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
        let mut a: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { zeroed() };
        win(unsafe {
            QueryInformationJobObject(
                raw(&self.job),
                JobObjectBasicAccountingInformation,
                (&mut a as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                null_mut(),
            )
        })?;
        Ok(a.ActiveProcesses == 0)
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
fn job(spec: &Spec) -> io::Result<OwnedHandle> {
    let j = owned(unsafe { CreateJobObjectW(null(), null()) })?;
    let mut i: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    i.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    for (k, v) in &spec.limits {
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
// ConPTY's host handle is not a console input-buffer handle. A short-lived
// trusted console client configures the shared input mode before the requested
// executable can run. It uses the same creation-time job attribute and exits
// before the workload is created. No process attaches to the BEAM's console.
fn configure_echo(startup: &STARTUPINFOEXW, job: &OwnedHandle, echo: bool) -> io::Result<()> {
    let exe = std::env::current_exe()?;
    let exe = exe.to_str().ok_or_else(unsupported)?;
    let app = wide(exe);
    let mut cmd = wide(&format!(
        "{} console-echo {}",
        quote(exe),
        if echo { "on" } else { "off" }
    ));
    let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
    win(unsafe {
        CreateProcessW(
            app.as_ptr(),
            cmd.as_mut_ptr(),
            null(),
            null(),
            0,
            CREATE_SUSPENDED | EXTENDED_STARTUPINFO_PRESENT,
            null(),
            null(),
            &startup.StartupInfo,
            &mut pi,
        )
    })?;
    let process = owned(pi.hProcess)?;
    let primary = owned(pi.hThread)?;
    let mut assigned = 0;
    if unsafe { IsProcessInJob(raw(&process), raw(job), &mut assigned) } == 0 || assigned == 0 {
        unsafe { TerminateProcess(raw(&process), 1) };
        return Err(io::Error::other("containment_unavailable"));
    }
    if unsafe { ResumeThread(raw(&primary)) } != 1 {
        let error = io::Error::last_os_error();
        unsafe { TerminateJobObject(raw(job), 1) };
        return Err(error);
    }
    let mut code = 1;
    if unsafe { WaitForSingleObject(raw(&process), 5000) } != WAIT_OBJECT_0 {
        unsafe { TerminateJobObject(raw(job), 1) };
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "terminal initialization",
        ));
    }
    win(unsafe { GetExitCodeProcess(raw(&process), &mut code) })?;
    if code != 0 {
        return Err(io::Error::other("terminal input mode unavailable"));
    }
    Ok(())
}

// Only used by the fixed native console initialization entry point. The
// client is connected to the newly created private pseudoconsole by Win32.
pub fn console_echo(echo: bool) -> io::Result<()> {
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
    Ok(())
}

pub fn spawn(spec: &Spec, mut start_reader: impl FnMut(u8, Reader)) -> io::Result<Launched> {
    if spec.credentials != json!("current") {
        return Err(unsupported());
    }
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
    let job = job(spec)?;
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
        console = Some(Console(h));
        attrs.set(0x00020016, h as *const c_void, size_of::<HPCON>())?;
        terminal_trace("configure echo: begin");
        configure_echo(&startup, &job, t.echo)?;
        terminal_trace("configure echo: returned");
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
    // SAFETY: argument buffers and attribute storage remain live until CreateProcessW returns.
    win(unsafe {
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
    })?;
    if console.is_some() {
        terminal_trace("CreateProcessW: returned");
    }
    let root = owned(pi.hProcess)?;
    let thread = owned(pi.hThread)?;
    drop(child_handles);
    let mut assigned = 0;
    if unsafe { IsProcessInJob(raw(&root), raw(&job), &mut assigned) } == 0 || assigned == 0 {
        let _ = unsafe { TerminateProcess(raw(&root), 1) };
        return Err(io::Error::other("containment_unavailable"));
    }
    for (channel, reader) in readers {
        start_reader(channel, reader);
    }
    if console.is_some() {
        terminal_trace("ResumeThread: begin");
    }
    if unsafe { ResumeThread(raw(&thread)) } != 1 {
        let e = io::Error::last_os_error();
        let _ = unsafe { TerminateJobObject(raw(&job), 1) };
        return Err(e);
    }
    if console.is_some() {
        terminal_trace("ResumeThread: returned");
    }
    let actual = if spec.containment == "root" {
        "root"
    } else {
        "strong"
    };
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
    fn quote_rules() {
        assert_eq!(quote(""), "\"\"");
        assert_eq!(quote("a b\\"), "\"a b\\\\\"");
        assert_eq!(quote("a\"b"), "\"a\\\"b\"");
    }
}
