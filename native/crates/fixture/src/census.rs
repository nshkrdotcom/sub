//! Local QC resource observations. Match exact executable paths, not names
//! or arbitrary command lines. No environment or command-line data is emitted.
use serde_json::{Value, json};
use std::{fs, io, path::Path};

pub fn sample(beam: u32, helper: &Path, fixture: &Path) -> io::Result<Value> {
    backend::sample(
        beam,
        &fs::canonicalize(helper)?,
        &fs::canonicalize(fixture)?,
    )
}

#[cfg(target_os = "linux")]
mod backend {
    use super::*;
    use std::path::PathBuf;

    fn counters(pid: u32, base: &Path) -> Value {
        let status = fs::read_to_string(base.join("status")).ok();
        let field = |name: &str| {
            status.as_deref()?.lines().find_map(|line| {
                line.strip_prefix(name)?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        };
        let descriptors = fs::read_dir(base.join("fd"))
            .and_then(|mut entries| entries.try_fold(0u64, |n, entry| entry.map(|_| n + 1)))
            .ok();
        json!({"pid":pid,"rss_bytes":field("VmRSS:").and_then(|n|n.checked_mul(1024)),
            "threads":field("Threads:"),"file_descriptors":descriptors})
    }

    pub fn sample(beam: u32, helper: &Path, fixture: &Path) -> io::Result<Value> {
        let base = PathBuf::from(format!("/proc/{beam}"));
        let mut helpers = vec![];
        let mut fixtures = vec![];
        for entry in fs::read_dir("/proc")? {
            let entry = entry?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<u32>().ok())
            else {
                continue;
            };
            if pid == beam || pid == std::process::id() {
                continue;
            }
            let path = entry.path();
            let Ok(executable) = fs::read_link(path.join("exe")) else {
                continue;
            };
            if executable.as_path() == helper {
                helpers.push(counters(pid, &path));
            } else if executable.as_path() == fixture {
                fixtures.push(counters(pid, &path));
            }
        }
        Ok(
            json!({"source":"procfs","beam":counters(beam,&base),"helpers":helpers,
            "fixtures":fixtures,"unresolved_candidates":0}),
        )
    }
}

#[cfg(windows)]
mod backend {
    use super::*;
    use std::{
        mem::{size_of, zeroed},
        os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
        path::PathBuf,
    };
    use windows_sys::Win32::{
        Foundation::{ERROR_NO_MORE_FILES, HANDLE, INVALID_HANDLE_VALUE},
        System::{Diagnostics::ToolHelp::*, ProcessStatus::*, Threading::*},
    };

    fn owned(handle: HANDLE) -> io::Result<OwnedHandle> {
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            // SAFETY: a successful Win32 call transfers this unique handle.
            Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
        }
    }

    fn image(handle: HANDLE) -> io::Result<PathBuf> {
        let mut name = vec![0u16; 32768];
        let mut len = name.len() as u32;
        if unsafe { QueryFullProcessImageNameW(handle, 0, name.as_mut_ptr(), &mut len) } == 0 {
            return Err(io::Error::last_os_error());
        }
        use std::os::windows::ffi::OsStringExt;
        let path = PathBuf::from(std::ffi::OsString::from_wide(&name[..len as usize]));
        fs::canonicalize(path)
    }

    fn counters(handle: HANDLE, entry: &PROCESSENTRY32W) -> Value {
        let mut handles = 0u32;
        let mut memory: PROCESS_MEMORY_COUNTERS = unsafe { zeroed() };
        let size = size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
        memory.cb = size;
        let handle_count =
            (unsafe { GetProcessHandleCount(handle, &mut handles) } != 0).then_some(handles);
        let rss = (unsafe { GetProcessMemoryInfo(handle, &mut memory, size) } != 0)
            .then_some(memory.WorkingSetSize);
        json!({"pid":entry.th32ProcessID,"threads":entry.cntThreads,
            "handles":handle_count,"rss_bytes":rss})
    }

    fn same_path(a: &Path, b: &Path) -> bool {
        a.to_string_lossy()
            .eq_ignore_ascii_case(&b.to_string_lossy())
    }

    pub fn sample(beam: u32, helper: &Path, fixture: &Path) -> io::Result<Value> {
        let snapshot = owned(unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) })?;
        let mut entry: PROCESSENTRY32W = unsafe { zeroed() };
        entry.dwSize = size_of::<PROCESSENTRY32W>() as u32;
        let helper_name = helper
            .file_name()
            .ok_or(io::ErrorKind::InvalidInput)?
            .to_string_lossy();
        let fixture_name = fixture
            .file_name()
            .ok_or(io::ErrorKind::InvalidInput)?
            .to_string_lossy();
        let mut helpers = vec![];
        let mut fixtures = vec![];
        let mut beam_sample = None;
        let mut unresolved = 0u64;
        let mut next = unsafe { Process32FirstW(snapshot.as_raw_handle(), &mut entry) };
        while next != 0 {
            let pid = entry.th32ProcessID;
            let len = entry
                .szExeFile
                .iter()
                .position(|n| *n == 0)
                .unwrap_or(entry.szExeFile.len());
            let name = String::from_utf16_lossy(&entry.szExeFile[..len]);
            if pid != std::process::id()
                && (pid == beam
                    || name.eq_ignore_ascii_case(&helper_name)
                    || name.eq_ignore_ascii_case(&fixture_name))
            {
                match owned(unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) }) {
                    Ok(process) if pid == beam => {
                        beam_sample = Some(counters(process.as_raw_handle(), &entry))
                    }
                    Ok(process) => match image(process.as_raw_handle()) {
                        Ok(path) if same_path(&path, helper) => {
                            helpers.push(counters(process.as_raw_handle(), &entry))
                        }
                        Ok(path) if same_path(&path, fixture) => {
                            fixtures.push(counters(process.as_raw_handle(), &entry))
                        }
                        Ok(_) => {}
                        Err(_) => unresolved += 1,
                    },
                    Err(_) => unresolved += 1,
                }
            }
            next = unsafe { Process32NextW(snapshot.as_raw_handle(), &mut entry) };
        }
        let end = io::Error::last_os_error();
        if end.raw_os_error() != Some(ERROR_NO_MORE_FILES as i32) {
            return Err(end);
        }
        let beam_sample =
            beam_sample.ok_or_else(|| io::Error::other("BEAM process observation unavailable"))?;
        Ok(
            json!({"source":"win32","beam":beam_sample,"helpers":helpers,"fixtures":fixtures,
            "unresolved_candidates":unresolved}),
        )
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
mod backend {
    use super::*;
    pub fn sample(_: u32, _: &Path, _: &Path) -> io::Result<Value> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
