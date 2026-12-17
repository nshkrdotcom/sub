//! Test-only, external process termination at the actual OS launch boundary.
//! The production platform adapter contains no configurable launch gates.
use super::*;
use std::{
    fs,
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const ROLE: &str = "SUB_PLATFORM_TEST_ROLE";
const STAGE: &str = "SUB_PLATFORM_TEST_STAGE";
const WITNESS: &str = "SUB_PLATFORM_TEST_WITNESS";
const TEST: &str = "launch_tests::creator_death_at_native_launch_boundaries";
const PROOF: &[u8] = b"workload entered user code";

#[cfg(windows)]
pub(crate) fn windows_gate(stage: &str, pid: u32) {
    if matches!(std::env::var(ROLE).as_deref(), Ok("creator"))
        && std::env::var(STAGE).is_ok_and(|selected| selected == stage)
    {
        println!("SUB_LAUNCH_GATE {stage} {pid}");
        io::stdout().flush().unwrap();
        let mut token = [0];
        io::stdin().read_exact(&mut token).unwrap();
        assert_eq!(token, *b"R");
    }
}

#[cfg(target_os = "linux")]
mod linux_gate {
    use super::*;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    pub(crate) struct LinuxGate {
        stage: Vec<u8>,
        input: OwnedFd,
        output: OwnedFd,
    }

    impl LinuxGate {
        pub(crate) fn new() -> io::Result<Option<Self>> {
            if !matches!(std::env::var(ROLE).as_deref(), Ok("creator")) {
                return Ok(None);
            }
            let stage = std::env::var(STAGE).map_err(io::Error::other)?;
            fn duplicate(fd: i32) -> io::Result<OwnedFd> {
                // SAFETY: fcntl creates a uniquely owned close-on-exec fd.
                let copy = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
                if copy < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(unsafe { OwnedFd::from_raw_fd(copy) })
                }
            }
            Ok(Some(Self {
                stage: stage.into_bytes(),
                input: duplicate(0)?,
                output: duplicate(1)?,
            }))
        }

        // Called after fork. Do not allocate, format, lock Rust stdio, or
        // access the environment. The duplicated gate fds cannot survive exec.
        pub(crate) fn wait(&self, stage: &[u8]) -> io::Result<()> {
            if self.stage.as_slice() != stage {
                return Ok(());
            }
            let mut line = [0u8; 80];
            let prefix = b"SUB_LAUNCH_GATE ";
            line[..prefix.len()].copy_from_slice(prefix);
            let mut pos = prefix.len();
            line[pos..pos + stage.len()].copy_from_slice(stage);
            pos += stage.len();
            line[pos] = b' ';
            pos += 1;
            let mut pid = unsafe { libc::getpid() } as u32;
            let mut digits = [0u8; 10];
            let mut start = digits.len();
            loop {
                start -= 1;
                digits[start] = b'0' + (pid % 10) as u8;
                pid /= 10;
                if pid == 0 {
                    break;
                }
            }
            line[pos..pos + digits.len() - start].copy_from_slice(&digits[start..]);
            pos += digits.len() - start;
            line[pos] = b'\n';
            pos += 1;
            // The marker fits inside PIPE_BUF, so the write is atomic.
            let written =
                unsafe { libc::write(self.output.as_raw_fd(), line.as_ptr().cast(), pos) };
            if written != pos as isize {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            let mut token = [0u8; 1];
            let read = unsafe { libc::read(self.input.as_raw_fd(), token.as_mut_ptr().cast(), 1) };
            if read != 1 || token != *b"R" {
                return Err(io::Error::from_raw_os_error(libc::ECANCELED));
            }
            Ok(())
        }
    }
}
#[cfg(target_os = "linux")]
pub(crate) use linux_gate::LinuxGate;

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Creator(Child);
impl Drop for Creator {
    fn drop(&mut self) {
        // Closing the gate also fails the pre-guard Linux child closed if the
        // parent test unwinds before it can authorize the remaining pre-exec.
        drop(self.0.stdin.take());
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(mut predicate: impl FnMut() -> bool, reason: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !predicate() {
        assert!(Instant::now() < deadline, "{reason}");
        thread::yield_now();
    }
}

fn workload() {
    let path = std::env::var_os(WITNESS).unwrap();
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    file.write_all(PROOF).unwrap();
    file.sync_all().unwrap();
    // Fail-safe only. Readiness is the independently observed witness.
    let deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < deadline {
        thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
    }
    panic!("workload survived creator death");
}

fn creator() {
    // This fixture launches an absolute executable and needs only its role,
    // witness and (on Windows) SystemRoot. Ambient Windows drive entries
    // such as =C: are not valid keys in a native Spec.
    let mut env = BTreeMap::<String, String>::new();
    env.insert(ROLE.into(), "workload".into());
    env.insert(WITNESS.into(), std::env::var(WITNESS).unwrap());
    #[cfg(windows)]
    env.insert("SystemRoot".into(), std::env::var("SystemRoot").unwrap());
    let spec: Spec = serde_json::from_value(json!({
        "executable":std::env::current_exe().unwrap(),
        "args":["--exact",TEST,"--nocapture"],"cwd":std::env::current_dir().unwrap(),
        "env":env.into_iter().collect::<Vec<_>>(),"containment":"group","stdin":"closed","stdout":"discard",
        "stderr":"discard","terminal":null,"deadline_ms":null,"idle_timeout_ms":null,
        "drain_timeout_ms":5000,"on_root_exit":"terminate_containment","limits":{},
        "credentials":"current","cgroup_dir":null,"overflow":"terminate",
        "output_bytes":1048576,"cancel_plan":[["kill",0]]
    }))
    .unwrap();
    let _launched = spawn(&spec, |_, _| panic!("unexpected captured pipe")).unwrap();
    panic!("creator crossed its selected launch gate");
}

#[test]
fn creator_death_at_native_launch_boundaries() {
    match std::env::var(ROLE).as_deref() {
        Ok("creator") => return creator(),
        Ok("workload") => return workload(),
        _ => {}
    }
    #[cfg(windows)]
    let stages = [
        "before_create",
        "created_suspended",
        "before_resume",
        "after_resume",
    ];
    #[cfg(target_os = "linux")]
    let stages = ["before_parent_guard", "before_exec"];
    let scratch = Scratch(std::env::temp_dir().join(format!(
        "sub-launch-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    fs::create_dir(&scratch.0).unwrap();
    for stage in stages {
        let witness = scratch.0.join(stage);
        let mut creator = Creator(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(ROLE, "creator")
                .env(STAGE, stage)
                .env(WITNESS, &witness)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        // Child::wait closes its owned stdin; keep the test authorization pipe
        // independently alive across creator termination.
        let mut gate_input = creator.0.stdin.take().unwrap();
        let stdout = creator.0.stdout.take().unwrap();
        let (tx, rx) = mpsc::sync_channel(1);
        let reader = thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some((_, marker)) = line.split_once("SUB_LAUNCH_GATE ") {
                    let _ = tx.send(marker.to_owned());
                    break;
                }
                eprintln!("launch worker: {line}");
            }
        });
        let marker = rx
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|error| panic!("launch gate {stage} not reached: {error}"));
        let (selected, pid) = marker.split_once(' ').unwrap();
        assert_eq!(selected, stage);
        let pid: u32 = pid.parse().unwrap();
        let watch = if stage == "before_create" {
            assert_eq!(pid, 0);
            None
        } else {
            let observed = identity(pid).unwrap();
            let watch = watch_identity(pid, &observed).unwrap();
            assert!(!watch.dead().unwrap());
            Some(watch)
        };
        if stage == "after_resume" {
            wait_for(
                || fs::read(&witness).is_ok_and(|bytes| bytes == PROOF),
                "resumed workload did not enter user code",
            );
        } else {
            assert!(
                !witness.exists(),
                "workload executed before launch authorization"
            );
        }
        assert!(creator.0.try_wait().unwrap().is_none());
        creator.0.kill().unwrap();
        assert!(!creator.0.wait().unwrap().success());
        if stage == "before_parent_guard" {
            // Release the still-blocked fork child *after* creator death.
            // The real parent-identity check must prevent exec, even though
            // PDEATHSIG was not installed at the instant of death.
            gate_input.write_all(b"R").unwrap();
        }
        drop(gate_input);
        if let Some(watch) = watch {
            wait_for(
                || watch.dead().unwrap(),
                "exact launch child survived creator death",
            );
        }
        reader.join().unwrap();
        assert_eq!(witness.exists(), stage == "after_resume", "{stage}");
    }
}
