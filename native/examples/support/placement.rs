//! Real bootstrap placement through the installed helper, not a simulated Job
//! decision. The controller is a mode of the existing finite test fixture.
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

const NS: &str = "abababababababababababababababab";
const SID: &str = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
const CLAIM_MS: &str = "10000";
const POLICY_ENV: &str = "SUB_TEST_PLACEMENT_POLICY";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Policy {
    RequireIndependent,
    AllowRestricted,
}

impl Policy {
    fn from_env() -> io::Result<Self> {
        match std::env::var(POLICY_ENV) {
            Err(std::env::VarError::NotPresent) => Ok(Self::RequireIndependent),
            Err(std::env::VarError::NotUnicode(_)) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("non-unicode {POLICY_ENV}"),
            )),
            Ok(value) => Self::parse(&value),
        }
    }

    fn parse(value: &str) -> io::Result<Self> {
        match value {
            "require-independent" => Ok(Self::RequireIndependent),
            "allow-restricted" => Ok(Self::AllowRestricted),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid {POLICY_ENV}: {other:?}"),
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::RequireIndependent => "require-independent",
            Self::AllowRestricted => "allow-restricted",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Observation {
    #[cfg(target_os = "linux")]
    LinuxReference,
    #[cfg(windows)]
    OutsideJobs,
    #[cfg(windows)]
    BreakawayDenied,
    #[cfg(windows)]
    ResidualJob,
}

impl Observation {
    fn placement(self) -> &'static str {
        match self {
            #[cfg(target_os = "linux")]
            Self::LinuxReference => "supported",
            #[cfg(windows)]
            Self::OutsideJobs => "supported",
            #[cfg(windows)]
            Self::BreakawayDenied | Self::ResidualJob => "restricted",
        }
    }

    fn reason(self) -> &'static str {
        match self {
            #[cfg(target_os = "linux")]
            Self::LinuxReference => "linux_reference",
            #[cfg(windows)]
            Self::OutsideJobs => "outside_jobs",
            #[cfg(windows)]
            Self::BreakawayDenied => "breakaway_denied",
            #[cfg(windows)]
            Self::ResidualJob => "residual_job",
        }
    }

    fn os_code(self) -> Option<i32> {
        match self {
            #[cfg(windows)]
            Self::BreakawayDenied => Some(5),
            _ => None,
        }
    }

    fn json(self) -> Value {
        match self.os_code() {
            Some(code) => json!({
                "schema": 1,
                "placement": self.placement(),
                "reason": self.reason(),
                "os_code": code,
            }),
            None => json!({
                "schema": 1,
                "placement": self.placement(),
                "reason": self.reason(),
            }),
        }
    }
}

fn receipt_line(value: &Value, await_receipt: bool) -> io::Result<()> {
    {
        let mut out = io::stdout().lock();
        writeln!(
            out,
            "{}",
            serde_json::to_string(value).map_err(io::Error::other)?
        )?;
        out.flush()?;
    }
    if await_receipt {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _reader = thread::Builder::new().spawn(move || {
            let mut byte = [0];
            let result = io::stdin().read_exact(&mut byte).and_then(|()| {
                if byte == [1] {
                    Ok(())
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid fixture command receipt",
                    ))
                }
            });
            let _ = tx.send(result);
        })?;
        rx.recv_timeout(Duration::from_secs(5))
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    }
    Ok(())
}

fn classify() -> io::Result<Observation> {
    #[cfg(target_os = "linux")]
    {
        Ok(Observation::LinuxReference)
    }
    #[cfg(windows)]
    {
        win::classify()
    }
}

pub(super) fn probe(await_receipt: bool) -> io::Result<()> {
    let obs = classify()?;
    receipt_line(&obs.json(), await_receipt)
}

// The BEAM caller allows 20 seconds: 5 for the child and its pipes, 5
// for exact-handle rollback, 5 for the receipt, plus scheduling margin.
const RELAY_CHILD_TIMEOUT: Duration = Duration::from_secs(5);
const RELAY_ROLLBACK_TIMEOUT: Duration = Duration::from_secs(5);
const RELAY_MAX_BYTES: usize = 8192;

type PipeResult = io::Result<Vec<u8>>;

fn spawn_pipe_reader(
    pipe: impl Read + Send + 'static,
    max_bytes: usize,
) -> io::Result<std::sync::mpsc::Receiver<PipeResult>> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    thread::Builder::new().spawn(move || {
        let mut buf = Vec::new();
        let res = pipe
            .take((max_bytes + 1) as u64)
            .read_to_end(&mut buf)
            .map(|_| buf);
        let _ = tx.send(res);
    })?;
    Ok(rx)
}

fn poll_pipe(
    rx: &std::sync::mpsc::Receiver<PipeResult>,
    result: &mut Option<Vec<u8>>,
    max_bytes: usize,
) -> io::Result<()> {
    if result.is_some() {
        return Ok(());
    }
    match rx.try_recv() {
        Ok(bytes) => {
            let bytes = bytes?;
            if bytes.len() > max_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "admission child output exceeded bound",
                ));
            }
            *result = Some(bytes);
            Ok(())
        }
        Err(std::sync::mpsc::TryRecvError::Empty) => Ok(()),
        Err(std::sync::mpsc::TryRecvError::Disconnected) => {
            Err(io::Error::other("admission pipe reader disconnected"))
        }
    }
}

fn terminate_owned_child(child: &mut Child) -> io::Result<()> {
    // A failed kill can race with natural exit. Only a successful wait
    // observation (on this owned Child, never a recycled PID) settles it.
    let _ = child.kill();
    let until = Instant::now() + RELAY_ROLLBACK_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => (),
            Err(e) => {
                return Err(io::Error::other(format!(
                    "admission child termination rollback unconfirmed: {e}"
                )));
            }
        }
        if Instant::now() >= until {
            return Err(io::Error::other(
                "admission child termination rollback unconfirmed",
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn collect_bounded_output(
    child: &mut Child,
    deadline: Instant,
    max_bytes: usize,
) -> io::Result<Output> {
    let out = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("missing admission stdout pipe"))?;
    let err = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("missing admission stderr pipe"))?;
    let out_rx = spawn_pipe_reader(out, max_bytes)?;
    let err_rx = spawn_pipe_reader(err, max_bytes)?;
    let (mut stdout, mut stderr, mut status) = (None, None, None);
    loop {
        // Detect overflow before waiting for exit: a flooding child may be
        // blocked in a pipe write. Both readers are capped independently.
        poll_pipe(&out_rx, &mut stdout, max_bytes)?;
        poll_pipe(&err_rx, &mut stderr, max_bytes)?;
        if status.is_none() {
            status = child.try_wait()?;
        }
        match (status, stdout.take(), stderr.take()) {
            (Some(status), Some(stdout), Some(stderr)) => {
                return Ok(Output {
                    status,
                    stdout,
                    stderr,
                });
            }
            (observed, out, err) => {
                status = observed;
                stdout = out;
                stderr = err;
            }
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "bounded admission child timed out",
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn invoke_bounded_json(
    exe: &str,
    args: &[&str],
    timeout: Duration,
    max_bytes: usize,
) -> io::Result<Value> {
    let deadline = Instant::now() + timeout;
    let mut child = command(exe)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // Every error after spawn, including reader startup, I/O or wait
    // failure, must settle the exact child before returning. JSON decoding
    // occurs only after successful exit observation and bounded pipe drains.
    let output = match collect_bounded_output(&mut child, deadline, max_bytes) {
        Ok(output) => output,
        Err(error) => {
            if let Err(cleanup) = terminate_owned_child(&mut child) {
                return Err(io::Error::other(format!("{error}; {cleanup}")));
            }
            return Err(error);
        }
    };
    if !output.status.success() {
        let diag = String::from_utf8_lossy(&output.stderr);
        let snippet: String = diag.chars().take(256).collect();
        return Err(io::Error::other(format!(
            "admission helper exited {}: {snippet}",
            output.status
        )));
    }
    serde_json::from_slice(&output.stdout).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid admission helper JSON output",
        )
    })
}

fn admission_report(helper: &str, ns_path: &str, ns: &str) -> io::Result<Value> {
    if !Path::new(ns_path).is_absolute()
        || ns.len() != 32
        || !ns
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid placement-admission arguments",
        ));
    }
    let report = invoke_bounded_json(
        helper,
        &["independent-admission", ns_path, ns],
        RELAY_CHILD_TIMEOUT,
        RELAY_MAX_BYTES,
    )?;
    if report["schema"] != 1 || !report["limits"].is_object() || !report["capacity"].is_object() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid independent-admission report",
        ));
    }
    Ok(report)
}

pub(super) fn admission_relay(
    helper: &str,
    ns_path: &str,
    ns: &str,
    await_receipt: bool,
) -> io::Result<()> {
    receipt_line(&admission_report(helper, ns_path, ns)?, await_receipt)
}

// The fault modes are inert invocations of this fixture itself. Check the
// actual relay failure, not merely a nonzero exit at the outer BEAM port.
// The success control also prevents a broken fixture or launch from making
// every negative case pass for the same unrelated reason.
pub(super) fn relay_regression(await_receipt: bool) -> io::Result<()> {
    let exe = std::env::current_exe()?;
    let base = std::env::temp_dir();
    let invoke = |mode: &str| admission_report(text(&exe)?, text(&base.join(mode))?, NS);
    assert_eq!(
        invoke("fault-valid")?,
        json!({"schema": 1, "limits": {}, "capacity": {}})
    );
    for (mode, kind, message) in [
        (
            "fault-malformed",
            io::ErrorKind::InvalidData,
            "invalid admission helper JSON output",
        ),
        (
            "fault-schema",
            io::ErrorKind::InvalidData,
            "invalid independent-admission report",
        ),
        (
            "fault-oversize",
            io::ErrorKind::InvalidData,
            "admission child output exceeded bound",
        ),
        (
            "fault-stderr-oversize",
            io::ErrorKind::InvalidData,
            "admission child output exceeded bound",
        ),
        (
            "fault-stall",
            io::ErrorKind::TimedOut,
            "bounded admission child timed out",
        ),
        (
            "fault-exit",
            io::ErrorKind::Other,
            "admission helper exited ",
        ),
    ] {
        let error = invoke(mode).expect_err("fault unexpectedly accepted");
        assert_eq!(error.kind(), kind, "{mode}: {error}");
        assert!(error.to_string().starts_with(message), "{mode}: {error}");
        assert!(
            !error.to_string().contains("rollback unconfirmed"),
            "{mode}: {error}"
        );
    }
    receipt_line(
        &json!({"schema": 1, "relay_regression": "passed"}),
        await_receipt,
    )
}

// Child handles belong to the fixture, including failure paths before Job
// assignment. The detached owner, if any, has its own finite claim deadline.
struct Controller(Child);
impl Controller {
    fn require_live(&mut self) -> io::Result<()> {
        if let Some(exit) = self.0.try_wait()? {
            return Err(io::Error::other(format!(
                "controller exited before authorized termination: {exit}"
            )));
        }
        Ok(())
    }

    fn observe_death(&mut self) -> io::Result<()> {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(exit) = self.0.try_wait()? {
                // Closing a Job handle supplies no fixture-selected exit code.
                // Require the result of our explicit, fixture-owned stop.
                #[cfg(windows)]
                assert_eq!(
                    exit.code(),
                    Some(win::CONTROLLER_EXIT),
                    "controller: {exit}"
                );
                #[cfg(target_os = "linux")]
                {
                    use std::os::unix::process::ExitStatusExt;
                    assert_eq!(exit.signal(), Some(libc::SIGKILL), "controller: {exit}");
                }
                println!(
                    "PLACEMENT controller={} forced exit observed: {exit}",
                    self.0.id()
                );
                return Ok(());
            }
            if Instant::now() >= until {
                return Err(io::Error::other("controller death was not observed"));
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}
impl Drop for Controller {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn command(exe: impl AsRef<Path>) -> Command {
    let mut cmd = Command::new(exe.as_ref());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::System::Threading::DETACHED_PROCESS;
        // Helpers inherit the controller's Job policy. Only the gated test
        // controller itself may request isolation from an ambient runner Job.
        cmd.creation_flags(DETACHED_PROCESS);
    }
    cmd.stdin(Stdio::null());
    cmd
}

fn invoke(helper: &str, args: &[&str]) -> io::Result<Output> {
    command(helper).args(args).output()
}

fn checked(output: Output) -> io::Result<Value> {
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "helper exited {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    serde_json::from_slice(&output.stdout).map_err(io::Error::other)
}

fn namespace(root: &Path) -> PathBuf {
    root.join(NS)
}

fn text(path: &Path) -> io::Result<&str> {
    path.to_str()
        .ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

pub(super) fn controller(helper: &str, root: &str) -> io::Result<()> {
    let mut go = [0];
    io::stdin().read_exact(&mut go)?;
    assert_eq!(go, [1]);
    let controller_probe = classify()?.json();
    let root = Path::new(root);
    let ns = namespace(root);
    let ns = text(&ns)?;
    let generation = checked(invoke(helper, &["independent-generation", ns, NS])?)?;
    assert_eq!(generation["namespace"], NS);
    let incarnation = generation["incarnation"].as_str().expect("incarnation");
    let operation = "11".repeat(16);
    let digest = "22".repeat(32);
    let mut args = [
        "independent-owner",
        ns,
        NS,
        SID,
        incarnation,
        &operation,
        &digest,
        "65536",
        CLAIM_MS,
    ];
    // An internal owner invocation is not a placement escape hatch. No proof
    // is supplied; the actual placement check must reject it first.
    let direct = invoke(helper, &args)?;
    let denied = String::from_utf8_lossy(&direct.stderr);
    assert!(
        !direct.status.success(),
        "internal owner unexpectedly succeeded"
    );
    #[cfg(windows)]
    assert!(
        denied.contains("residual_job"),
        "internal placement: {denied}"
    );
    #[cfg(target_os = "linux")]
    assert!(
        denied.contains("not a detached session leader"),
        "internal placement: {denied}"
    );
    assert!(!Path::new(ns).join(SID).exists());

    args[0] = "independent-prepare";
    let prepared = invoke(helper, &args)?;
    let success = prepared.status.success();
    let receipt = if success {
        checked(prepared)?
    } else {
        json!({"error": String::from_utf8_lossy(&prepared.stderr), "exit": prepared.status.code()})
    };
    let observation = checked(invoke(helper, &["independent-inspect", ns, NS, SID])?)?;
    let report = json!({
        "probe": controller_probe,
        "generation": generation,
        "success": success,
        "receipt": receipt,
        "observation": observation
    });
    // Publish only after the helper has exited and the real record is read.
    fs::write(
        root.join("report.tmp"),
        serde_json::to_vec(&report).map_err(io::Error::other)?,
    )?;
    fs::rename(root.join("report.tmp"), root.join("report.json"))?;
    // The parent retains the gate and terminates this controller. EOF or an
    // unsolicited byte is a fixture failure, not a successful controller exit.
    io::stdin().read_exact(&mut go)?;
    Err(io::Error::other(format!(
        "controller gate unexpectedly released: {}",
        go[0]
    )))
}

pub(super) fn run(helper: &str, root: &str) -> io::Result<()> {
    let policy = Policy::from_env()?;
    let obs = classify()?;
    println!(
        "PLACEMENT policy={} observation={} reason={} os_code={:?}",
        policy.as_str(),
        obs.placement(),
        obs.reason(),
        obs.os_code()
    );
    #[cfg(windows)]
    let modes = match (obs, policy) {
        (Observation::OutsideJobs, _) => ["allowed", "restrictive", "mixed"],
        (Observation::BreakawayDenied | Observation::ResidualJob, Policy::AllowRestricted) => {
            println!(
                "PLACEMENT allow-restricted: replacing allowed survival trial with ambient residual_job refusal"
            );
            ["ambient", "restrictive", "mixed"]
        }
        (Observation::BreakawayDenied | Observation::ResidualJob, Policy::RequireIndependent) => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "Windows independent placement is restricted ({}) under {POLICY_ENV}=require-independent",
                    obs.reason()
                ),
            ));
        }
    };
    #[cfg(target_os = "linux")]
    let modes = ["detached"];
    let root = Path::new(root);
    super::private_root::create_test_root(root, true)?;
    let root = root.canonicalize()?;
    println!("PLACEMENT fixture root {}", root.display());
    let digest = format!("{:x}", Sha256::digest(fs::read(helper)?));
    for wave in 0..2 {
        for mode in modes {
            let case = root.join(format!("{wave}-{}", &mode[..1]));
            super::private_root::create_test_root(&case, true)?;
            super::private_root::create_test_root(&namespace(&case), true)?;
            #[cfg(target_os = "linux")]
            assert!(
                text(&namespace(&case).join(SID).join("socket"))?.len() < 108,
                "placement fixture needs a short private temp path"
            );
            println!("PLACEMENT wave={wave} mode={mode}");
            trial(helper, &case, mode, &digest)?;
        }
    }
    fs::remove_dir_all(root)
}

fn trial(helper: &str, root: &Path, mode: &str, digest: &str) -> io::Result<()> {
    let mut cmd = command(std::env::current_exe()?);
    cmd.args(["placement-controller", helper, text(root)?])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    #[cfg(windows)]
    let mut child = win::spawn_controller(&mut cmd, mode)?;
    #[cfg(target_os = "linux")]
    let mut child = Controller(cmd.spawn()?);
    let pid = child.0.id();
    #[cfg(windows)]
    let jobs = win::Jobs::assign(&child.0, mode)?;
    #[cfg(windows)]
    jobs.expect_member(Some(pid), "before")?;
    child
        .0
        .stdin
        .as_mut()
        .expect("controller gate")
        .write_all(&[1])?;
    let until = Instant::now() + Duration::from_secs(15);
    let path = root.join("report.json");
    while !path.is_file() {
        if let Some(exit) = child.0.try_wait()? {
            return Err(io::Error::other(format!("{mode} controller exited {exit}")));
        }
        if Instant::now() >= until {
            return Err(io::Error::other(format!(
                "{mode} controller report timeout"
            )));
        }
        thread::sleep(Duration::from_millis(20));
    }
    let report: Value = serde_json::from_slice(&fs::read(path)?).map_err(io::Error::other)?;
    #[cfg(target_os = "linux")]
    let expected_probe = Observation::LinuxReference.json();
    #[cfg(windows)]
    let expected_probe = match mode {
        "allowed" => Observation::OutsideJobs.json(),
        "restrictive" => Observation::BreakawayDenied.json(),
        "mixed" | "ambient" => Observation::ResidualJob.json(),
        _ => return Err(io::ErrorKind::InvalidInput.into()),
    };
    assert_eq!(
        report["probe"], expected_probe,
        "{mode} controller classifier mismatch"
    );
    assert_eq!(report["generation"]["artifact"], digest);
    let obs = &report["observation"];
    let record = &obs["record"];
    assert_eq!(record["anchor"]["artifact"], digest);
    assert_eq!(
        record["anchor"]["ids"],
        json!([NS, SID, report["generation"]["incarnation"]])
    );
    #[cfg(windows)]
    jobs.expect_member(Some(pid), "after")?;
    let success = mode == "allowed" || mode == "detached";
    assert_eq!(
        report["success"], success,
        "{mode}: {}",
        report["receipt"]["error"]
    );
    if !success {
        let error = report["receipt"]["error"].as_str().expect("prepare error");
        if matches!(mode, "mixed" | "ambient") {
            assert!(error.contains("residual_job"), "{error}");
            assert!(!error.contains("rollback unconfirmed"), "{error}");
        } else {
            assert!(
                error.contains("code: 5,") && error.contains("PermissionDenied"),
                "{error}"
            );
        }
        assert_eq!(record["phase"], "reserved");
        let fields = record.as_object().expect("record object");
        assert_eq!(fields.get("owner"), Some(&Value::Null));
        assert_eq!(fields.get("endpoint"), Some(&Value::Null));
        assert_eq!(obs["lifetime_locked"], false);
        let ns = namespace(root);
        let census = checked(invoke(helper, &["independent-admission", text(&ns)?, NS])?)?;
        assert_eq!(census["capacity"]["resident"], 1);
        assert_eq!(census["capacity"]["unlocked_debt"], 1);
        assert_eq!(census["capacity"]["bytes"], 65536);
        child.require_live()?;
        #[cfg(windows)]
        jobs.terminate()?;
        #[cfg(target_os = "linux")]
        child.0.kill()?;
        child.observe_death()?;
        #[cfg(windows)]
        jobs.expect_member(None, "terminated")?;
        println!(
            "PLACEMENT {mode} controller={pid} denied, original reserved debt retained: {error}"
        );
        return Ok(());
    }
    assert_eq!(&report["receipt"], obs);
    assert_eq!(record["phase"], "prepared");
    assert_eq!(obs["lifetime_locked"], true);
    let owner_pid = u32::try_from(record["owner"]["pid"].as_u64().expect("owner pid"))
        .map_err(io::Error::other)?;
    let identity = record["owner"]["identity"]
        .as_str()
        .expect("owner identity");
    let witness = OwnerWitness::pin(owner_pid, identity)?;
    let ns = namespace(root);
    let census = checked(invoke(helper, &["independent-admission", text(&ns)?, NS])?)?;
    assert_eq!(census["capacity"]["resident"], 1);
    assert_eq!(census["capacity"]["locked"], 1);
    assert_eq!(census["capacity"]["bytes"], 65536);
    // Terminate the enclosing Job(s), not the detached owner. Observe the
    // controller exit and empty Job membership before closing the handles.
    child.require_live()?;
    #[cfg(windows)]
    jobs.terminate()?;
    #[cfg(target_os = "linux")]
    child.0.kill()?;
    child.observe_death()?;
    #[cfg(windows)]
    {
        jobs.expect_member(None, "terminated")?;
        drop(jobs);
    }
    witness.live()?;
    assert_eq!(sub_native::startup::vm_identity(owner_pid)?, identity);
    let incarnation = report["generation"]["incarnation"]
        .as_str()
        .expect("incarnation");
    let recovered = checked(invoke(
        helper,
        &["independent-resolve", text(&ns)?, NS, SID, incarnation],
    )?)?;
    assert_eq!(&recovered, obs);
    println!(
        "PLACEMENT {mode} controller={pid} owner={owner_pid} identity={identity} survived controller death and resolved exactly"
    );
    witness.exited()?;
    println!("PLACEMENT {mode} owner={owner_pid} OS exit observed");
    let final_obs = checked(invoke(
        helper,
        &["independent-inspect", text(&ns)?, NS, SID],
    )?)?;
    assert_eq!(final_obs["record"]["anchor"], record["anchor"]);
    assert_eq!(final_obs["record"]["owner"], record["owner"]);
    assert_eq!(final_obs["record"]["phase"], "never_started");
    assert_eq!(final_obs["lifetime_locked"], false);
    assert!(!ns.join(SID).join("credential").exists());
    let census = checked(invoke(helper, &["independent-admission", text(&ns)?, NS])?)?;
    assert_eq!(census["capacity"]["resident"], 0);
    assert_eq!(census["capacity"]["bytes"], 0);
    println!(
        "PLACEMENT {mode} owner={owner_pid} exit observed, negative settlement and credential retirement confirmed"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
struct OwnerWitness(std::os::fd::OwnedFd);
#[cfg(target_os = "linux")]
impl OwnerWitness {
    fn pin(pid: u32, identity: &str) -> io::Result<Self> {
        use rustix::process::{Pid, PidfdFlags, getsid, pidfd_open};
        let raw = i32::try_from(pid).map_err(io::Error::other)?;
        let process = Pid::from_raw(raw).ok_or(io::ErrorKind::InvalidInput)?;
        let witness = Self(pidfd_open(process, PidfdFlags::empty())?);
        witness.live()?;
        assert_eq!(sub_native::startup::vm_identity(pid)?, identity);
        assert_eq!(getsid(Some(process))?, process);
        Ok(witness)
    }
    fn ready(&self, seconds: i64) -> io::Result<bool> {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        let mut fds = [PollFd::new(&self.0, PollFlags::IN)];
        let limit = Timespec {
            tv_sec: seconds,
            tv_nsec: 0,
        };
        let count = poll(&mut fds, Some(&limit))?;
        if count == 0 {
            return Ok(false);
        }
        assert!(fds[0].revents().contains(PollFlags::IN));
        Ok(true)
    }
    fn live(&self) -> io::Result<()> {
        assert!(!self.ready(0)?, "detached owner already exited");
        Ok(())
    }
    fn exited(&self) -> io::Result<()> {
        assert!(self.ready(15)?, "detached owner did not expire");
        Ok(())
    }
}

#[cfg(windows)]
use win::OwnerWitness;
#[cfg(windows)]
mod win {
    use super::*;
    use std::{
        fs::OpenOptions,
        os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle},
        ptr::null_mut,
    };
    use windows_spawn::{Command as WinCommand, CreationFlags, Job, SpawnOptions, SuspendedChild};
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
    fn in_job(handle: HANDLE) -> io::Result<bool> {
        let mut member = 0;
        // SAFETY: borrowed handle stays valid; output is writable.
        check(unsafe { IsProcessInJob(handle, null_mut(), &mut member) })?;
        Ok(member != 0)
    }

    fn probe_command(exe: &Path, cwd: &Path) -> io::Result<WinCommand> {
        let (reader, _writer) = io::pipe()?;
        let mut cmd = WinCommand::new(exe);
        cmd.args(["noop"])
            .current_dir(cwd)
            .env_clear()
            .stdin(std::fs::File::from(OwnedHandle::from(reader)))
            .stdout(OpenOptions::new().write(true).open("NUL")?)
            .stderr(OpenOptions::new().write(true).open("NUL")?);
        if let Some(root) = std::env::var_os("SystemRoot") {
            cmd.env("SystemRoot", root);
        }
        Ok(cmd)
    }

    fn stop_suspended(suspended: SuspendedChild) -> io::Result<bool> {
        let member = in_job(suspended.as_handle().as_raw_handle());
        let witness = suspended.as_handle().try_clone_to_owned()?;
        drop(suspended);
        // SAFETY: independently owned handle to the exact suspended process.
        if unsafe { WaitForSingleObject(witness.as_raw_handle(), 5000) } != WAIT_OBJECT_0 {
            return Err(io::Error::other(
                "suspended placement probe rollback unconfirmed",
            ));
        }
        member
    }

    pub(super) fn classify() -> io::Result<Observation> {
        let exe = std::env::current_exe()?;
        let cwd = std::env::temp_dir();
        // SAFETY: GetCurrentProcess returns a borrowed pseudo-handle.
        let parent_in_job = in_job(unsafe { GetCurrentProcess() })?;
        let flags = CreationFlags::BREAKAWAY_FROM_JOB
            | CreationFlags::DETACHED_PROCESS
            | CreationFlags::NEW_PROCESS_GROUP;
        let mut cmd = probe_command(&exe, &cwd)?;
        match cmd.spawn_suspended_with(SpawnOptions::new().creation_flags(flags)) {
            Ok(suspended) => {
                let child_in_job = stop_suspended(suspended)?;
                if !child_in_job {
                    Ok(Observation::OutsideJobs)
                } else if parent_in_job {
                    Ok(Observation::ResidualJob)
                } else {
                    Err(io::Error::other(
                        "probe child retained Job membership despite outside-Job parent",
                    ))
                }
            }
            Err(e) if parent_in_job && e.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) => {
                let control_flags =
                    CreationFlags::DETACHED_PROCESS | CreationFlags::NEW_PROCESS_GROUP;
                let mut control = probe_command(&exe, &cwd)?;
                let suspended = control
                    .spawn_suspended_with(SpawnOptions::new().creation_flags(control_flags))?;
                let control_in_job = stop_suspended(suspended)?;
                if !control_in_job {
                    return Err(io::Error::other(
                        "control launch outside Jobs contradicts breakaway access denial",
                    ));
                }
                Ok(Observation::BreakawayDenied)
            }
            Err(e) => Err(e),
        }
    }

    pub(super) fn spawn_controller(cmd: &mut Command, mode: &str) -> io::Result<Controller> {
        use std::os::windows::process::CommandExt;
        // SAFETY: GetCurrentProcess returns a borrowed pseudo-handle.
        let parent_in_job = in_job(unsafe { GetCurrentProcess() })?;
        match mode {
            "allowed" => {
                let child = if parent_in_job {
                    cmd.creation_flags(DETACHED_PROCESS | CREATE_BREAKAWAY_FROM_JOB)
                        .spawn()?
                } else {
                    cmd.spawn()?
                };
                let controller = Controller(child);
                if in_job(controller.0.as_raw_handle())? {
                    return Err(io::Error::other(
                        "allowed controller retained enclosing Job despite supported placement",
                    ));
                }
                Ok(controller)
            }
            "ambient" => {
                if !parent_in_job {
                    return Err(io::Error::other(
                        "ambient trial selected when parent is outside all Jobs",
                    ));
                }
                cmd.creation_flags(DETACHED_PROCESS | CREATE_BREAKAWAY_FROM_JOB);
                let child = match cmd.spawn() {
                    Ok(child) => child,
                    Err(e) if e.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) => {
                        cmd.creation_flags(DETACHED_PROCESS).spawn()?
                    }
                    Err(e) => return Err(e),
                };
                let controller = Controller(child);
                if !in_job(controller.0.as_raw_handle())? {
                    return Err(io::Error::other(
                        "ambient controller unexpectedly escaped enclosing Job",
                    ));
                }
                Ok(controller)
            }
            "restrictive" | "mixed" => Ok(Controller(cmd.spawn()?)),
            _ => Err(io::ErrorKind::InvalidInput.into()),
        }
    }
    // Deliberately distinguish our TerminateJobObject result from EOF, a
    // helper error or a generic nonzero exit. No product exit-code contract.
    pub(super) const CONTROLLER_EXIT: i32 = 73;

    pub(super) struct Jobs(Vec<Job>);
    impl Jobs {
        pub(super) fn assign(child: &Child, mode: &str) -> io::Result<Self> {
            let policies: &[bool] = match mode {
                "allowed" | "ambient" => &[true],
                "restrictive" => &[false],
                "mixed" => &[false, true],
                _ => return Err(io::ErrorKind::InvalidInput.into()),
            };
            let mut jobs = Vec::new();
            for &allows in policies {
                let job = Job::create()?;
                let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
                limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                    | if allows {
                        JOB_OBJECT_LIMIT_BREAKAWAY_OK
                    } else {
                        0
                    };
                // SAFETY: new private Job, correct structure and live child handle.
                check(unsafe {
                    SetInformationJobObject(
                        job.as_handle().as_raw_handle(),
                        JobObjectExtendedLimitInformation,
                        (&raw const limits).cast(),
                        std::mem::size_of_val(&limits) as u32,
                    )
                })?;
                check(unsafe {
                    AssignProcessToJobObject(job.as_handle().as_raw_handle(), child.as_raw_handle())
                })?;
                jobs.push(job);
            }
            Ok(Self(jobs))
        }
        pub(super) fn terminate(&self) -> io::Result<()> {
            // Only the private outer Job created for this trial is targeted.
            // Its child Job (if any) is also contained by that outer Job.
            let outer = self.0.first().expect("private outer Job");
            // SAFETY: live owned Job handle; exit code belongs to this fixture.
            check(unsafe {
                TerminateJobObject(outer.as_handle().as_raw_handle(), CONTROLLER_EXIT as u32)
            })
        }
        pub(super) fn expect_member(&self, pid: Option<u32>, phase: &str) -> io::Result<()> {
            #[repr(C)]
            struct Ids {
                assigned: u32,
                listed: u32,
                pids: [usize; 32],
            }
            let expected = u32::from(pid.is_some());
            for (index, job) in self.0.iter().enumerate() {
                let until = Instant::now() + Duration::from_secs(2);
                loop {
                    let mut ids = Ids {
                        assigned: 0,
                        listed: 0,
                        pids: [0; 32],
                    };
                    let mut counts = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
                    // SAFETY: both output structures are sized and aligned for these classes.
                    check(unsafe {
                        QueryInformationJobObject(
                            job.as_handle().as_raw_handle(),
                            JobObjectBasicProcessIdList,
                            (&raw mut ids).cast(),
                            std::mem::size_of_val(&ids) as u32,
                            null_mut(),
                        )
                    })?;
                    check(unsafe {
                        QueryInformationJobObject(
                            job.as_handle().as_raw_handle(),
                            JobObjectBasicAccountingInformation,
                            (&raw mut counts).cast(),
                            std::mem::size_of_val(&counts) as u32,
                            null_mut(),
                        )
                    })?;
                    if ids.assigned == expected
                        && ids.listed == expected
                        && pid.is_none_or(|pid| ids.pids[0] == pid as usize)
                        && counts.ActiveProcesses == expected
                    {
                        println!(
                            "PLACEMENT Job {index} {phase}: controller={pid:?}, active={expected}"
                        );
                        break;
                    }
                    if Instant::now() >= until {
                        return Err(io::Error::other(format!(
                            "Job {index} {phase}: assigned={} active={} pids={:?}, expected {pid:?}",
                            ids.assigned,
                            counts.ActiveProcesses,
                            &ids.pids[..(ids.listed as usize).min(ids.pids.len())]
                        )));
                    }
                    thread::sleep(Duration::from_millis(20));
                }
            }
            Ok(())
        }
    }
    pub(super) struct OwnerWitness(OwnedHandle);
    impl OwnerWitness {
        pub(super) fn pin(pid: u32, identity: &str) -> io::Result<Self> {
            // SAFETY: transfer the exact live process handle once, never kill by PID.
            let raw = unsafe {
                OpenProcess(
                    PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
                    0,
                    pid,
                )
            };
            if raw.is_null() {
                return Err(io::Error::last_os_error());
            }
            let witness = Self(unsafe { OwnedHandle::from_raw_handle(raw) });
            witness.live()?;
            assert_eq!(sub_native::startup::vm_identity(pid)?, identity);
            assert!(
                !in_job(witness.0.as_raw_handle())?,
                "owner remains in an enclosing Job"
            );
            Ok(witness)
        }
        pub(super) fn live(&self) -> io::Result<()> {
            // SAFETY: retained process handle stays live during wait.
            if unsafe { WaitForSingleObject(self.0.as_raw_handle(), 0) } != WAIT_TIMEOUT {
                return Err(io::Error::other(
                    "detached owner already exited or wait failed",
                ));
            }
            Ok(())
        }
        pub(super) fn exited(&self) -> io::Result<()> {
            // SAFETY: retained process handle stays live during wait.
            if unsafe { WaitForSingleObject(self.0.as_raw_handle(), 15_000) } != WAIT_OBJECT_0 {
                return Err(io::Error::other("detached owner exit was not observed"));
            }
            Ok(())
        }
    }
}
