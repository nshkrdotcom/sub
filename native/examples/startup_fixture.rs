//! Independent bounded startup witness, never installed as the Sub helper.
#[path = "support/application.rs"]
mod application;
#[path = "support/child.rs"]
mod child;
#[cfg(windows)]
use sub_custody::windows_create as creation;
mod bootstrap;
#[path = "support/marker.rs"]
mod marker;
#[path = "support/placement.rs"]
mod placement;
#[path = "support/private_root.rs"]
mod private_root;
#[path = "support/workload.rs"]
mod workload;
use std::{
    env,
    fs::OpenOptions,
    io::{self, Read, Write},
    time::Duration,
};
fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [mode, port, token, flag] if mode == "held-command" && flag == "--await-receipt" => {
            let addr = (
                std::net::Ipv4Addr::LOCALHOST,
                port.parse::<u16>().map_err(io::Error::other)?,
            );
            let mut control = std::net::TcpStream::connect(addr)?;
            control.set_read_timeout(Some(Duration::from_secs(10)))?;
            control.write_all(token.as_bytes())?;
            let mut byte = [0];
            control.read_exact(&mut byte)?;
            if byte != *b"e" {
                return Err(io::ErrorKind::InvalidData.into());
            }
            // Close both writers while the process remains held on the independent socket.
            #[cfg(unix)]
            unsafe {
                libc::close(1);
                libc::close(2);
            }
            #[cfg(windows)]
            {
                use std::os::windows::io::{AsRawHandle, FromRawHandle};
                let out = io::stdout().as_raw_handle();
                let err = io::stderr().as_raw_handle();
                unsafe {
                    drop(std::fs::File::from_raw_handle(out));
                    if err != out {
                        drop(std::fs::File::from_raw_handle(err));
                    }
                }
            }
            control.write_all(b"eof")?;
            control.read_exact(&mut byte)?;
            return if byte == *b"x" {
                Ok(())
            } else {
                Err(io::ErrorKind::InvalidData.into())
            };
        }
        [mode, path] if mode == "bootstrap-read" || mode == "bootstrap-descendant" => {
            return bootstrap::consume(std::path::Path::new(path), mode == "bootstrap-descendant");
        }
        [mode, path] if mode == "bootstrap-close" => {
            return bootstrap::early_close(std::path::Path::new(path));
        }
        [mode, path] if mode == "bootstrap-absent" => {
            return bootstrap::absent(std::path::Path::new(path));
        }
        [mode, path, ready] if mode == "bootstrap-mid-close" => {
            return bootstrap::close_midrecord(
                std::path::Path::new(path),
                std::path::Path::new(ready),
            );
        }
        [mode, report] if mode == "bootstrap-descendant-probe" => {
            return bootstrap::descendant_probe(std::path::Path::new(report));
        }
        [mode, marker, token] if mode == "application" => return application::serve(marker, token),
        [mode, path, bytes, ms] if mode == "wait-marker" => {
            let timeout = ms.parse::<u64>().map_err(io::Error::other)?;
            if timeout > 35_000 {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            return marker::wait(
                std::path::Path::new(path),
                bytes.parse().map_err(io::Error::other)?,
                Duration::from_millis(timeout),
            );
        }
        [mode] if mode == "run-copy" || mode == "run-copy-ok" => {
            io::stderr().write_all(&vec![0xab; 300_000])?;
            let mut input = io::stdin().lock();
            let mut output = io::stdout().lock();
            let mut block = [0; 16384];
            loop {
                let n = input.read(&mut block)?;
                if n == 0 {
                    std::process::exit(if mode == "run-copy" { 7 } else { 0 });
                }
                output.write_all(&block[..n])?;
                output.flush()?;
            }
        }
        [mode] if mode == "run-duplex" => {
            let mut data = vec![0; 65537];
            io::stdin().read_exact(&mut data)?;
            io::stderr().write_all(&vec![0xab; 300_000])?;
            io::stdin().read_to_end(&mut data)?;
            io::stdout().write_all(&data)?;
            io::stdout().flush()?;
            std::process::exit(7);
        }
        [mode, ready, gate] if mode == "run-gate" => {
            std::fs::write(ready, b"ready")?;
            marker::wait(std::path::Path::new(gate), 1, Duration::from_secs(35))?;
            io::stdout().write_all(b"x")?;
            io::stdout().flush()?;
            return marker::wait(
                std::path::Path::new(&format!("{gate}.finish")),
                1,
                Duration::from_secs(35),
            );
        }
        [mode] if mode == "run-wait" => workload::await_termination(90),
        [mode] if mode == "run-eof" => {
            let mut byte = [0];
            if io::stdin().read(&mut byte)? != 0 {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            return Ok(());
        }
        [mode, gate, ready] if mode == "detached-diagnostics" => {
            marker::wait(std::path::Path::new(gate), 1, Duration::from_secs(35))?;
            for i in 0..16 {
                io::stderr().write_all(&[i; 65_536])?;
            }
            io::stderr().flush()?;
            std::fs::write(ready, b"ready")?;
            // Bound the fixture even if a test fails before reclaim.
            return marker::wait(
                std::path::Path::new(&format!("{gate}.finish")),
                1,
                Duration::from_secs(35),
            );
        }
        [mode] if mode == "noop" => return Ok(()),
        [mode, path] if mode == "private-check" => {
            private_root::check_test_object(std::path::Path::new(path))?;
            return writeln!(
                io::stdout(),
                "{}",
                serde_json::json!({"schema":"sub.fixture.private-object/1",
                "path":path,"private_owner_and_access":true,"plain_object":true})
            );
        }
        [mode, left, right, flag] if mode == "same-object" && flag == "--await-receipt" => {
            let same = same_object(left, right)?;
            let mut out = io::stdout().lock();
            writeln!(out, "{}", if same { "same" } else { "different" })?;
            out.flush()?;
            drop(out);
            return witness_receipt(Duration::from_secs(5));
        }
        [mode] if mode == "independent-placement" => return placement::probe(false),
        [mode, flag] if mode == "independent-placement" && flag == "--await-receipt" => {
            return placement::probe(true);
        }
        [mode, helper, ns_path, ns, flag]
            if mode == "placement-admission" && flag == "--await-receipt" =>
        {
            return placement::admission_relay(helper, ns_path, ns);
        }
        [mode, flag] if mode == "placement-relay-regression" && flag == "--await-receipt" => {
            return placement::relay_regression();
        }
        [mode, path, _ns] if mode == "independent-admission" => {
            return match std::path::Path::new(path)
                .file_name()
                .and_then(|n| n.to_str())
            {
                Some("fault-valid") => writeln!(
                    io::stdout(),
                    "{{\"schema\":1,\"limits\":{{}},\"capacity\":{{}}}}"
                ),
                Some("fault-oversize") => {
                    io::stdout().write_all(&[b'x'; 16_384])?;
                    io::stdout().flush()
                }
                Some("fault-stderr-oversize") => {
                    io::stderr().write_all(&[b'x'; 16_384])?;
                    io::stderr().flush()
                }
                Some("fault-stall") => workload::await_termination(20),
                Some("fault-malformed") => writeln!(io::stdout(), "not JSON"),
                Some("fault-schema") => writeln!(io::stdout(), "{{\"schema\":0}}"),
                Some("fault-exit") => Err(io::Error::other("injected admission failure")),
                _ => Err(io::ErrorKind::InvalidInput.into()),
            };
        }
        _ => (),
    }
    if let [mode, path] = args.as_slice()
        && mode == "private-dir"
    {
        return private_root::create_test_root(std::path::Path::new(path), true);
    }
    // Create a whole admission fixture in one invocation even at the record limit.
    #[cfg(windows)]
    if let [mode, root, phase, ids @ ..] = args.as_slice()
        && mode == "owned-records"
    {
        for id in ids {
            let dir = std::path::Path::new(root).join(id);
            creation::create_directory(&dir)?;
            creation::create_file(&dir.join("life"), true, true)?;
            if phase == "reserved" {
                creation::create_file(&dir.join("credential"), true, true)?;
            }
        }
        return Ok(());
    }
    if let [mode, helper, path] = args.as_slice() {
        match mode.as_str() {
            "placement" => return placement::run(helper, path),
            "placement-controller" => return placement::controller(helper, path),
            "composition-placement" => return placement::composition_refusal(helper, path),
            "composition-placement-controller" => {
                return placement::composition_refusal_controller(helper, path);
            }
            _ => (),
        }
    }
    // A final result can outlive the client. Wait for its owner before
    // deleting any test namespace, including on Unix where unlink would work.
    if let [mode, paths @ ..] = args.as_slice()
        && mode == "wait-retired"
        && !paths.is_empty()
    {
        let paths = paths.to_vec();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let result = (|| {
                for path in paths {
                    for dir in std::fs::read_dir(path)? {
                        let dir = dir?;
                        if dir.file_type()?.is_dir() {
                            let life = OpenOptions::new()
                                .read(true)
                                .write(true)
                                .open(dir.path().join("life"))?;
                            life.lock()?;
                            #[cfg(windows)]
                            placement::wait_retired(&dir.path())?;
                        }
                    }
                }
                Ok(())
            })();
            let _ = tx.send(result);
        });
        return rx
            .recv_timeout(Duration::from_secs(12))
            .map_err(io::Error::other)?;
    }
    if let [mode, pid] = args.as_slice()
        && matches!(mode.as_str(), "watch" | "kill")
    {
        let pid = pid.parse::<u32>().map_err(io::Error::other)?;
        return watch(pid, mode == "kill");
    }
    if let [mode, pid] = args.as_slice()
        && mode == "watch-retention"
    {
        return watch_limit(pid.parse::<u32>().map_err(io::Error::other)?, false, 90_000);
    }
    if let [mode, pid] = args.as_slice()
        && mode == "watch-command"
    {
        return watch_command(pid.parse::<u32>().map_err(io::Error::other)?);
    }
    if let [mode, fault] = args.as_slice()
        && mode == "transport"
    {
        return transport(fault);
    }
    if args == ["vm"] {
        io::stdout().write_all(b"ready\n")?;
        io::stdout().flush()?;
        io::stdin().read_exact(&mut [0])?;
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    if args == ["orphan-parent"] {
        // Deliberately leave the leaf and its inherited gate to the subreaper.
        std::process::Command::new(env::current_exe()?)
            .arg("orphan-leaf")
            .spawn()?;
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    if args == ["orphan-leaf"] {
        io::stdout().write_all(&std::process::id().to_ne_bytes())?;
        io::stdout().flush()?;
        return match io::stdin().read(&mut [0])? {
            0 => Ok(()),
            _ => Err(io::ErrorKind::InvalidData.into()),
        };
    }
    let [mode, marker] = args.as_slice() else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Console::GetConsoleWindow;
        // SAFETY: this query takes no handles and has no side effects.
        if !unsafe { GetConsoleWindow() }.is_null() {
            return Err(io::Error::other("pipe workload has an attached console"));
        }
    }
    if mode == "release-hold" {
        // Only the original workload knows the token. Publish it after the
        // external runner has pinned both processes, even on coarse PID clocks.
        let gate = std::path::PathBuf::from(format!("{marker}.pinned"));
        marker::wait(&gate, 0, Duration::from_secs(35))?;
    }
    let token = env::var("SUB_STARTUP_TOKEN").map_err(io::Error::other)?;
    let line = |pid| format!("{pid} {token}\n");
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(marker)?
        .write_all(line(std::process::id()).as_bytes())?;
    #[cfg(target_os = "linux")]
    if matches!(mode.as_str(), "group-leader" | "group-child") {
        return signal_witness(mode, marker);
    }
    #[cfg(target_os = "linux")]
    if mode == "orphan-root" {
        orphan_burst()?;
        std::fs::write(format!("{marker}.ready"), b"ready")?;
        marker::wait(
            format!("{marker}.release").as_ref(),
            0,
            Duration::from_secs(20),
        )?;
        std::process::exit(42);
    }
    if mode == "linger" {
        // Finite independent witness: inherited output held after root exit.
        let release = format!("{marker}.release");
        return marker::wait(release.as_ref(), 0, Duration::from_secs(20));
    }
    if mode == "descendant" {
        let ready = format!("{marker}.descendant");
        let mut command = std::process::Command::new(env::current_exe()?);
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            use windows_sys::Win32::System::Threading::DETACHED_PROCESS;
            // This is our own drain witness, not a restriction on arbitrary descendants.
            command.creation_flags(DETACHED_PROCESS);
        }
        let mut child = command.args(["linger", &ready]).spawn()?;
        let expected = line(child.id());
        if marker::wait(
            ready.as_ref(),
            expected.len() as u64,
            Duration::from_secs(2),
        )
        .is_ok()
            && std::fs::read_to_string(&ready).is_ok_and(|actual| actual == expected)
        {
            // Intentionally exit before the child, as the drain witness.
            std::process::exit(42);
        }
        child::terminate_owned_child(&mut child)?;
        return Err(io::Error::other("descendant did not become ready"));
    }
    if mode == "pulse" {
        // Periodic output is the stimulus for the idle deadline. A missed
        // tick never shortens the requested interval between two outputs.
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(async {
                let mut pulses = tokio::time::interval(Duration::from_millis(100));
                pulses.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                for _ in 0..5 {
                    pulses.tick().await;
                    io::stdout().write_all(b"p")?;
                    io::stdout().flush()?;
                }
                Ok::<_, io::Error>(())
            })?;
        workload::await_termination(20);
    }
    if matches!(mode.as_str(), "dialogue" | "dialogue_hold_after_eof") {
        // Two exact binary exchanges with a positive half-close witness.
        // Each progress line follows both flushed outputs, not just acceptance.
        for stage in 1..=2 {
            let mut data = [0; 256];
            io::stdin().read_exact(&mut data)?;
            io::stdout().write_all(&data)?;
            io::stdout().flush()?;
            io::stderr().write_all(&data)?;
            io::stderr().flush()?;
            let mut progress = OpenOptions::new()
                .create(true)
                .append(true)
                .open(format!("{marker}.progress"))?;
            writeln!(progress, "{stage}")?;
            progress.flush()?;
        }
        if io::stdin().read(&mut [0])? != 0 {
            return Err(io::Error::other("unexpected input after two exchanges"));
        }
        if mode == "dialogue_hold_after_eof" {
            // Hold the same live root after actual EOF until a fresh VM has
            // observed closed input. A failed harness cannot hold it forever.
            let mut eof = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(format!("{marker}.eof"))?;
            writeln!(eof, "{}", std::process::id())?;
            eof.flush()?;
            drop(eof);
            let release = format!("{marker}.release");
            marker::wait(release.as_ref(), 0, Duration::from_secs(30))?;
        }
        std::process::exit(42);
    }
    if mode == "both_stream_pressure" {
        return both_stream_pressure(marker);
    }
    if mode == "gated_echo" {
        // Withhold reads until the replacement VM has reconciled the close
        // barrier. Bound input and runtime even if either controller fails.
        let _guard = workload::watchdog(40);
        let release = format!("{marker}.read-go");
        marker::wait(release.as_ref(), 0, Duration::from_secs(30))?;
        let mut data = Vec::new();
        io::stdin().take(4 * 65_536 + 1).read_to_end(&mut data)?;
        if data.is_empty() || data.len() > 4 * 65_536 {
            return Err(io::Error::other("gated input exceeded fixture bound"));
        }
        // An actual EOF is required before either output is emitted.
        io::stdout().write_all(&data)?;
        io::stdout().flush()?;
        io::stderr().write_all(&data)?;
        io::stderr().flush()?;
        std::process::exit(42);
    }
    if mode == "echo" {
        let mut data = Vec::new();
        io::stdin().take(128 * 1024).read_to_end(&mut data)?;
        io::stdout().write_all(&data)?;
        io::stdout().flush()?;
        io::stderr().write_all(b"\x00\xff\r\nerr")?;
        io::stderr().flush()?;
        std::process::exit(42);
    }
    if mode == "burst" || mode == "flood" || mode == "small_burst" {
        let chunk = [0xa5; 16 * 1024];
        for _ in 0..if mode == "small_burst" { 1 } else { 128 } {
            io::stdout().write_all(&chunk)?;
        }
        io::stdout().flush()?;
        if mode != "flood" {
            std::process::exit(42);
        }
        workload::await_termination(20);
    }
    if mode == "exit" {
        std::process::exit(42);
    }
    if !matches!(mode.as_str(), "hold" | "release-hold") {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // Ignore stdin (including EOF) and bound even an orphaned test workload.
    // The release witness must observe VM-death cleanup well before 60 seconds.
    let seconds = if mode == "release-hold" { 60 } else { 20 };
    workload::await_termination(seconds)
}

// The controller must first witness exactly half of its bounded retention
// budget on each stream. Then independent writers attempt much more than a
// pipe can retain, without the controller issuing read credit or ACK.
fn both_stream_pressure(marker: &str) -> io::Result<()> {
    // Even if the test driver disappears, this fixture cannot live forever.
    let _guard = workload::watchdog(35);
    io::stdout().write_all(&[0x61; 32 * 1024])?;
    io::stdout().flush()?;
    io::stderr().write_all(&[0x62; 32 * 1024])?;
    io::stderr().flush()?;
    pressure_marker(marker, "seeded", 32 * 1024)?;
    let release = format!("{marker}.output-go");
    marker::wait(release.as_ref(), 0, Duration::from_secs(15))?;
    let stdout_marker = marker.to_owned();
    let stdout = std::thread::spawn(move || {
        pressure_write(&stdout_marker, "stdout", io::stdout().lock(), 0xa5)
    });
    let stderr = pressure_write(marker, "stderr", io::stderr().lock(), 0x5a);
    stdout
        .join()
        .map_err(|_| io::Error::other("stdout writer panicked"))??;
    stderr
}

fn pressure_marker(marker: &str, stage: &str, bytes: usize) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(format!("{marker}.{stage}"))?;
    writeln!(file, "{} {bytes}", std::process::id())?;
    file.flush()
}

fn pressure_write(marker: &str, stream: &str, mut output: impl Write, byte: u8) -> io::Result<()> {
    let data = vec![byte; 2 * 1024 * 1024];
    pressure_marker(marker, &format!("{stream}-attempt"), data.len())?;
    output.write_all(&data)?;
    output.flush()?;
    pressure_marker(marker, &format!("{stream}-complete"), data.len())
}

// Qualification-only file identity. Open both objects before comparing their
// native identifiers; short names and case aliases are not distinct objects.
#[cfg(target_os = "linux")]
fn same_object(left: &str, right: &str) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let left = std::fs::File::open(left)?;
    let right = std::fs::File::open(right)?;
    let a = left.metadata()?;
    let b = right.metadata()?;
    Ok((a.dev(), a.ino()) == (b.dev(), b.ino()))
}

#[cfg(windows)]
fn same_object(left: &str, right: &str) -> io::Result<bool> {
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_ID_INFO, FileIdInfo, GetFileInformationByHandleEx,
    };
    let open = |path: &str| {
        OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
    };
    let left = open(left)?;
    let right = open(right)?;
    let identity = |file: &std::fs::File| -> io::Result<_> {
        let mut info = FILE_ID_INFO::default();
        // SAFETY: the file handle and writable output structure remain live.
        if unsafe {
            GetFileInformationByHandleEx(
                file.as_raw_handle(),
                FileIdInfo,
                (&mut info as *mut FILE_ID_INFO).cast(),
                std::mem::size_of::<FILE_ID_INFO>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok((info.VolumeSerialNumber, info.FileId.Identifier))
    };
    Ok(identity(&left)? == identity(&right)?)
}

// One more leaf than the production reaper's 64-child work budget. The
// original root remains alive and does not own the adopted children's wait
// status. A pidfd becomes readable on exit, but reports HUP only after reap.
#[cfg(target_os = "linux")]
fn orphan_burst() -> io::Result<()> {
    use rustix::{
        event::{PollFd, PollFlags, Timespec, poll},
        process::{Pid, PidfdFlags, pidfd_open},
    };
    use std::os::{fd::OwnedFd, unix::net::UnixStream};
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let remaining = || {
        deadline
            .checked_duration_since(std::time::Instant::now())
            .ok_or_else(|| io::Error::from(io::ErrorKind::TimedOut))
    };
    // Each leaf announces its PID before the next is spawned. Closing the
    // root endpoint releases all 65 readers together, using no per-leaf watches.
    let (mut root, gate) = UnixStream::pair()?;
    gate.set_read_timeout(Some(Duration::from_secs(20)))?;
    let mut children = Vec::with_capacity(65);
    for _ in 0..65 {
        let status = std::process::Command::new(env::current_exe()?)
            .arg("orphan-parent")
            .stdin(OwnedFd::from(gate.try_clone()?))
            .stdout(OwnedFd::from(gate.try_clone()?))
            .status()?;
        if !status.success() {
            return Err(io::Error::other("orphan parent failed"));
        }
        let mut bytes = [0; 4];
        root.set_read_timeout(Some(remaining()?))?;
        root.read_exact(&mut bytes)?;
        let pid = i32::from_ne_bytes(bytes);
        let fd = pidfd_open(
            Pid::from_raw(pid).ok_or(io::ErrorKind::InvalidInput)?,
            PidfdFlags::empty(),
        )?;
        if poll(
            &mut [PollFd::new(&fd, PollFlags::IN)],
            Some(&Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )? != 0
        {
            return Err(io::Error::other("orphan exited before release"));
        }
        children.push(fd);
    }
    drop(root);
    for fd in &children {
        let mut fds = [PollFd::new(fd, PollFlags::HUP)];
        let limit = remaining()?.try_into().map_err(io::Error::other)?;
        if poll(&mut fds, Some(&limit))? == 0 || !fds[0].revents().contains(PollFlags::HUP) {
            return Err(io::Error::other("adopted child was not reaped"));
        }
    }
    Ok(())
}

// Independent death witness. Pin identity before allowing the test to inject
// a failure, and require a real OS wait result rather than a missing PID.
#[cfg(target_os = "linux")]
fn watch(pid: u32, kill: bool) -> io::Result<()> {
    watch_limit(pid, kill, 8_000)
}

// A command's logical deadline cannot dispose its nested VM wait. The original
// non-inheritable pidfd/process handle stays here until actual original exit.
#[cfg(target_os = "linux")]
fn watch_command(pid: u32) -> io::Result<()> {
    use rustix::{
        event::{PollFd, PollFlags, Timespec, poll},
        process::{Pid, PidfdFlags, pidfd_open},
    };
    let pid = i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or(io::ErrorKind::InvalidInput)?;
    let original = pidfd_open(pid, PidfdFlags::empty())?;
    let zero = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if poll(&mut [PollFd::new(&original, PollFlags::IN)], Some(&zero))? != 0 {
        return Err(io::Error::other("registered child already exited"));
    }
    witness_ready()?;
    loop {
        let mut rows = [PollFd::new(&original, PollFlags::IN)];
        match poll(&mut rows, None) {
            Ok(1) if rows[0].revents().contains(PollFlags::IN) => break,
            Err(rustix::io::Errno::INTR) => continue,
            _ => {
                // Failed observation is not cessation. Retain the exact pidfd
                // without printing unbounded diagnostics or admitting a retry.
                std::thread::park_timeout(Duration::from_millis(25));
            }
        }
    }
    witness_exited()
}

#[cfg(windows)]
fn watch_command(pid: u32) -> io::Result<()> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::{
        Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT},
        System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject},
    };
    let raw = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    let original = unsafe { OwnedHandle::from_raw_handle(raw) };
    if unsafe { WaitForSingleObject(original.as_raw_handle(), 0) } != WAIT_TIMEOUT {
        return Err(io::Error::other(
            "registered child already exited or wait failed",
        ));
    }
    witness_ready()?;
    loop {
        if unsafe { WaitForSingleObject(original.as_raw_handle(), u32::MAX) } == WAIT_OBJECT_0 {
            break;
        }
        // Keep the original process handle after an observation error.
        std::thread::park_timeout(Duration::from_millis(25));
    }
    witness_exited()
}
#[cfg(target_os = "linux")]
fn watch_limit(pid: u32, kill: bool, limit_ms: u32) -> io::Result<()> {
    use rustix::{
        event::{PollFd, PollFlags, Timespec, poll},
        process::{Pid, PidfdFlags, pidfd_open},
    };
    let pid = i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or(io::ErrorKind::InvalidInput)?;
    let fd = pidfd_open(pid, PidfdFlags::empty())?;
    let zero = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let limit = Timespec {
        tv_sec: i64::from(limit_ms / 1000),
        tv_nsec: i64::from(limit_ms % 1000) * 1_000_000,
    };
    if poll(&mut [PollFd::new(&fd, PollFlags::IN)], Some(&zero))? != 0 {
        return Err(io::Error::other("root already exited"));
    }
    witness_ready()?;
    if kill {
        witness_receipt(Duration::from_secs(35))?;
        if poll(&mut [PollFd::new(&fd, PollFlags::IN)], Some(&zero))? != 0 {
            return Err(io::Error::other("VM exited before kill authorization"));
        }
        rustix::process::pidfd_send_signal(&fd, rustix::process::Signal::KILL)?;
    }
    let mut fds = [PollFd::new(&fd, PollFlags::IN)];
    if poll(&mut fds, Some(&limit))? == 0 || !fds[0].revents().contains(PollFlags::IN) {
        return Err(io::ErrorKind::TimedOut.into());
    }
    witness_exited()
}

#[cfg(windows)]
fn watch(pid: u32, kill: bool) -> io::Result<()> {
    watch_limit(pid, kill, 8_000)
}
#[cfg(windows)]
fn watch_limit(pid: u32, kill: bool, limit_ms: u32) -> io::Result<()> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::{
        Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT},
        System::Threading::{
            GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
            PROCESS_SYNCHRONIZE, PROCESS_TERMINATE, TerminateProcess, WaitForSingleObject,
        },
    };
    // SAFETY: retain a non-inheritable handle; never signal by PID.
    let handle = unsafe {
        let access = PROCESS_SYNCHRONIZE
            | if kill {
                PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION
            } else {
                0
            };
        let raw = OpenProcess(access, 0, pid);
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        OwnedHandle::from_raw_handle(raw)
    };
    // SAFETY: the owned handle stays live through each wait.
    if unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) } != WAIT_TIMEOUT {
        return Err(io::Error::other("root already exited or wait failed"));
    }
    witness_ready()?;
    if kill {
        witness_receipt(Duration::from_secs(35))?;
        // SAFETY: the caller has acknowledged the pinned, live handle.
        if unsafe { TerminateProcess(handle.as_raw_handle(), 99) } == 0 {
            return Err(io::Error::last_os_error());
        }
    }
    if unsafe { WaitForSingleObject(handle.as_raw_handle(), limit_ms) } != WAIT_OBJECT_0 {
        return Err(io::Error::other("root exit was not observed"));
    }
    if kill {
        let mut code = 0;
        // SAFETY: the original process handle has query access and is signaled.
        if unsafe { GetExitCodeProcess(handle.as_raw_handle(), &mut code) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if code != 99 {
            return Err(io::Error::other("unexpected VM exit code"));
        }
    }
    witness_exited()
}

fn witness_receipt(timeout: Duration) -> io::Result<()> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let _reader = std::thread::Builder::new().spawn(move || {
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
    rx.recv_timeout(timeout)
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

fn witness_ready() -> io::Result<()> {
    io::stdout().write_all(b"ready\n")?;
    io::stdout().flush()
}

fn witness_exited() -> io::Result<()> {
    io::stdout().write_all(b"exited\n")?;
    io::stdout().flush()?;
    // Keep the witness alive until the controller receives its stdout on Windows.
    witness_receipt(Duration::from_secs(10))
}

// A bounded gate keeps the actual pipe unread until :nosuspend reports busy.
// The witness then checks every accepted ID, including the next valid request.
fn transport_busy(gate: &str) -> io::Result<()> {
    use bytes::Bytes;
    use sub_wire::{Frame, OP_STATUS, REPLY};
    let _guard = workload::watchdog(15);
    marker::wait(std::path::Path::new(gate), 1, Duration::from_secs(10))?;
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut expected = 2;
    loop {
        let mut prefix = [0; 4];
        if input.read(&mut prefix[..1])? == 0 {
            return Ok(());
        }
        input.read_exact(&mut prefix[1..])?;
        let size = u32::from_be_bytes(prefix) as usize;
        if size > 262_144 || expected > 18 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut bytes = vec![0; size];
        input.read_exact(&mut bytes)?;
        let request = Frame::decode(Bytes::from(bytes))?;
        if (request.kind, request.request, request.epoch) != (OP_STATUS, expected, 1) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let reply = request.respond(REPLY, 1, serde_json::json!({"status":"ok","result":{}}))?;
        output.write_all(&(reply.len() as u32).to_be_bytes())?;
        output.write_all(&reply)?;
        output.flush()?;
        expected += 1;
    }
}

// Test-only peer: real packet framing, deliberately invalid responses. No
// test switches or fault injection in the installed helper.
fn transport(fault: &str) -> io::Result<()> {
    if let Some(gate) = fault.strip_prefix("busy:") {
        return transport_busy(gate);
    }
    use bytes::Bytes;
    use sub_wire::{EVENT, Frame, PONG, REPLY, SNAPSHOT_REPLY};
    let mut input = io::stdin().lock();
    let mut size = [0; 4];
    // The port-owner death case deliberately closes without a request.
    if input.read(&mut size[..1])? == 0 {
        return if fault == "silent" {
            Ok(())
        } else {
            Err(io::ErrorKind::UnexpectedEof.into())
        };
    }
    input.read_exact(&mut size[1..])?;
    let size = u32::from_be_bytes(size) as usize;
    if size > 262_144 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut request = vec![0; size];
    input.read_exact(&mut request)?;
    let request = Frame::decode(Bytes::from(request))?;
    let mut output = io::stdout().lock();
    let mut packet = |bytes: &[u8]| -> io::Result<()> {
        output.write_all(&(bytes.len() as u32).to_be_bytes())?;
        output.write_all(bytes)?;
        output.flush()
    };
    match fault {
        "pending" => {
            // Withhold the first reply until the next stop is on the wire.
            let mut size_buffer = [0; 4];
            input.read_exact(&mut size_buffer)?;
            let len = u32::from_be_bytes(size_buffer) as usize;
            if len > 1024 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut next = vec![0; len];
            input.read_exact(&mut next)?;
            let stop = Frame::decode(Bytes::from(next))?;
            if stop.kind() != sub_wire::CANCEL
                || stop.epoch() != request.epoch()
                || stop.request() != request.request() + 1
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
            packet(&Frame::encode_context(
                REPLY,
                request.request(),
                request.epoch(),
                request.subject,
                br#"{"status":"ok","result":{}}"#,
                request.context(),
            )?)?;
            packet(&Frame::encode_context(
                REPLY,
                stop.request(),
                stop.epoch(),
                stop.subject,
                br#"{"status":"ok","result":{"control_request":"cancel"}}"#,
                stop.context(),
            )?)?;
        }
        "valid" => packet(&Frame::encode_context(
            PONG,
            request.request(),
            request.epoch(),
            request.subject,
            b"{}",
            request.context(),
        )?)?,
        "wrong_kind" => packet(&Frame::encode_context(
            SNAPSHOT_REPLY,
            request.request(),
            request.epoch(),
            request.subject,
            b"{}",
            request.context(),
        )?)?,
        "wrong_epoch" => packet(&Frame::encode_context(
            PONG,
            request.request(),
            request.epoch() + 1,
            request.subject,
            b"{}",
            request.context(),
        )?)?,
        "stale" => packet(&Frame::encode_context(
            PONG,
            request.request() - 1,
            request.epoch(),
            request.subject,
            b"{}",
            request.context(),
        )?)?,
        "malformed" => packet(b"not native frame")?,
        "bad_error" => packet(&Frame::encode_context(
            REPLY,
            request.request(),
            request.epoch(),
            request.subject,
            br#"{"status":"error","error":7}"#,
            request.context(),
        )?)?,
        "double_event" => {
            let event = Frame::encode_context(
                EVENT,
                0,
                request.epoch(),
                request.subject,
                br#"{"event_seq":1}"#,
                request.context(),
            )?;
            packet(&event)?;
            packet(&event)?;
        }
        "partial" => {
            output.write_all(&100_u32.to_be_bytes())?;
            output.write_all(&[1, PONG])?;
            return output.flush();
        }
        "exit" => return Ok(()),
        _ => return Err(io::ErrorKind::InvalidInput.into()),
    }
    // All fault peers are finite even if their test controller dies.
    let _guard = workload::watchdog(3);
    match input.read(&mut [0])? {
        0 => Ok(()),
        _ => Err(io::Error::other("unexpected second request")),
    }
}

// Both members deliberately survive interrupt and terminate. Only force ends
// the test early. Each witness publishes its own observations independently.
#[cfg(target_os = "linux")]
fn signal_witness(mode: &str, marker: &str) -> io::Result<()> {
    // SAFETY: initialize the complete set before blocking both signals in
    // this single-threaded witness. The child inherits the mask across exec.
    let mut signals = unsafe { std::mem::zeroed::<libc::sigset_t>() };
    unsafe {
        libc::sigemptyset(&mut signals);
        libc::sigaddset(&mut signals, libc::SIGINT);
        libc::sigaddset(&mut signals, libc::SIGTERM);
        if libc::sigprocmask(libc::SIG_BLOCK, &signals, std::ptr::null_mut()) != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    let mut child = if mode == "group-leader" {
        Some(
            std::process::Command::new(env::current_exe()?)
                .args(["group-child", &format!("{marker}.child")])
                .spawn()?,
        )
    } else {
        None
    };
    std::fs::write(format!("{marker}.ready"), b"")?;
    let until = std::time::Instant::now() + Duration::from_secs(15);
    while let Some(left) = until.checked_duration_since(std::time::Instant::now()) {
        let timeout = libc::timespec {
            tv_sec: left.as_secs() as _,
            tv_nsec: left.subsec_nanos().into(),
        };
        // SAFETY: both signals are blocked and the set and timeout stay live.
        let name = match unsafe { libc::sigtimedwait(&signals, std::ptr::null_mut(), &timeout) } {
            libc::SIGINT => "int",
            libc::SIGTERM => "term",
            _ => {
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::WouldBlock => break,
                    io::ErrorKind::Interrupted => continue,
                    _ => return Err(error),
                }
            }
        };
        std::fs::write(format!("{marker}.{name}"), b"")?;
    }
    if let Some(child) = &mut child {
        child::terminate_owned_child(child)?;
    }
    Ok(())
}
