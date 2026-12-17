//! Deterministic native subprocess used by conformance tests.
mod census;
use fs2::FileExt;
use std::fs::OpenOptions;
use std::io::{self, BufRead, Read, Write};
use std::process::{Command, Stdio};

#[cfg(target_os = "linux")]
fn terminal_mode() -> io::Result<(bool, u16, u16)> {
    let mut term: libc::termios = unsafe { std::mem::zeroed() };
    let mut size: libc::winsize = unsafe { std::mem::zeroed() };
    if unsafe { libc::tcgetattr(0, &mut term) } != 0
        || unsafe { libc::ioctl(0, libc::TIOCGWINSZ, &mut size) } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok((term.c_lflag & libc::ECHO != 0, size.ws_row, size.ws_col))
}
#[cfg(windows)]
fn terminal_mode() -> io::Result<(bool, u16, u16)> {
    use windows_sys::Win32::System::Console::*;
    let mut mode = 0;
    let mut size: CONSOLE_SCREEN_BUFFER_INFO = unsafe { std::mem::zeroed() };
    if unsafe { GetConsoleMode(GetStdHandle(STD_INPUT_HANDLE), &mut mode) } == 0
        || unsafe { GetConsoleScreenBufferInfo(GetStdHandle(STD_OUTPUT_HANDLE), &mut size) } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let rows = size.srWindow.Bottom - size.srWindow.Top + 1;
    let columns = size.srWindow.Right - size.srWindow.Left + 1;
    Ok((mode & ENABLE_ECHO_INPUT != 0, rows as u16, columns as u16))
}
#[cfg(not(any(target_os = "linux", windows)))]
fn terminal_mode() -> io::Result<(bool, u16, u16)> {
    Err(io::ErrorKind::Unsupported.into())
}
fn report_terminal() -> io::Result<()> {
    let (echo, rows, columns) = terminal_mode()?;
    println!(
        "MODE echo={} rows={} columns={} END",
        u8::from(echo),
        rows,
        columns
    );
    io::stdout().flush()
}

fn main() -> io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let receipt = matches!(
        args.first().map(String::as_str),
        Some("version" | "lock-status" | "process-census")
    ) && args.last().is_some_and(|arg| arg == "--await-receipt");
    if receipt {
        let _ = args.pop();
    }
    let mut args = args.into_iter();
    match args.next().as_deref() {
        Some("version") => println!("sub-fixture {}", env!("CARGO_PKG_VERSION")),
        Some("process-census") => {
            let missing =
                || io::Error::new(io::ErrorKind::InvalidInput, "invalid census arguments");
            let beam = args
                .next()
                .ok_or_else(missing)?
                .parse::<u32>()
                .map_err(|_| missing())?;
            let helper = args.next().ok_or_else(missing)?;
            let fixture = args.next().ok_or_else(missing)?;
            if args.next().is_some() {
                return Err(missing());
            }
            println!(
                "{}",
                census::sample(
                    beam,
                    std::path::Path::new(&helper),
                    std::path::Path::new(&fixture)
                )?
            );
        }
        Some("echo") => {
            let mut buf = [0; 4096];
            let mut input = io::stdin().lock();
            let mut output = io::stdout().lock();
            let mut error = io::stderr().lock();
            loop {
                let n = input.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                output.write_all(&buf[..n])?;
                output.flush()?;
                error.write_all(&buf[..n])?;
                error.flush()?;
            }
        }
        Some("args") => println!("{}", serde_json::to_string(&args.collect::<Vec<_>>())?),
        Some("env") => println!(
            "{}",
            serde_json::to_string(
                &args
                    .map(|k| {
                        let v = std::env::var(&k).ok();
                        (k, v)
                    })
                    .collect::<Vec<_>>()
            )?
        ),
        Some("exit") => {
            std::process::exit(args.next().unwrap_or_default().parse::<u32>().unwrap_or(1) as i32)
        }
        Some("blocked-output") => {
            io::stdout().write_all(b"Ro")?;
            io::stdout().flush()?;
            io::copy(&mut io::stdin().lock(), &mut io::sink())?;
        }
        Some("partial-line") => {
            // Keep the process alive until the test observes this byte on
            // the collector's port and releases the independently held lock.
            let file = OpenOptions::new().read(true).write(true).open(
                args.next()
                    .ok_or_else(|| io::Error::other("missing lock path"))?,
            )?;
            io::stdout().write_all(b"o")?;
            io::stdout().flush()?;
            FileExt::lock_exclusive(&file)?;
        }
        Some("flood") => {
            let bytes = args
                .next()
                .unwrap_or_default()
                .parse::<usize>()
                .unwrap_or(0);
            let mut out = io::stdout().lock();
            let mut err = io::stderr().lock();
            for chunk in (0..bytes).step_by(4096) {
                let n = (bytes - chunk).min(4096);
                out.write_all(&vec![b'o'; n])?;
                err.write_all(&vec![b'e'; n])?;
            }
        }
        Some("kill-child") => {
            // This fixture owns the actual process handle (or unreaped child
            // PID), so the crash harness never kills a process by a guessed PID.
            let exe = args
                .next()
                .ok_or_else(|| io::Error::other("missing executable"))?;
            let mut child = Command::new(exe)
                .args(args)
                .stdin(Stdio::null())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()?;
            let control = (|| {
                println!("SUB_CHILD {}", child.id());
                io::stdout().flush()?;
                let mut byte = [0];
                io::stdin().read_exact(&mut byte)?;
                if byte != *b"K" {
                    return Err(io::Error::other("invalid crash command"));
                }
                Ok(())
            })();
            // On controller EOF or error, also clean up the owned child.
            let already_exited = child.try_wait()?.is_some();
            if !already_exited {
                child.kill()?;
            }
            let _ = child.wait()?;
            control?;
            if already_exited {
                return Err(io::Error::other("child exited before hard kill"));
            }
            println!("SUB_KILLED");
            io::stdout().flush()?;
        }
        Some("lock-hold") => {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(
                    args.next()
                        .ok_or_else(|| io::Error::other("missing lock path"))?,
                )?;
            file.try_lock_exclusive()?;
            println!("READY");
            io::stdout().flush()?;
            let mut buf = [0; 4096];
            while io::stdin().read(&mut buf)? != 0 {}
            drop(file);
        }
        Some("wait-lock") => {
            let file = OpenOptions::new().read(true).write(true).open(
                args.next()
                    .ok_or_else(|| io::Error::other("missing lock path"))?,
            )?;
            println!("INHERITED_READY");
            io::stdout().flush()?;
            FileExt::lock_exclusive(&file)?;
        }
        Some("inherit-pipes") => {
            let lock = args
                .next()
                .ok_or_else(|| io::Error::other("missing lock path"))?;
            let mut child = Command::new(std::env::current_exe()?)
                .args(["wait-lock", &lock])
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()?;
            child.wait()?;
        }
        Some("lock-status") => {
            let file = OpenOptions::new().read(true).write(true).open(
                args.next()
                    .ok_or_else(|| io::Error::other("missing lock path"))?,
            )?;
            match file.try_lock_exclusive() {
                Ok(()) => println!("free"),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.raw_os_error() == Some(33) => {
                    println!("held")
                }
                Err(e) => return Err(e),
            }
        }
        Some("hold-no-stdin") => {
            println!("READY");
            io::stdout().flush()?;
            loop {
                std::thread::park();
            }
        }
        Some("hold") => {
            println!("READY");
            io::stdout().flush()?;
            let mut buf = [0; 4096];
            while io::stdin().read(&mut buf)? != 0 {}
        }
        Some("descendant") => {
            let mut child = Command::new(std::env::current_exe()?)
                .arg("hold")
                .stdin(Stdio::piped())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()?;
            println!("CHILD {}", child.id());
            io::stdout().flush()?;
            let mut line = String::new();
            io::stdin().lock().read_line(&mut line)?;
            if line.trim_end() == "exit-root" {
                std::mem::forget(child);
            } else {
                drop(child.stdin.take());
                child.wait()?;
            }
        }
        Some("memory-limit") => {
            let mut bytes = Vec::<u8>::new();
            match bytes.try_reserve_exact(256 * 1024 * 1024) {
                Ok(()) => println!("allocation_allowed"),
                Err(_) => println!("allocation_denied"),
            }
        }
        Some("process-limit") => {
            match Command::new(std::env::current_exe()?)
                .args(["exit", "0"])
                .spawn()
            {
                Ok(mut child) => {
                    child.wait()?;
                    println!("process_allowed");
                }
                Err(_) => println!("process_denied"),
            }
        }
        Some("cpu-limit") => {
            println!("READY");
            io::stdout().flush()?;
            let mut n = 1u64;
            loop {
                n = std::hint::black_box(n.wrapping_mul(6364136223846793005).wrapping_add(1));
            }
        }
        Some("terminal-mode") => {
            report_terminal()?;
            for line in io::stdin().lock().lines() {
                match line?.as_str() {
                    "exit" => break,
                    "report" => report_terminal()?,
                    _ => {
                        println!("RECEIVED");
                        io::stdout().flush()?;
                    }
                }
            }
        }
        Some("terminal") => {
            println!("READY");
            io::stdout().flush()?;
            for line in io::stdin().lock().lines() {
                let line = line?;
                if line == "exit" {
                    break;
                }
                println!("INPUT:{line}");
                io::stdout().flush()?;
            }
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unknown fixture mode",
            ));
        }
    }
    if receipt {
        sub_protocol::await_text_receipt()?;
    }
    Ok(())
}
