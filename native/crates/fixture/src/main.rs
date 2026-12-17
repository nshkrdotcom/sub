//! Deterministic native subprocess used by conformance tests.
use fs2::FileExt;
use std::fs::OpenOptions;
use std::io::{self, BufRead, Read, Write};
use std::process::{Command, Stdio};

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("version") => println!("sub-fixture {}", env!("CARGO_PKG_VERSION")),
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
    Ok(())
}
