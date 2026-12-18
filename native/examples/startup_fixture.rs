//! Independent bounded startup witness, never installed as the Sub helper.
use std::{
    env,
    fs::OpenOptions,
    io::{self, Read, Write},
    time::Duration,
};
fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args == ["vm"] {
        io::stdout().write_all(b"ready\n")?;
        io::stdout().flush()?;
        io::stdin().read_exact(&mut [0])?;
        return Ok(());
    }
    let [mode, marker] = args.as_slice() else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    let mut out = OpenOptions::new().create(true).append(true).open(marker)?;
    writeln!(
        out,
        "{} {}",
        std::process::id(),
        env::var("SUB_STARTUP_TOKEN").map_err(io::Error::other)?
    )?;
    out.flush()?;
    drop(out);
    if mode == "linger" {
        // Finite independent witness: inherited output held after root exit.
        std::thread::sleep(Duration::from_secs(3));
        return Ok(());
    }
    if mode == "descendant" {
        let ready = format!("{marker}.descendant");
        let mut child = std::process::Command::new(env::current_exe()?)
            .args(["linger", &ready])
            .spawn()?;
        for _ in 0..200 {
            if std::path::Path::new(&ready).is_file() {
                // Intentionally exit before the child, as the drain witness.
                std::process::exit(42);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill()?;
        child.wait()?;
        return Err(io::Error::other("descendant did not become ready"));
    }
    if mode == "pulse" {
        for _ in 0..5 {
            io::stdout().write_all(b"p")?;
            io::stdout().flush()?;
            std::thread::sleep(Duration::from_millis(100));
        }
        std::thread::sleep(Duration::from_secs(20));
        return Ok(());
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
        std::thread::sleep(Duration::from_secs(20));
        return Ok(());
    }
    if mode == "exit" {
        std::process::exit(42);
    }
    if mode != "hold" {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // Bound even an orphaned test workload if the harness itself fails.
    std::thread::sleep(Duration::from_secs(20));
    Ok(())
}
