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
