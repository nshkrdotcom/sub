use std::{
    io::{self, Read, Write},
    time::Duration,
};
use sub_independent::wire::invalid;
fn line(value: &str, receipt: bool) -> io::Result<()> {
    {
        let mut out = io::stdout().lock();
        writeln!(out, "{value}")?;
        out.flush()?;
    }
    if receipt {
        // NativeCommand uses synchronous pipes for one-line commands. Keep
        // this bounded blocking read outside the async session runtime.
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _reader = std::thread::Builder::new().spawn(move || {
            let mut byte = [0];
            let result = io::stdin()
                .read_exact(&mut byte)
                .and_then(|()| if byte == [1] { Ok(()) } else { Err(invalid()) });
            let _ = tx.send(result);
        })?;
        rx.recv_timeout(Duration::from_secs(10))
            .map_err(|_| io::ErrorKind::TimedOut)??;
    }
    Ok(())
}

fn package_version() -> &'static str {
    #[cfg(debug_assertions)]
    if let Some(version) = option_env!("SUB_TEST_PEER_VERSION") {
        return version;
    }
    env!("CARGO_PKG_VERSION")
}

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["version"] | ["version", "--await-receipt"] => line(
            &format!("subd_ind {} protocol 2.0", package_version()),
            args.len() == 2,
        ),
        [
            "independent-prepare"
            | "independent-owner"
            | "independent-manage"
            | "independent-admission"
            | "independent-generation"
            | "independent-retire"
            | "independent-inspect"
            | "independent-claim"
            | "independent-resolve"
            | "independent-bridge",
            ..,
        ] => sub_independent::bootstrap::command(&args),
        _ => Err(invalid()),
    }
}
