//! The identical one-line executable receipt used by the two product binaries.
//! This runs before their async session runtimes and never waits without a bound.
use std::{
    io::{self, Read, Write},
    time::Duration,
};

pub fn finish(args: &[String], result: io::Result<()>) -> std::process::ExitCode {
    let Err(error) = result else {
        return std::process::ExitCode::SUCCESS;
    };
    // Do not print arbitrary command arguments, paths or credentials.
    let operation = args.first().map(String::as_str).unwrap_or_default();
    let (mode, id) = match operation {
        "direct" => (operation, args.get(2)),
        "remote-owner"
        | "independent-owner"
        | "independent-prepare"
        | "independent-bridge"
        | "independent-inspect"
        | "independent-resolve"
        | "independent-claim" => (operation, args.get(3)),
        "data-bridge" => (operation, None),
        _ => ("command", None),
    };
    let session = id
        .filter(|s| sub_wire::fixed_hex(s, 16))
        .map_or("-", String::as_str);
    let _ = writeln!(
        io::stderr(),
        "sub pid={} operation={mode} session={session} error={error:?}",
        std::process::id()
    );
    std::process::ExitCode::FAILURE
}

pub fn line(value: &str, receipt: bool) -> io::Result<()> {
    {
        let mut out = io::stdout().lock();
        writeln!(out, "{value}")?;
        out.flush()?;
    }
    if receipt {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _reader = std::thread::Builder::new().spawn(move || {
            let _ = tx.send(read_receipt(io::stdin()));
        })?;
        rx.recv_timeout(Duration::from_secs(10))
            .map_err(|_| io::ErrorKind::TimedOut)??;
    }
    Ok(())
}

fn read_receipt(mut input: impl Read) -> io::Result<()> {
    let mut byte = [0];
    input.read_exact(&mut byte)?;
    if byte == [1] {
        Ok(())
    } else {
        Err(sub_wire::invalid())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn receipt_is_one_exact_byte() {
        assert!(read_receipt(&[1][..]).is_ok());
        assert!(read_receipt(&[][..]).is_err());
        assert!(read_receipt(&[0][..]).is_err());
    }
}
