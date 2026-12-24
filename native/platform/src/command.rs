//! The identical one-line executable receipt used by the two product binaries.
//! This runs before their async session runtimes and never waits without a bound.
use std::{
    io::{self, Read, Write},
    time::Duration,
};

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
        Err(crate::wire::invalid())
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
