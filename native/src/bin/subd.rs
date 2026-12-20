//! One executable. Direct startup uses the production SP1 transport.
use futures_util::{SinkExt, TryStreamExt};
use std::{
    io::{self, Read, Write},
    time::Duration,
};
use sub_native::{
    spec::Start,
    wire::{Frame, HELLO, Hello, START, invalid},
};
use tokio::{runtime::Builder, time::timeout};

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

fn wire_check(count: u16) -> io::Result<()> {
    Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let (mut input, mut output) = sub_native::open()?;
            let limit = Duration::from_secs(10);
            for _ in 0..count {
                let packet = timeout(limit, input.try_next())
                    .await??
                    .ok_or(io::ErrorKind::UnexpectedEof)?;
                let frame = Frame::decode(packet)?;
                let response = match frame.kind() {
                    HELLO if Hello::parse(&frame).is_err() => {
                        frame.reply_error("protocol_mismatch", "attach", "hello")?
                    }
                    START if Start::parse(&frame).is_err() => {
                        frame.reply_error("invalid_spec", "start", "spec")?
                    }
                    _ => frame.into_packet(),
                };
                timeout(limit, output.send(response)).await??;
            }
            Ok(())
        })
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
            &format!("subd {} protocol 1.0", package_version()),
            args.len() == 2,
        ),
        ["vm-identity", pid] | ["vm-identity", pid, "--await-receipt"] => line(
            &sub_native::startup::vm_identity(pid.parse().map_err(|_| invalid())?)?,
            args.len() == 3,
        ),
        ["probe"] | ["probe", "--await-receipt"] => line(
            &sub_native::startup::capabilities().to_string(),
            args.len() == 2,
        ),
        ["direct", namespace, session, incarnation, pid, identity] => Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(sub_native::startup::direct(
                [
                    namespace.to_string(),
                    session.to_string(),
                    incarnation.to_string(),
                ],
                pid.parse().map_err(|_| invalid())?,
                identity,
            )),
        ["wire-check", count] => wire_check(
            count
                .parse::<u16>()
                .ok()
                .filter(|n| (1..=256).contains(n))
                .ok_or_else(invalid)?,
        ),
        [
            "independent-prepare"
            | "independent-owner"
            | "independent-manage"
            | "independent-admission"
            | "independent-generation"
            | "independent-retire"
            | "independent-inspect"
            | "independent-resolve"
            | "independent-bridge",
            ..,
        ] => sub_native::bootstrap::command(&args),
        _ => Err(invalid()),
    }
}
