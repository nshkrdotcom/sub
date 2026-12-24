//! One executable. Direct startup uses the production native frame transport.
use sub_platform::command::line;
use futures_util::{SinkExt, TryStreamExt};
use std::{
    io,
    time::Duration,
};
use sub_native::{
    spec::Start,
    wire::{Frame, HELLO, Hello, START, invalid},
};
use tokio::{runtime::Builder, time::timeout};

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

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["version"] | ["version", "--await-receipt"] => line(
            &format!("subd {} protocol 2.0", env!("CARGO_PKG_VERSION")),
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
        _ => Err(invalid()),
    }
}
