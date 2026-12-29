//! Exercise the actual OTP packet boundary without a workload or session state.
use futures_util::{SinkExt, TryStreamExt};
use std::{io, time::Duration};
use tokio::{runtime::Builder, time::timeout};

fn main() -> io::Result<()> {
    Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let (mut input, mut output) = sub_guardian::open()?;
            let limit = Duration::from_secs(10);
            while let Some(packet) = timeout(limit, input.try_next()).await?? {
                // The controller sends this only after verifying the last echo.
                if packet.is_empty() {
                    break;
                }
                timeout(limit, output.send(packet)).await??;
            }
            Ok(())
        })
}
