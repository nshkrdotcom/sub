//! Product assembly supplies independently owned Windows I/O to the managed
//! engine. No custody or guardian dependency is introduced into interaction.
use std::{fs::File, io};
use sub_custody::windows_io::Pipe;
use sub_interaction::{
    Config, Output, Prepared, PreparedEndpoints,
    endpoint::{Endpoint, ReadOwner, WriteOwner},
};
fn reader() -> io::Result<(Box<dyn ReadOwner>, File)> {
    let (pipe, child) = Pipe::stdio_pair(true)?;
    Ok((
        Box::new(Endpoint::new(
            pipe,
            Pipe::begin_retirement,
            Pipe::poll_retired,
        )),
        child,
    ))
}
fn writer() -> io::Result<(Box<dyn WriteOwner>, File)> {
    let (pipe, child) = Pipe::stdio_pair(false)?;
    Ok((
        Box::new(Endpoint::new(
            pipe,
            Pipe::begin_retirement,
            Pipe::poll_retired,
        )),
        child,
    ))
}
pub(super) fn prepare(config: Config) -> io::Result<Prepared> {
    let (input, stdin) = if config.input {
        let (p, c) = writer()?;
        (Some(p), c)
    } else {
        (None, File::open("NUL")?)
    };
    let (output, stdout) = if config.stdout {
        let (p, c) = reader()?;
        (Some(p), c)
    } else {
        (None, File::options().write(true).open("NUL")?)
    };
    let (error, stderr) = match config.stderr {
        Output::Capture => {
            let (p, c) = reader()?;
            (Some(p), c)
        }
        Output::Merge => (None, stdout.try_clone()?),
        Output::Discard => (None, File::options().write(true).open("NUL")?),
    };
    sub_interaction::prepare_from(
        config,
        PreparedEndpoints {
            writer: input,
            readers: [output, error],
            child: [stdin, stdout, stderr],
        },
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use sub_core::{
        input::{Completion, Cursor, Operation},
        retention::Overflow,
    };
    #[test]
    fn selected_windows_endpoints_retire_physically_and_attachment_loss_preserves_pending_input()
    -> io::Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                for (input, stdout, stderr, readers, writers) in [
                    (true, false, Output::Discard, 0, 1),
                    (false, true, Output::Discard, 1, 0),
                    (false, false, Output::Capture, 1, 0),
                    (true, true, Output::Capture, 2, 1),
                    (false, true, Output::Merge, 1, 0),
                ] {
                    let mut prepared = prepare(Config {
                        input,
                        stdout,
                        stderr,
                        output_bytes: if readers > 0 { 4096 } else { 0 },
                        overflow: Overflow::Block,
                        drain_timeout: std::time::Duration::from_secs(1),
                    })?;
                    let counts = prepared.resources.resource_counts();
                    assert_eq!((counts.0, counts.1), (readers, writers));
                    if input {
                        let pipes = prepared.resources.managed_mut().unwrap();
                        let op = Operation([1; 16]);
                        let receipt = pipes
                            .write(op, Cursor(0), Bytes::from_static(b"original"))
                            .unwrap();
                        assert_eq!(receipt.state, Completion::Pending);
                        pipes.retire_attachment();
                        assert_eq!(pipes.status(op), Some(receipt));
                    }
                    prepared.resources.withdraw()?;
                    while !prepared.resources.drained() {
                        std::future::poll_fn(|cx| prepared.resources.poll(cx)).await?;
                    }
                    assert_eq!(prepared.resources.resource_counts().0, 0);
                    assert_eq!(prepared.resources.resource_counts().1, 0);
                    drop(prepared.child);
                }
                Ok(())
            })
    }
}
