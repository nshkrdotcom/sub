use super::*;
use std::io::{Read as _, Write as _};

fn config(input: bool, stdout: bool, stderr: Output) -> Config {
    Config {
        input,
        stdout,
        stderr,
        output_bytes: if stdout || stderr == Output::Capture {
            4096
        } else {
            0
        },
        overflow: Overflow::Block,
        drain_timeout: Duration::from_secs(1),
    }
}

#[test]
fn selected_endpoints_and_disabled_resources_are_distinct() -> io::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let Prepared {
                mut resources,
                child: [mut input, mut output, mut error],
            } = prepare(config(false, false, Output::Discard)).await?;
            assert!(matches!(resources, Resources::Disabled { .. }));
            assert_eq!(input.read(&mut [0])?, 0);
            output.write_all(b"discarded")?;
            error.write_all(b"discarded")?;
            assert_eq!(resources.resource_counts(), (0, 0, 0, false));
            assert!(resources.drained() && resources.output_complete());
            resources.withdraw()?;
            assert!(matches!(resources, Resources::Disabled { .. }));
            for (input, stdout, stderr, readers, writers) in [
                (true, false, Output::Discard, 0, 1),
                (false, true, Output::Discard, 1, 0),
                (false, false, Output::Capture, 1, 0),
                (true, true, Output::Capture, 2, 1),
                (false, true, Output::Merge, 1, 0),
            ] {
                let Prepared {
                    mut resources,
                    child,
                } = prepare(config(input, stdout, stderr)).await?;
                let (actual_readers, actual_writers, bytes, draining) = resources.resource_counts();
                assert_eq!((actual_readers, actual_writers), (readers, writers));
                assert_eq!(bytes == 0, readers == 0);
                assert!(!draining);
                resources.withdraw()?;
                assert!(matches!(resources, Resources::Failed(_)));
                assert_eq!(resources.resource_counts().0, 0);
                assert_eq!(resources.resource_counts().1, 0);
                assert_eq!(resources.output_complete(), readers == 0);
                drop(child);
            }
            Ok(())
        })
}

#[test]
fn retired_attachment_preserves_pending_write_and_evicted_offset() -> io::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let Prepared {
                mut resources,
                child: _child,
            } = prepare(config(true, false, Output::Discard)).await?;
            let pipes = resources.managed_mut().unwrap();
            use sub_core::input::HISTORY;
            for i in 0..HISTORY {
                let op = Operation((i as u128).to_be_bytes());
                pipes
                    .input
                    .admit(op, Cursor(i as u64), 1, Sha256::digest(b"x").into(), true)
                    .unwrap();
                pipes.input.advance(op, 1).unwrap();
            }
            let op = Operation([0xff; 16]);
            let accepted = pipes
                .write(op, Cursor(HISTORY as u64), Bytes::from_static(b"x"))
                .unwrap();
            assert_eq!(accepted.state, Completion::Pending);
            assert!(pipes.status(Operation([0; 16])).is_none());
            pipes.retire_attachment();
            assert_eq!(pipes.status(op), Some(accepted));
            assert_eq!(
                pipes.input_status(),
                (HISTORY as u64 + 1, HISTORY as u64, false)
            );
            assert_eq!(pipes.write.as_deref(), Some(&b"x"[..]));
            assert_eq!(
                pipes.write(op, Cursor(HISTORY as u64), Bytes::from_static(b"x")),
                Ok(accepted)
            );
            assert_eq!(
                pipes.write(op, Cursor(HISTORY as u64), Bytes::from_static(b"y")),
                Err(Refusal::Conflict)
            );
            assert_eq!(
                pipes.write(Operation([0; 16]), Cursor(0), Bytes::from_static(b"x")),
                Err(Refusal::Expired)
            );
            pipes.input.advance(op, 1).unwrap();
            assert!(
                pipes
                    .input
                    .admit(
                        Operation([0; 16]),
                        Cursor(HISTORY as u64 + 1),
                        1,
                        Sha256::digest(b"y").into(),
                        true
                    )
                    .unwrap()
                    .1
            );
            Ok(())
        })
}
