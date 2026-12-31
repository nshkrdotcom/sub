use super::*;
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    process::Stdio,
    time::{Duration, Instant},
};

#[test]
fn controller_loss_during_exec_handshake_retains_the_created_root() -> io::Result<()> {
    match std::env::var("SUB_CREATE_GAP_CHILD").as_deref() {
        Ok("controller") => {
            io::stdin().read_exact(&mut [0])?;
            return Ok(());
        }
        Ok("target") => {
            io::stdout().write_all(&[0xff])?;
            io::stdout().flush()?;
            loop {
                std::thread::park();
            }
        }
        _ => {}
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let executable = std::env::current_exe()?;
            let test =
                "linux::tests::controller_loss_during_exec_handshake_retains_the_created_root";
            let mut controller = Command::new(&executable)
                .args(["--exact", test, "--nocapture"])
                .env("SUB_CREATE_GAP_CHILD", "controller")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?;
            let controller_input = controller.stdin.take();
            let watch = VmWatch::open(controller.id(), &vm_identity(controller.id())?)?;
            let (mut entered, child_entered) = UnixStream::pair()?;
            let (mut release, child_release) = UnixStream::pair()?;
            let (mut observed, child_output) = UnixStream::pair()?;
            for endpoint in [&entered, &release, &observed] {
                endpoint.set_read_timeout(Some(Duration::from_secs(5)))?;
                endpoint.set_write_timeout(Some(Duration::from_secs(5)))?;
            }
            let coordinator = std::thread::spawn(move || -> io::Result<Instant> {
                let _input = controller_input;
                let mut signal = [0];
                entered.read_exact(&mut signal)?;
                assert_eq!(signal, [1]);
                controller.kill()?;
                controller.wait()?;
                let dead = Instant::now();
                release.write_all(&[1])?;
                Ok(dead)
            });
            let mut command = Command::new(executable);
            command
                .args(["--exact", test, "--nocapture"])
                .env("SUB_CREATE_GAP_CHILD", "target");
            // SAFETY: fixture-only pre-exec uses owned sockets and direct syscalls.
            // Command::spawn genuinely blocks on its fork/exec error handshake.
            unsafe {
                command.pre_exec(move || {
                    let byte = [1u8];
                    if libc::write(child_entered.as_raw_fd(), byte.as_ptr().cast(), 1) != 1 {
                        return Err(io::Error::last_os_error());
                    }
                    let mut byte = [0u8];
                    if libc::read(child_release.as_raw_fd(), byte.as_mut_ptr().cast(), 1) != 1
                        || byte != [1]
                    {
                        return Err(io::ErrorKind::Interrupted.into());
                    }
                    Ok(())
                });
            }
            let began = Instant::now();
            // The runtime's retained current thread creates; coordinator never does.
            let mut root = Prepared::new(
                command,
                [
                    File::open("/dev/null")?,
                    File::from(OwnedFd::from(child_output)),
                    File::options().write(true).open("/dev/null")?,
                ],
                false,
                None,
            )?
            .launch()?;
            let returned = Instant::now();
            let dead = coordinator
                .join()
                .map_err(|_| io::Error::other("coordinator panicked"))??;
            assert!(began <= dead && dead <= returned);
            assert!(watch.dead()?);
            // The exact byte proves target execution after VM death. Time measures
            // the gap; it is not used as evidence that execution happened.
            let mut output = Vec::new();
            while !output.ends_with(&[0xff]) {
                let mut byte = [0];
                observed.read_exact(&mut byte)?;
                output.push(byte[0]);
                if output.len() > 4096 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
            }
            let original = root.pid()?;
            root.terminate()?;
            let status = tokio::time::timeout(Duration::from_secs(5), root.wait()).await??;
            assert!(!status.success());
            assert_eq!(root.population()?, Population::Empty);
            eprintln!(
                "exec handshake gap: root={original}, create_us={}, post_vm_death_us={}",
                returned.duration_since(began).as_micros(),
                returned.duration_since(dead).as_micros()
            );
            Ok(())
        })
}
