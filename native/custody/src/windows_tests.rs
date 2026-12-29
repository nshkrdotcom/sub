use super::*;
use std::{
    io::Read,
    process::Stdio,
    sync::mpsc,
    time::{Duration, Instant},
};

#[test]
#[ignore = "operator-provisioned genuine slow CreateProcess measurement"]
fn measured_slow_creation_observes_controller_loss() -> io::Result<()> {
    if std::env::var_os("SUB_SLOW_CREATE_CONTROLLER").is_some() {
        return io::stdin().read_exact(&mut [0]);
    }
    let image = std::env::var_os("SUB_TEST_SLOW_CREATE_IMAGE")
        .ok_or_else(|| io::Error::other("set SUB_TEST_SLOW_CREATE_IMAGE to the approved signed startup fixture on the measured host path"))?;
    let minimum = std::env::var("SUB_TEST_SLOW_CREATE_MIN_MS")
        .map_err(io::Error::other)?
        .parse::<u64>()
        .map_err(io::Error::other)?;
    if !(1..=60_000).contains(&minimum) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
        let mut controller = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "windows::tests::measured_slow_creation_observes_controller_loss", "--ignored", "--nocapture"])
            .env("SUB_SLOW_CREATE_CONTROLLER", "1").stdin(Stdio::piped())
            .stdout(Stdio::null()).stderr(Stdio::null()).spawn()?;
        let controller_input = controller.stdin.take();
        let vm = VmWatch::open(controller.id(), &vm_identity(controller.id())?)?;
        let (enter, entered) = mpsc::sync_channel(1);
        let coordinator = std::thread::spawn(move || -> io::Result<Instant> {
            let _input = controller_input;
            entered.recv_timeout(Duration::from_secs(5)).map_err(io::Error::other)?;
            controller.kill()?;
            controller.wait()?;
            Ok(Instant::now())
        });
        let mut command = Command::new(image);
        command.arg("run-wait");
        let child = [File::open("NUL")?, File::options().write(true).open("NUL")?, File::options().write(true).open("NUL")?];
        let prepared = Prepared::new(command, child)?;
        enter.send(()).map_err(io::Error::other)?;
        // No injected delay: this interval is the actual native create call.
        let began = Instant::now();
        let mut root = prepared.launch()?;
        let returned = Instant::now();
        let dead = coordinator.join().map_err(|_| io::Error::other("coordinator panicked"))??;
        let original = root.pid()?;
        let controller_dead = vm.dead()?;
        root.terminate()?;
        let status = tokio::time::timeout(Duration::from_secs(5), root.wait()).await??;
        // Cleanup occurs before rejecting an insufficient measurement.
        assert!(controller_dead && !status.success());
        assert_eq!(root.population()?, Population::Empty);
        eprintln!("actual CreateProcess interval: root={original}, create_us={}, controller_death_us={}", returned.duration_since(began).as_micros(), dead.duration_since(began).as_micros());
        assert!(dead >= began && dead < returned, "controller death did not occur inside the observed create interval");
        assert!(returned.duration_since(began) >= Duration::from_millis(minimum), "host did not demonstrate the preselected genuine slow-create budget");
        Ok(())
    })
}
