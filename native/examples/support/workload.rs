//! Child workloads that must survive until the controller terminates them.
//! The watchdog is only a leak bound if the harness disappears. It never
//! announces readiness or makes a test pass.
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::time::Duration;

pub(super) fn watchdog(seconds: u64) -> Sender<()> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        if rx.recv_timeout(Duration::from_secs(seconds)) == Err(RecvTimeoutError::Timeout) {
            std::process::exit(97);
        }
    });
    tx
}

// The tested process must neither consume stdin nor exit on inherited EOF.
pub(super) fn await_termination(seconds: u64) -> ! {
    let _guard = watchdog(seconds);
    loop {
        std::thread::park();
    }
}
