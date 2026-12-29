//! A bounded test application channel, independent of Sub control and streams.
use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    net::TcpListener,
    path::Path,
    time::Duration,
};

pub(super) fn serve(marker: &str, token: &str) -> io::Result<()> {
    if token.is_empty() || token.len() > 128 || token.chars().any(char::is_whitespace) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let _watchdog = super::workload::watchdog(90);
    // Publication proves both closed-at-launch input and an active independent
    // application listener. A successful Sub write is never this witness.
    if io::stdin().read(&mut [0])? != 0 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
    let path = Path::new(marker);
    let staged = path.with_extension("ready");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)?;
    let publication = (|| {
        write!(file, "{{\"port\":{}}}", listener.local_addr()?.port())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&staged, path)
    })();
    if publication.is_err() {
        let _ = fs::remove_file(&staged);
    }
    publication?;
    io::stderr().write_all(b"ready\n")?;
    io::stderr().flush()?;
    for incoming in listener.incoming() {
        let mut peer = incoming?;
        peer.set_read_timeout(Some(Duration::from_secs(5)))?;
        peer.set_write_timeout(Some(Duration::from_secs(5)))?;
        for _ in 0..16 {
            let mut size = [0; 4];
            if peer.read_exact(&mut size).is_err() {
                break;
            }
            let size = u32::from_be_bytes(size) as usize;
            if !(1..=256).contains(&size) {
                break;
            }
            let mut bytes = [0; 256];
            if peer.read_exact(&mut bytes[..size]).is_err() {
                break;
            }
            let stop = &bytes[..size] == format!("{token} stop").as_bytes();
            let ping = &bytes[..size] == format!("{token} ping").as_bytes();
            if !stop && !ping {
                break;
            }
            let response = if stop { &b"stopped"[..] } else { &b"pong"[..] };
            let delivered = peer
                .write_all(&(response.len() as u32).to_be_bytes())
                .and_then(|_| peer.write_all(response))
                .and_then(|_| peer.flush());
            if stop {
                return Ok(());
            }
            if delivered.is_err() {
                break;
            }
            io::stderr().write_all(b"ping\n")?;
            io::stderr().flush()?;
        }
    }
    Err(io::ErrorKind::UnexpectedEof.into())
}
