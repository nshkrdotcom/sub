//! Framing and authentication only. The reactor checks the current attachment epoch.
use crate::{Control, Identity};
use serde_json::{Value, json};
use std::{
    io::{self, Read, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, SyncSender},
    },
    time::{Duration, Instant},
};
use sub_ipc::Connection;
use sub_protocol::*;

const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const FENCE_POLL: Duration = Duration::from_millis(250);
const REPLY_TIMEOUT: Duration = Duration::from_secs(65);
// The existing controller transcript and proof are unchanged. A distinct proof
// domain prevents an inspection request being transformed into an attachment.
const OBSERVER_PROOF: &[u8] = b"SP1/observer";

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}
fn timeout(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    )
}
struct TimedRead<'a> {
    stream: &'a mut dyn Connection,
    deadline: Instant,
}
impl Read for TimedRead<'_> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.stream.read_timeout(Some(remaining(self.deadline)?))?;
        self.stream.read(b)
    }
}
struct TimedWrite<'a> {
    stream: &'a mut dyn Connection,
    deadline: Instant,
}
impl Write for TimedWrite<'_> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.stream.write_timeout(Some(remaining(self.deadline)?))?;
        self.stream.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}
// An authenticated live controller may legitimately be idle for hours. Poll
// only its first byte so an explicitly fenced controller is promptly released.
// After the first byte, a single absolute deadline covers the complete frame;
// a peer cannot keep a worker alive by dribbling individual bytes.
fn read_local(
    stream: &mut dyn Connection,
    deadline: Instant,
    active: Option<&AtomicBool>,
) -> io::Result<Frame> {
    let mut first = [0u8; 1];
    loop {
        let wait = if let Some(flag) = active {
            if !flag.load(Ordering::Acquire) {
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            FENCE_POLL
        } else {
            remaining(deadline)?
        };
        stream.read_timeout(Some(wait))?;
        match stream.read(&mut first) {
            Ok(1) => break,
            Ok(_) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if active.is_some() && timeout(&e) => continue,
            Err(e) => return Err(e),
        }
    }
    let deadline = if active.is_some() {
        Instant::now() + FRAME_TIMEOUT
    } else {
        deadline
    };
    Frame::read(io::Cursor::new(first).chain(TimedRead { stream, deadline }))
}
fn write_local(stream: &mut dyn Connection, frame: &Frame, deadline: Instant) -> io::Result<()> {
    frame.write(TimedWrite { stream, deadline })
}
trait Channel {
    fn read_frame(&mut self, active: Option<&AtomicBool>) -> io::Result<Frame>;
    fn write_frame(&mut self, frame: &Frame) -> io::Result<()>;
    fn finish(&mut self) -> io::Result<()> {
        Ok(())
    }
}
struct Stdio<R, W>(R, W);
impl<R: Read, W: Write> Channel for Stdio<R, W> {
    fn read_frame(&mut self, _: Option<&AtomicBool>) -> io::Result<Frame> {
        // The direct owner has its exact VM watch. A retained helper has an
        // engine-owned idle deadline, even if stdio itself is blocked.
        Frame::read(&mut self.0)
    }
    fn write_frame(&mut self, frame: &Frame) -> io::Result<()> {
        frame.write(&mut self.1)
    }
}
struct Local(sub_ipc::Stream);
impl Channel for Local {
    fn read_frame(&mut self, active: Option<&AtomicBool>) -> io::Result<Frame> {
        read_local(&mut *self.0, Instant::now() + FRAME_TIMEOUT, active)
    }
    fn write_frame(&mut self, frame: &Frame) -> io::Result<()> {
        write_local(&mut *self.0, frame, Instant::now() + FRAME_TIMEOUT)
    }
    fn finish(&mut self) -> io::Result<()> {
        // Keep the last reply available until the peer closes. In particular,
        // do not flush/disconnect a Windows pipe with unread response bytes.
        // A peer that never closes gets one finite deadline, not a worker leak.
        self.0.read_timeout(Some(FRAME_TIMEOUT))?;
        match self.0.read(&mut [0u8; 1]) {
            Ok(0) => Ok(()),
            Err(e) if timeout(&e) => Ok(()),
            _ => Err(invalid()),
        }
    }
}

pub fn serve<R: Read, W: Write>(
    r: R,
    w: W,
    identity: Identity,
    tx: SyncSender<Control>,
) -> io::Result<()> {
    serve_channel(Stdio(r, w), identity, tx)
}
fn serve_channel(
    mut io: impl Channel,
    identity: Identity,
    tx: SyncSender<Control>,
) -> io::Result<()> {
    let hello = io.read_frame(None)?;
    if hello.kind != HELLO || hello.epoch != 0 {
        return Err(invalid());
    }
    let v = hello.value()?;
    if v["namespace_id"] != identity.namespace
        || v["session_id"] != identity.id
        || v["incarnation"] != identity.incarnation
        || v["minor_range"] != json!([0, 0])
    {
        return Err(invalid());
    }
    fixed::<32>(&v["vm_identity"])?;
    fixed::<32>(&v["client_nonce"])?;
    let takeover = v["takeover"].as_bool().ok_or_else(invalid)?;
    let request;
    if let Some(secret) = identity.secret {
        let nonce = random::<32>();
        let t = transcript(&v, &nonce)?;
        io.write_frame(&Frame::json(CHALLENGE,hello.request,0,json!({"server_nonce":hex::encode(nonce),"major":1,"minor":0,"server_proof":proof(&secret,b"SP1/server",&t)})))?;
        let a = io.read_frame(None)?;
        if a.kind != AUTH || a.epoch != 0 || a.request <= hello.request {
            return Err(invalid());
        }
        let a_v = a.value()?;
        match a_v["role"].as_str() {
            Some("observer") if !takeover => {
                verify(&secret, OBSERVER_PROOF, &t, &a_v["client_proof"])?;
                let (reply, rx) = mpsc::sync_channel(1);
                tx.try_send(Control::Inspect {
                    request: a.request,
                    reply,
                })
                .map_err(|_| invalid())?;
                for frame in rx.recv_timeout(FRAME_TIMEOUT).map_err(|_| invalid())? {
                    io.write_frame(&frame)?;
                }
                // One response, no controller epoch, no delivery credit, and no
                // opportunity to issue a mutation on an observer connection.
                return io.finish();
            }
            Some("controller") => verify(&secret, b"SP1/client", &t, &a_v["client_proof"])?,
            _ => return Err(invalid()),
        }
        request = a.request;
    } else {
        if takeover {
            return Err(invalid());
        }
        request = hello.request;
    }
    let active = Arc::new(AtomicBool::new(true));
    let (reply, rx) = mpsc::sync_channel(1);
    tx.try_send(Control::Attach {
        takeover,
        request,
        reply,
        active: active.clone(),
    })
    .map_err(|_| invalid())?;
    let attached = match rx.recv_timeout(FRAME_TIMEOUT) {
        Ok(frames) => frames,
        Err(_) => {
            active.store(false, Ordering::Release);
            return Err(invalid());
        }
    };
    let Some(first) = attached.first() else {
        active.store(false, Ordering::Release);
        return Err(invalid());
    };
    let epoch = first.epoch;
    let ok = first.kind == ATTACHED;
    if !ok {
        active.store(false, Ordering::Release);
        for f in attached {
            io.write_frame(&f)?;
        }
        return io.finish();
    }
    let result = (|| {
        for f in attached {
            io.write_frame(&f)?;
        }
        let mut last = request;
        loop {
            let f = io.read_frame(Some(&active))?;
            if f.request <= last
                || f.epoch != epoch
                || matches!(
                    f.kind,
                    HELLO
                        | AUTH
                        | CHALLENGE
                        | ATTACHED
                        | REPLY
                        | ERROR
                        | OUTPUT
                        | EVENT
                        | GAP
                        | STREAM_END
                        | SNAPSHOT_REPLY
                        | PONG
                )
            {
                return Err(invalid());
            }
            last = f.request;
            if !active.load(Ordering::Acquire) {
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            let (reply, rx) = mpsc::sync_channel(1);
            tx.try_send(Control::Request(f, reply))
                .map_err(|_| invalid())?;
            let deadline = Instant::now() + REPLY_TIMEOUT;
            let frames = loop {
                if !active.load(Ordering::Acquire) {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                match rx.recv_timeout(remaining(deadline)?.min(FENCE_POLL)) {
                    Ok(frames) => break frames,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => return Err(invalid()),
                }
            };
            for f in frames {
                if !active.load(Ordering::Acquire) {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                io.write_frame(&f)?;
            }
        }
    })();
    active.store(false, Ordering::Release);
    // The reactor also checks the flag, so a full channel cannot leave a dead
    // controller installed. The epoch protects a replacement from this event.
    let _ = tx.try_send(Control::Disconnected(epoch));
    result
}
pub fn serve_stream(
    s: sub_ipc::Stream,
    identity: Identity,
    tx: SyncSender<Control>,
) -> io::Result<()> {
    serve_channel(Local(s), identity, tx)
}
pub fn listen(mut listener: sub_ipc::Listener, identity: Identity, tx: SyncSender<Control>) {
    std::thread::spawn(move || {
        let active = Arc::new(AtomicUsize::new(0));
        while let Ok(s) = listener.accept() {
            if active.load(Ordering::Acquire) >= 4 {
                drop(s);
                continue;
            }
            active.fetch_add(1, Ordering::AcqRel);
            let (tx, id, active) = (tx.clone(), identity.clone(), active.clone());
            std::thread::spawn(move || {
                let _ = serve_stream(s, id, tx);
                active.fetch_sub(1, Ordering::AcqRel);
            });
        }
    });
}
pub fn relay(mut s: sub_ipc::Stream) -> io::Result<()> {
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    loop {
        let f = Frame::read(&mut input)?;
        write_local(&mut *s, &f, Instant::now() + FRAME_TIMEOUT)?;
        let deadline = Instant::now() + REPLY_TIMEOUT + FRAME_TIMEOUT;
        loop {
            let response = read_local(&mut *s, deadline, None)?;
            let terminal = response.request == f.request
                && !matches!(response.kind, OUTPUT | GAP | EVENT | STREAM_END);
            response.write(&mut output)?;
            if terminal {
                break;
            }
        }
    }
}
pub fn hello_value(identity: &Identity, takeover: bool) -> Value {
    json!({"namespace_id":identity.namespace,"session_id":identity.id,"incarnation":identity.incarnation,"vm_identity":hex::encode(random::<32>()),"client_nonce":hex::encode(random::<32>()),"minor_range":[0,0],"takeover":takeover})
}
pub fn inspect_live(identity: &Identity, endpoint: &str, deadline: Instant) -> io::Result<Value> {
    let mut s = sub_ipc::connect_for(endpoint, remaining(deadline)?)?;
    let v = hello_value(identity, false);
    write_local(&mut *s, &Frame::json(HELLO, 1, 0, v.clone()), deadline)?;
    let c = read_local(&mut *s, deadline, None)?;
    if c.kind != CHALLENGE || c.request != 1 || c.epoch != 0 {
        return Err(invalid());
    }
    let c = c.value()?;
    if c["major"] != 1 || c["minor"] != 0 {
        return Err(invalid());
    }
    let t = transcript(&v, &fixed::<32>(&c["server_nonce"])?)?;
    let secret = identity.secret.ok_or_else(invalid)?;
    verify(&secret, b"SP1/server", &t, &c["server_proof"])?;
    write_local(
        &mut *s,
        &Frame::json(
            AUTH,
            2,
            0,
            json!({"client_proof":proof(&secret,OBSERVER_PROOF,&t),"role":"observer"}),
        ),
        deadline,
    )?;
    let f = read_local(&mut *s, deadline, None)?;
    if f.kind != SNAPSHOT_REPLY || f.request != 2 || f.epoch != 0 {
        return Err(invalid());
    }
    let v = f.value()?;
    if v["namespace_id"] != identity.namespace
        || v["session_id"] != identity.id
        || v["incarnation"] != identity.incarnation
        || v["freshness"] != "authoritative"
    {
        return Err(invalid());
    }
    Ok(v)
}

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;

    #[test]
    fn observer_proof_is_not_a_controller_proof_and_cannot_authorize_takeover() {
        for (role, takeover, label) in [
            ("controller", false, OBSERVER_PROOF),
            ("observer", true, OBSERVER_PROOF),
            ("observer", false, b"SP1/client".as_slice()),
        ] {
            let identity = Identity {
                namespace: hex::encode(random::<16>()),
                id: hex::encode(random::<16>()),
                incarnation: hex::encode(random::<16>()),
                secret: Some(random::<32>()),
            };
            let endpoint =
                sub_ipc::endpoint(&std::env::temp_dir(), &identity.id, &identity.incarnation);
            let mut listener = sub_ipc::Listener::bind(&endpoint).unwrap();
            let (tx, rx) = mpsc::sync_channel(1);
            let server_identity = identity.clone();
            let server = std::thread::spawn(move || {
                serve_stream(listener.accept().unwrap(), server_identity, tx)
            });
            let mut client = sub_ipc::connect(&endpoint).unwrap();
            let deadline = Instant::now() + FRAME_TIMEOUT;
            let hello = hello_value(&identity, takeover);
            write_local(
                &mut *client,
                &Frame::json(HELLO, 1, 0, hello.clone()),
                deadline,
            )
            .unwrap();
            let challenge = read_local(&mut *client, deadline, None)
                .unwrap()
                .value()
                .unwrap();
            let t = transcript(&hello, &fixed::<32>(&challenge["server_nonce"]).unwrap()).unwrap();
            let key = identity.secret.unwrap();
            verify(&key, b"SP1/server", &t, &challenge["server_proof"]).unwrap();
            let auth = Frame::json(
                AUTH,
                2,
                0,
                json!({"role":role,"client_proof":proof(&key,label,&t)}),
            );
            write_local(&mut *client, &auth, deadline).unwrap();
            assert!(server.join().unwrap().is_err());
            assert!(matches!(
                rx.try_recv(),
                Err(mpsc::TryRecvError::Disconnected)
            ));
        }
    }
}
