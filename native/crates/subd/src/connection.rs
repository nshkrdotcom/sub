//! Framing and authentication only. The reactor checks the current attachment epoch.
use crate::{Control, Identity};
use serde_json::{Value, json};
use std::{
    io::{self, Read, Write},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, SyncSender},
    },
    time::Duration,
};
use sub_protocol::*;
pub fn serve<R: Read, W: Write>(
    mut r: R,
    mut w: W,
    identity: Identity,
    tx: SyncSender<Control>,
) -> io::Result<()> {
    let hello = Frame::read(&mut r)?;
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
        Frame::json(CHALLENGE,hello.request,0,json!({"server_nonce":hex::encode(nonce),"major":1,"minor":0,"server_proof":proof(&secret,b"SP1/server",&t)})).write(&mut w)?;
        let a = Frame::read(&mut r)?;
        if a.kind != AUTH || a.epoch != 0 || a.request <= hello.request {
            return Err(invalid());
        }
        let a_v = a.value()?;
        if a_v["role"] != "controller" {
            return Err(invalid());
        }
        verify(&secret, b"SP1/client", &t, &a_v["client_proof"])?;
        request = a.request;
    } else {
        if takeover {
            return Err(invalid());
        }
        request = hello.request;
    }
    let (reply, rx) = mpsc::sync_channel(1);
    tx.send(Control::Attach {
        takeover,
        request,
        reply,
    })
    .map_err(|_| invalid())?;
    let attached = rx
        .recv_timeout(Duration::from_secs(5))
        .map_err(|_| invalid())?;
    let epoch = attached.first().ok_or_else(invalid)?.epoch;
    let ok = attached[0].kind == ATTACHED;
    if !ok {
        for f in attached {
            f.write(&mut w)?;
        }
        return Ok(());
    }
    let result = (|| {
        for f in attached {
            f.write(&mut w)?;
        }
        let mut last = request;
        loop {
            let f = Frame::read(&mut r)?;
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
                )
            {
                return Err(invalid());
            }
            last = f.request;
            let (reply, rx) = mpsc::sync_channel(1);
            tx.send(Control::Request(f, reply)).map_err(|_| invalid())?;
            for f in rx
                .recv_timeout(Duration::from_secs(65))
                .map_err(|_| invalid())?
            {
                f.write(&mut w)?;
            }
        }
    })();
    let _ = tx.send(Control::Disconnected(epoch));
    result
}
// A local stream is serialized for reads and writes by the connection thread.
pub fn serve_stream(
    mut s: sub_ipc::Stream,
    identity: Identity,
    tx: SyncSender<Control>,
) -> io::Result<()> {
    struct Shared(std::rc::Rc<std::cell::RefCell<sub_ipc::Stream>>);
    impl Read for Shared {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            self.0.borrow_mut().read(b)
        }
    }
    impl Write for Shared {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.0.borrow_mut().write(b)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.0.borrow_mut().flush()
        }
    }
    let _ = &mut s;
    let shared = std::rc::Rc::new(std::cell::RefCell::new(s));
    serve(Shared(shared.clone()), Shared(shared), identity, tx)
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
        f.write(&mut s)?;
        loop {
            let response = Frame::read(&mut s)?;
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
pub fn inspect_live(identity: &Identity, endpoint: &str) -> io::Result<Value> {
    let mut s = sub_ipc::connect(endpoint)?;
    let v = hello_value(identity, false);
    Frame::json(HELLO, 1, 0, v.clone()).write(&mut s)?;
    let c = Frame::read(&mut s)?;
    if c.kind != CHALLENGE {
        return Err(invalid());
    }
    let c = c.value()?;
    let t = transcript(&v, &fixed::<32>(&c["server_nonce"])?)?;
    let secret = identity.secret.ok_or_else(invalid)?;
    verify(&secret, b"SP1/server", &t, &c["server_proof"])?;
    Frame::json(
        AUTH,
        2,
        0,
        json!({"client_proof":proof(&secret,b"SP1/client",&t),"role":"controller"}),
    )
    .write(&mut s)?;
    let f = Frame::read(&mut s)?;
    if f.kind != ATTACHED {
        return Err(invalid());
    }
    Frame::json(SNAPSHOT, 3, f.epoch, json!({})).write(&mut s)?;
    let f = Frame::read(&mut s)?;
    if f.kind != SNAPSHOT_REPLY {
        return Err(invalid());
    }
    f.value()
}
