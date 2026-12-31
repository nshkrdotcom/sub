//! Private local attachment. One candidate handshake at a time, no task per
//! peer. The session owner decides whether to grant the authenticated takeover.
//! Same-principal workloads are trusted; this is not a sandbox.
use crate::{AUTH, CHALLENGE, bootstrap::Anchor};
use bytes::Bytes;
use futures_util::{Sink, SinkExt, Stream, StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{io, path::Path, time::Duration};
use sub_wire::*;
use tokio::time::timeout;

const AUTH_LIMIT: Duration = Duration::from_secs(1);
const AUTH_PACKET: usize = 4096;
const DOMAIN: &[u8] = b"sub-local-sp3/attach\0";

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
use hex::encode as hex;
use hmac::{Hmac, Mac};
pub(crate) use sub_custody::random;

fn tag(key: &[u8; 32], transcript: &[u8], role: &[u8]) -> Hmac<Sha256> {
    let mut h = Hmac::<Sha256>::new_from_slice(key).expect("fixed key");
    h.update(transcript);
    h.update(role);
    h
}
fn mac(key: &[u8; 32], transcript: &[u8], role: &[u8]) -> [u8; 32] {
    tag(key, transcript, role).finalize().into_bytes().into()
}
fn matches_proof(proof: &str, expected: Hmac<Sha256>) -> bool {
    let mut bytes = [0; 32];
    fixed_hex(proof, 32)
        && hex::decode_to_slice(proof, &mut bytes).is_ok()
        && expected.verify_slice(&bytes).is_ok()
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct LocalHello {
    namespace_id: String,
    session_id: String,
    incarnation: String,
    artifact: String,
    minor: u8,
    client_nonce: String,
    mode: String,
    expected_epoch: Option<String>,
    attach_id: Option<String>,
}
pub(crate) struct Claim {
    pub mode: String,
    pub expected_epoch: Option<String>,
    pub attach_id: Option<String>,
    pub auth: Frame,
    transcript: Vec<u8>,
}
impl Claim {
    pub fn accepts(&self, epoch: u64, last: Option<&str>) -> bool {
        self.attach_id.as_deref() != last
            && match self.mode.as_str() {
                "connect" => epoch == 0 && self.expected_epoch.is_none(),
                "takeover" => {
                    epoch > 0 && self.expected_epoch.as_deref() == Some(&epoch.to_string())
                }
                _ => false,
            }
    }
}
fn field(data: &mut Vec<u8>, s: &str) {
    data.extend_from_slice(&(s.len() as u32).to_be_bytes());
    data.extend_from_slice(s.as_bytes());
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Proof {
    proof: String,
}

pub struct Authority {
    anchor: Anchor,
    key: [u8; 32],
}
impl Authority {
    pub(crate) fn new(anchor: Anchor, key: [u8; 32]) -> Self {
        Self { anchor, key }
    }
    fn transcript(&self, hello: &LocalHello, nonce: &str) -> Vec<u8> {
        let mut t = DOMAIN.to_vec();
        for v in [
            &hello.client_nonce[..],
            nonce,
            &self.anchor.hash(),
            &hello.mode,
            hello.expected_epoch.as_deref().unwrap_or_default(),
            hello.attach_id.as_deref().unwrap_or_default(),
        ] {
            field(&mut t, v);
        }
        t
    }
    pub(crate) fn inspection(&self, c: &Claim, result: serde_json::Value) -> io::Result<Bytes> {
        let snapshot = serde_json::to_string(&result)?;
        let mut t = c.transcript.clone();
        t.extend_from_slice(b"inspect-result");
        field(&mut t, &snapshot);
        c.auth.respond(
            SNAPSHOT_REPLY,
            0,
            json!({"snapshot":snapshot,"proof":hex(mac(&self.key,&t,b""))}),
        )
    }
    async fn authenticate<I, O>(
        &self,
        input: &mut I,
        out: &mut O,
        nonce: String,
    ) -> io::Result<Claim>
    where
        I: Stream<Item = io::Result<Bytes>> + Unpin,
        O: Sink<Bytes, Error = io::Error> + Unpin,
    {
        let h = Frame::decode(
            input
                .try_next()
                .await?
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        )?;
        if h.kind != HELLO || h.epoch != 0 || h.request != 1
            || h.subject != Subject::control([&self.anchor.ids[0], &self.anchor.ids[1], &self.anchor.ids[2]])? {
            return Err(invalid());
        }
        let hello = LocalHello::deserialize(h.value()?).map_err(|_| invalid())?;
        if hello.minor != 0
            || !fixed_hex(&hello.client_nonce, 32)
            || [&hello.namespace_id, &hello.session_id, &hello.incarnation]
                != [
                    &self.anchor.ids[0],
                    &self.anchor.ids[1],
                    &self.anchor.ids[2],
                ]
            || hello.artifact != self.anchor.artifact
        {
            return Err(invalid());
        }
        let transcript = self.transcript(&hello, &nonce);
        let response =
            json!({"server_nonce":nonce,"proof":hex(mac(&self.key, &transcript, b"server"))});
        out.send(h.respond(CHALLENGE, 0, response)?).await?;
        let a = Frame::decode(
            input
                .try_next()
                .await?
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        )?;
        if a.kind != AUTH || a.epoch != 0 || a.request != 2 || a.subject != h.subject {
            return Err(invalid());
        }
        let proof = Proof::deserialize(a.value()?).map_err(|_| invalid())?;
        if !matches_proof(&proof.proof, tag(&self.key, &transcript, b"client")) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        if hello.mode == "inspect" {
            if hello.expected_epoch.is_some() || hello.attach_id.is_some() {
                return Err(invalid());
            }
        } else if !hello
            .attach_id
            .as_ref()
            .is_some_and(|id| fixed_hex(id, 16) && id != "00000000000000000000000000000000")
        {
            return Err(invalid());
        }
        Ok(Claim {
            mode: hello.mode,
            expected_epoch: hello.expected_epoch,
            attach_id: hello.attach_id,
            auth: a,
            transcript,
        })
    }
}

#[cfg(target_os = "linux")]
type Peer = tokio::net::UnixStream;
#[cfg(windows)]
type PipeServer = tokio::net::windows::named_pipe::NamedPipeServer;

// The last split half must disconnect the server instance before dropping it.
// A pending overlapped write can otherwise keep an old connection alive even
// after its logical epoch has been retired. Do not flush a fenced peer: its
// unread frames are obsolete, and only owner-confirmed ACKs survive takeover.
#[cfg(windows)]
struct Peer(PipeServer);

#[cfg(windows)]
impl Drop for Peer {
    fn drop(&mut self) {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::IO::CancelIoEx;

        // Explicitly cancel server-side IOCP operations, including writes.
        // Dropping a Mio pipe can deliberately leave writes in flight. Keep
        // buffers owned by Tokio/Mio until completion; we never reuse this
        // pipe or its OVERLAPPED structures for a replacement attachment.
        // SAFETY: this is the live server handle; null selects its pending
        // operations. Cancellation is a request, not a completion witness.
        unsafe {
            CancelIoEx(self.0.as_raw_handle(), std::ptr::null());
        }
        // Force the client off without waiting for it to consume old output.
        // Already-disconnected peers may report an error; drop still retires
        // this handle. No authority or retained bytes live in this wrapper.
        let _ = self.0.disconnect();
    }
}

#[cfg(windows)]
impl tokio::io::AsyncRead for Peer {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        tokio::io::AsyncRead::poll_read(std::pin::Pin::new(&mut self.0), cx, buf)
    }
}

#[cfg(windows)]
impl tokio::io::AsyncWrite for Peer {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        tokio::io::AsyncWrite::poll_write(std::pin::Pin::new(&mut self.0), cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        tokio::io::AsyncWrite::poll_flush(std::pin::Pin::new(&mut self.0), cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        tokio::io::AsyncWrite::poll_shutdown(std::pin::Pin::new(&mut self.0), cx)
    }
}

#[cfg(target_os = "linux")]
pub(crate) struct Listener {
    socket: tokio::net::UnixListener,
    path: std::path::PathBuf,
}
#[cfg(target_os = "linux")]
impl Listener {
    pub(crate) fn bind(endpoint: &str, _dir: &Path) -> io::Result<Self> {
        use std::os::unix::fs::PermissionsExt;
        let socket = tokio::net::UnixListener::bind(endpoint)?;
        let value = Self {
            socket,
            path: endpoint.into(),
        };
        std::fs::set_permissions(&value.path, std::fs::Permissions::from_mode(0o600))?;
        Ok(value)
    }
    async fn accept(&mut self) -> io::Result<Peer> {
        loop {
            let (peer, _) = self.socket.accept().await?;
            if peer
                .peer_cred()
                .is_ok_and(|c| c.uid() == rustix::process::geteuid().as_raw())
            {
                return Ok(peer);
            }
            tokio::task::yield_now().await;
        }
    }
}
#[cfg(target_os = "linux")]
impl Drop for Listener {
    fn drop(&mut self) {
        // The owner has lifetime exclusion; parent is private and trusted.
        // Hard death may leave this typed, non-reused entry in the tombstone.
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(windows)]
pub(crate) struct Listener {
    name: String,
    dir: std::path::PathBuf,
    next: PipeServer,
}
#[cfg(windows)]
impl Listener {
    pub(crate) fn bind(endpoint: &str, dir: &Path) -> io::Result<Self> {
        Ok(Self {
            name: endpoint.into(),
            dir: dir.into(),
            next: pipe(endpoint, dir, true)?,
        })
    }
    async fn accept(&mut self) -> io::Result<Peer> {
        loop {
            let connected = self.next.connect().await;
            // Keep a listening instance continuously present. At most one active
            // peer, one handshake, and one waiting instance; no unbounded tasks.
            let connected = match connected {
                Ok(()) => true,
                Err(e) if matches!(e.raw_os_error(), Some(109 | 232 | 233)) => false,
                Err(e) => return Err(e),
            };
            // A retired handle can still be counted by the kernel until
            // overlapped completion is processed. Do not turn temporary
            // exhaustion of our three-instance cap into owner death. The
            // pending listener future sleeps alongside normal owner progress.
            // Keep the already connected instance; no repeated ConnectNamedPipe
            // or authentication before the next listening instance exists.
            use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
            let mut retry = Duration::from_millis(5);
            let next = loop {
                match pipe(&self.name, &self.dir, false) {
                    Ok(next) => break next,
                    Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                        tokio::time::sleep(retry).await;
                        retry = (retry * 2).min(Duration::from_millis(50));
                    }
                    Err(e) => return Err(e),
                }
            };
            let old = std::mem::replace(&mut self.next, next);
            if connected {
                return Ok(Peer(old));
            }
            // An opening peer can leave before ConnectNamedPipe completes.
            // This is an attachment failure, not permission to kill the owner.
            drop(Peer(old));
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(windows)]
fn pipe(name: &str, dir: &Path, first: bool) -> io::Result<PipeServer> {
    use std::{
        fs::OpenOptions,
        os::windows::{fs::OpenOptionsExt, io::AsRawHandle},
        ptr::null_mut,
    };
    use tokio::net::windows::named_pipe::ServerOptions;
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::{
            Authorization::{GetSecurityInfo, SE_FILE_OBJECT},
            *,
        },
        Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT},
    };
    // Reuse the private, owner/SYSTEM-only directory descriptor. The trusted
    // namespace was validated by bootstrap; check again before each create.
    crate::bootstrap::check_rendezvous_dir(dir)?;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(dir)?;
    // SAFETY: GetSecurityInfo allocates the descriptor; the live descriptor
    // and SECURITY_ATTRIBUTES outlive the synchronous CreateNamedPipe call.
    unsafe {
        let mut sd = null_mut();
        let status = GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            null_mut(),
            null_mut(),
            &mut sd,
        );
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        let mut attributes = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd,
            bInheritHandle: 0,
        };
        let result = ServerOptions::new()
            .first_pipe_instance(first)
            .max_instances(3)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(name, (&raw mut attributes).cast());
        LocalFree(sd);
        result
    }
}

impl Listener {
    pub(crate) async fn authenticated(
        &mut self,
        auth: &Authority,
    ) -> io::Result<(
        impl Stream<Item = io::Result<Bytes>> + Unpin + use<>,
        impl Sink<Bytes, Error = io::Error> + Unpin + use<>,
        Claim,
    )> {
        loop {
            let peer = self.accept().await?;
            let (read, write) = tokio::io::split(peer);
            // Same persistent framing continues after AUTH; no loss of bytes
            // read ahead. One bounded frame parser before authentication.
            let mut input = sub_wire::frame_reader(read, AUTH_PACKET);
            let mut out = sub_wire::writer(write);
            // An unavailable RNG is an owner failure, not a bad peer.
            let nonce = hex(random()?);
            let result = {
                let mut preauth = (&mut input).map(sub_wire::packet_bytes);
                timeout(AUTH_LIMIT, auth.authenticate(&mut preauth, &mut out, nonce)).await
            };
            if let Ok(Ok(takeover)) = result {
                input
                    .decoder_mut()
                    .set_max_frame_length(sub_wire::MAX_PACKET);
                return Ok((input.map(sub_wire::packet_bytes), out, takeover));
            }
            // Invalid credentials, EOF, and handshake timeout cannot retire
            // the existing writer or refresh its session deadlines.
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(windows)]
pub(crate) async fn bridge(endpoint: &str, report: Vec<u8>) -> io::Result<()> {
    use futures_util::future::{Either, select};
    use std::pin::pin;
    use tokio::net::windows::named_pipe::ClientOptions;
    let peer = ClientOptions::new().open(endpoint)?;
    let (mut from_peer, mut to_peer) = tokio::io::split(peer);
    let (mut input, mut output) = sub_guardian::inherited()?;
    // The same verified observation selects this pipe and supplies the
    // controller's first packet. Flush it before forwarding any peer traffic.
    sub_wire::writer(&mut output)
        .send(Bytes::from(report))
        .await?;
    // Raw bounded byte copy only. No key, parser, session state, replay, or
    // launch policy. The controller must authenticate the actual peer.
    match select(
        pin!(tokio::io::copy(&mut input, &mut to_peer)),
        pin!(tokio::io::copy(&mut from_peer, &mut output)),
    )
    .await
    {
        Either::Left((r, _)) => r.map(|_| ()),
        Either::Right((r, _)) => r.map(|_| ()),
    }
}

// The management client uses the same authenticated takeover and scoped CANCEL
// as a replacement controller. It never learns a PID from an untrusted caller.
pub async fn handshake(
    endpoint: &str,
    auth: &Authority,
    mode: &str,
    expected_epoch: Option<String>,
    attach_id: Option<String>,
) -> io::Result<(
    impl Stream<Item = io::Result<Bytes>> + Unpin + use<>,
    impl Sink<Bytes, Error = io::Error> + Unpin + use<>,
    serde_json::Value,
)> {
    use sub_guardian::control::packet;
    #[cfg(windows)]
    let peer = tokio::net::windows::named_pipe::ClientOptions::new().open(endpoint)?;
    #[cfg(target_os = "linux")]
    let peer = tokio::net::UnixStream::connect(endpoint).await?;
    let (read, write) = tokio::io::split(peer);
    let mut input = sub_wire::packets(read);
    let mut out = sub_wire::writer(write);
    let [namespace_id, session_id, incarnation] = auth.anchor.ids.clone();
    let hello = LocalHello {
        namespace_id,
        session_id,
        incarnation,
        artifact: auth.anchor.artifact.clone(),
        minor: 0,
        client_nonce: hex(random()?),
        mode: mode.into(),
        expected_epoch,
        attach_id,
    };
    let subject = Subject::control([&auth.anchor.ids[0], &auth.anchor.ids[1], &auth.anchor.ids[2]])?;
    let request = Frame::decode(packet(HELLO, 1, 0, subject, json!(hello))?)?;
    let context = *request.context();
    out.send(request.into_packet()).await?;
    let challenge = Frame::decode(input.try_next().await?.ok_or_else(invalid)?)?;
    let value = challenge.value()?;
    let nonce = value["server_nonce"].as_str().ok_or_else(invalid)?;
    if (challenge.kind, challenge.request, challenge.epoch) != (CHALLENGE, 1, 0)
        || challenge.subject != subject
        || challenge.context() != &context
        || !fixed_hex(nonce, 32)
    {
        return Err(invalid());
    }
    let transcript = auth.transcript(&hello, nonce);
    if !matches_proof(
        value["proof"].as_str().ok_or_else(invalid)?,
        tag(&auth.key, &transcript, b"server"),
    ) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let request = Frame::decode(packet(
        AUTH,
        2,
        0,
        subject,
        json!({"proof":hex(mac(&auth.key,&transcript,b"client"))}),
    )?)?;
    let context = *request.context();
    out.send(request.into_packet()).await?;
    let attached = Frame::decode(input.try_next().await?.ok_or_else(invalid)?)?;
    if attached.context() != &context || attached.subject != subject {
        return Err(invalid());
    }
    if mode == "inspect" {
        if (attached.kind, attached.request, attached.epoch) != (SNAPSHOT_REPLY, 2, 0) {
            return Err(invalid());
        }
        let value = attached.value()?;
        let raw = value["snapshot"].as_str().ok_or_else(invalid)?;
        let mut t = transcript;
        t.extend_from_slice(b"inspect-result");
        field(&mut t, raw);
        if !matches_proof(
            value["proof"].as_str().ok_or_else(invalid)?,
            tag(&auth.key, &t, b""),
        ) {
            return Err(invalid());
        }
        return Ok((input, out, serde_json::from_str(raw)?));
    }
    let epoch = attached.epoch;
    let expected = hello
        .expected_epoch
        .as_deref()
        .unwrap_or("0")
        .parse::<u64>()
        .map_err(|_| invalid())?;
    if (attached.kind, attached.request) != (ATTACHED, 2) || expected.checked_add(1) != Some(epoch)
    {
        return Err(invalid());
    }
    let value = attached.value()?;
    if value["attachment_epoch"].as_str() != Some(epoch.to_string().as_str())
        || value["attach_id"] != json!(hello.attach_id)
    {
        return Err(invalid());
    }
    Ok((input, out, value.clone()))
}
// An unstarted cancellation has no root exit to produce a final event.
// A prepared owner also has no PID, but must still be cancelled first.
fn ready_for_settlement(state: &Value) -> bool {
    state["phase"] == "finalized"
        || (state["phase"] == "finalizing"
            && state["pid"] == Value::Null
            && matches!(state["control_request"].as_str(), Some("cancel" | "kill")))
}

pub(crate) async fn stop_owner(endpoint: &str, auth: Authority) -> io::Result<()> {
    use sub_guardian::control::packet;
    let subject = Subject::control([&auth.anchor.ids[0], &auth.anchor.ids[1], &auth.anchor.ids[2]])?;
    let (_, _, observed) = handshake(endpoint, &auth, "inspect", None, None).await?;
    let epoch = observed["attachment_epoch"].as_str().map(str::to_owned);
    let mode = if epoch.is_some() {
        "takeover"
    } else {
        "connect"
    };
    let (mut input, mut out, attached) = handshake(
        endpoint,
        &auth,
        mode,
        epoch,
        Some(hex(random()?)[..32].into()),
    )
    .await?;
    let epoch = attached["attachment_epoch"]
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(invalid)?;
    let state = &attached["state_summary"];
    if state["namespace_id"] != auth.anchor.ids[0]
        || state["session_id"] != auth.anchor.ids[1]
        || state["incarnation"] != auth.anchor.ids[2]
    {
        return Err(invalid());
    }
    let mut request = 2;
    let mut final_seen = ready_for_settlement(state);
    if !final_seen && state["control_request"] == "none" {
        request += 1;
        out.send(packet(
            CANCEL,
            request,
            epoch,
            subject,
            json!({"scope":"containment"}),
        )?)
        .await?;
    }
    let barrier = json!({"await_settlement":true});
    let mut pending = None;
    loop {
        if final_seen && pending.is_none() {
            request += 1;
            out.send(packet(PING, request, epoch, subject, barrier.clone())?)
                .await?;
            pending = Some(request);
        }
        let frame = Frame::decode(input.try_next().await?.ok_or_else(invalid)?)?;
        if frame.epoch != epoch {
            return Err(invalid());
        }
        let value = frame.value()?;
        match frame.kind {
            PONG if pending == Some(frame.request) && value == &barrier => return Ok(()),
            EVENT if frame.request == 0 => {
                if ready_for_settlement(&value["snapshot"]) {
                    final_seen = true;
                } else if !final_seen {
                    request += 1;
                    out.send(packet(
                        EVENT_ACK,
                        request,
                        epoch,
                        subject,
                        json!({"event_seq":value["event_seq"]}),
                    )?)
                    .await?;
                }
            }
            REPLY if value["status"] == "ok" => {
                final_seen |= ready_for_settlement(&value["result"]);
            }
            _ => return Err(invalid()),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use std::io::{Read, Write};
    #[cfg(windows)]
    use std::time::Instant;

    // Use the OS client directly, without a framed reader or an asynchronous
    // read-ahead buffer. A successful peek must be actual unread kernel data.
    #[cfg(target_os = "linux")]
    type RawClient = std::os::unix::net::UnixStream;
    #[cfg(windows)]
    type RawClient = std::fs::File;

    pub(crate) struct RawPeer {
        client: RawClient,
        pending_event: Option<u64>,
        subject: Option<Subject>,
    }

    const PEER_WAIT: Duration = Duration::from_secs(5);

    fn closed(error: &io::Error) -> bool {
        matches!(
            error.kind(),
            io::ErrorKind::UnexpectedEof
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::NotConnected
        ) || (cfg!(windows) && matches!(error.raw_os_error(), Some(109 | 232 | 233)))
    }

    impl RawPeer {
        pub(crate) fn try_open(endpoint: &str) -> io::Result<Self> {
            #[cfg(target_os = "linux")]
            let client = {
                let stream = RawClient::connect(endpoint)?;
                stream.set_write_timeout(Some(PEER_WAIT))?;
                stream
            };
            #[cfg(windows)]
            let client = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(endpoint)?;
            Ok(Self {
                client,
                pending_event: None,
                subject: None,
            })
        }

        pub(crate) fn open(endpoint: &str) -> io::Result<Self> {
            #[cfg(target_os = "linux")]
            return Self::try_open(endpoint);
            #[cfg(windows)]
            {
                use windows_sys::Win32::{
                    Foundation::ERROR_PIPE_BUSY, System::Pipes::WaitNamedPipeW,
                };
                let until = Instant::now() + PEER_WAIT;
                let name: Vec<_> = endpoint.encode_utf16().chain([0]).collect();
                loop {
                    match Self::try_open(endpoint) {
                        Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                            let left = until
                                .checked_duration_since(Instant::now())
                                .ok_or(io::ErrorKind::TimedOut)?;
                            // SAFETY: terminated pipe name remains valid for this bounded wait.
                            if unsafe {
                                WaitNamedPipeW(name.as_ptr(), left.as_millis().max(1) as u32)
                            } == 0
                            {
                                return Err(io::Error::last_os_error());
                            }
                        }
                        result => return result,
                    }
                }
            }
        }

        #[cfg(target_os = "linux")]
        fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
            use std::os::fd::AsRawFd;
            // SAFETY: the socket and writable buffer remain live throughout
            // the synchronous non-consuming, non-blocking recv.
            let n = unsafe {
                libc::recv(
                    self.client.as_raw_fd(),
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                    libc::MSG_PEEK | libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::WouldBlock {
                    return Ok(0);
                }
                return Err(error);
            }
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            Ok(n as usize)
        }

        #[cfg(windows)]
        fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
            use std::{os::windows::io::AsRawHandle, ptr::null_mut};
            use windows_sys::Win32::System::Pipes::PeekNamedPipe;

            let mut copied = 0;
            // SAFETY: the synchronous client and writable buffer remain live.
            if unsafe {
                PeekNamedPipe(
                    self.client.as_raw_handle(),
                    buf.as_mut_ptr().cast(),
                    buf.len() as u32,
                    &mut copied,
                    null_mut(),
                    null_mut(),
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(copied as usize)
        }

        // A single blocking operation at a time. No buffered reader can
        // pull the deliberately unread PONG out of the kernel.
        fn exchange<T: Send + 'static>(
            &self,
            operation: impl FnOnce(RawClient) -> io::Result<T> + Send + 'static,
        ) -> io::Result<T> {
            let client = self.client.try_clone()?;
            crate::bootstrap::bounded(
                PEER_WAIT,
                || io::ErrorKind::TimedOut.into(),
                move || operation(client),
            )
        }

        fn receive(&self) -> io::Result<Frame> {
            self.exchange(|mut client| {
                let mut prefix = [0; 4];
                client.read_exact(&mut prefix)?;
                let size = u32::from_be_bytes(prefix) as usize;
                if !(sub_wire::HEADER..=sub_wire::MAX_PACKET).contains(&size) {
                    return Err(invalid());
                }
                let mut body = vec![0; size];
                client.read_exact(&mut body)?;
                Frame::decode(Bytes::from(body))
            })
        }

        pub(crate) fn send(&mut self, frame: Frame) -> io::Result<()> {
            let body = frame.into_packet();
            let mut packet = Vec::with_capacity(4 + body.len());
            packet.extend_from_slice(&(body.len() as u32).to_be_bytes());
            packet.extend_from_slice(&body);
            self.exchange(move |mut client| client.write_all(&packet))
        }

        pub(crate) fn send_partial(&mut self, frame: Frame) -> io::Result<()> {
            let body = frame.into_packet();
            // Send the actual length and native frame header, withholding the complete
            // control body. It is not an accepted command.
            assert!(body.len() > 24);
            let mut packet = Vec::with_capacity(28);
            packet.extend_from_slice(&(body.len() as u32).to_be_bytes());
            packet.extend_from_slice(&body[..24]);
            self.exchange(move |mut client| client.write_all(&packet))
        }

        fn hello(&mut self, anchor: &Anchor, takeover: u64) -> io::Result<LocalHello> {
            let hello = LocalHello {
                namespace_id: anchor.ids[0].clone(),
                session_id: anchor.ids[1].clone(),
                incarnation: anchor.ids[2].clone(),
                artifact: anchor.artifact.clone(),
                minor: 0,
                client_nonce: hex(random()?),
                mode: if takeover > 0 { "takeover" } else { "connect" }.into(),
                expected_epoch: (takeover > 0).then(|| takeover.to_string()),
                attach_id: Some(hex(random()?)[..32].to_owned()),
            };
            let payload = json!(hello);
            let subject = Subject::control([&anchor.ids[0], &anchor.ids[1], &anchor.ids[2]])?;
            self.subject = Some(subject);
            self.send(Frame::decode(sub_guardian::control::packet(
                HELLO, 1, 0, subject, payload,
            )?)?)?;
            Ok(hello)
        }

        pub(crate) fn wrong_identity(&mut self, anchor: &Anchor) -> io::Result<()> {
            let mut wrong = anchor.clone();
            wrong.artifact = "ff".repeat(32);
            self.hello(&wrong, 1)?;
            self.expect_closed(false)
        }

        pub(crate) fn challenge(
            &mut self,
            anchor: &Anchor,
            key: &[u8; 32],
            takeover: u64,
        ) -> io::Result<String> {
            let hello = self.hello(anchor, takeover)?;
            let response = self.receive()?;
            assert_eq!(
                (response.kind, response.request, response.epoch),
                (CHALLENGE, 1, 0)
            );
            let payload = response.value()?;
            let nonce = payload["server_nonce"].as_str().ok_or_else(invalid)?;
            assert!(fixed_hex(nonce, 32));
            let authority = Authority::new(anchor.clone(), *key);
            let transcript = authority.transcript(&hello, nonce);
            let server = payload["proof"].as_str().ok_or_else(invalid)?;
            assert!(matches_proof(server, tag(key, &transcript, b"server")));
            Ok(hex(mac(key, &transcript, b"client")))
        }

        pub(crate) fn prove(&mut self, proof: &str) -> io::Result<()> {
            self.send(Frame::decode(sub_guardian::control::packet(
                AUTH,
                2,
                0,
                self.subject.ok_or_else(invalid)?,
                json!({"proof":proof}),
            )?)?)
        }

        pub(crate) fn attach(
            &mut self,
            anchor: &Anchor,
            key: &[u8; 32],
            takeover: bool,
            epoch: u64,
        ) -> io::Result<Frame> {
            let proof = self.challenge(anchor, key, if takeover { epoch - 1 } else { 0 })?;
            self.prove(&proof)?;
            let attached = self.receive()?;
            assert_eq!(
                (attached.kind, attached.request, attached.epoch),
                (ATTACHED, 2, epoch)
            );
            assert_eq!(attached.value()?["attachment_epoch"], epoch.to_string());
            Ok(attached)
        }

        pub(crate) fn call(&mut self, frame: Frame, expected: u8) -> io::Result<Frame> {
            let (request, epoch) = (frame.request, frame.epoch);
            self.send(frame)?;
            loop {
                let response = self.receive()?;
                assert_eq!(response.epoch, epoch);
                if response.kind == EVENT {
                    assert!(self.pending_event.is_none(), "second unacknowledged event");
                    assert_eq!(response.request, 0);
                    self.pending_event = Some(
                        response.value()?["event_seq"]
                            .as_u64()
                            .ok_or_else(invalid)?,
                    );
                    continue;
                }
                assert_eq!((response.kind, response.request), (expected, request));
                return Ok(response);
            }
        }

        pub(crate) fn consume_event(&mut self, epoch: u64) -> io::Result<()> {
            // Leave the one event unacknowledged. No unrelated event may be
            // queued ahead of the deliberately unread correlated PONG.
            if self.pending_event.is_none() {
                let frame = self.receive()?;
                assert_eq!((frame.kind, frame.request, frame.epoch), (EVENT, 0, epoch));
                self.pending_event =
                    Some(frame.value()?["event_seq"].as_u64().ok_or_else(invalid)?);
            }
            Ok(())
        }

        pub(crate) fn change(&mut self, request: u64, epoch: u64) -> io::Result<()> {
            self.consume_event(epoch)?;
            let seq = self.pending_event.take().unwrap();
            let ack = Frame::decode(sub_guardian::control::packet(
                EVENT_ACK,
                request,
                epoch,
                self.subject.ok_or_else(invalid)?,
                json!({"event_seq":seq}),
            )?)?;
            assert_eq!(self.call(ack, REPLY)?.value()?["result"]["event_seq"], seq);
            Ok(())
        }

        pub(crate) fn unread_pong(&self, body: &[u8]) -> io::Result<usize> {
            let mut buf = vec![0; sub_wire::MAX_PACKET + 4];
            let n = self.peek(&mut buf)?;
            assert!(n >= 28, "missing unread header: {n}");
            assert_eq!(&buf[..4], &(body.len() as u32).to_be_bytes());
            assert_eq!(&buf[4..28], &body[..24], "wrong unread response");
            Ok(n)
        }

        pub(crate) fn expect_closed(&self, drain: bool) -> io::Result<()> {
            self.exchange(move |mut client| {
                let mut buf = [0; 4096];
                let mut total = 0;
                loop {
                    match client.read(&mut buf) {
                        Ok(0) => return Ok(()),
                        Ok(n) => {
                            assert!(drain, "refused peer received {n} unexpected bytes");
                            total += n;
                            assert!(
                                total <= 2 * (sub_wire::MAX_PACKET + 4),
                                "unexpected retired-peer backlog"
                            );
                        }
                        Err(error) if closed(&error) => return Ok(()),
                        Err(error) => return Err(error),
                    }
                }
            })
        }
    }

    #[cfg(windows)]
    #[test]
    fn local_windows_listener_survives_instance_exhaustion() -> io::Result<()> {
        use crate::bootstrap::tests::Fixture;
        use std::pin::pin;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::windows::named_pipe::ClientOptions;

        let fixture = Fixture::new(&"11".repeat(16), &"22".repeat(32), 30_000)?;
        let mut reservation = fixture.reserve_and_claim()?;
        let other_fixture = Fixture::new(&"11".repeat(16), &"22".repeat(32), 30_000)?;
        let mut other_reservation = other_fixture.reserve_and_claim()?;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let (mut listener, _) = reservation.listen()?;
                // Separate private directories with the same fixture
                // namespace/session IDs must bind simultaneously on Windows.
                let (mut other, _) = other_reservation.listen()?;
                assert_ne!(listener.name, other.name);
                let mut other_client = ClientOptions::new().open(&other.name)?;
                let mut other_peer = timeout(AUTH_LIMIT, other.accept()).await??;
                timeout(AUTH_LIMIT, other_peer.write_all(b"c")).await??;
                let mut witness = [0];
                timeout(AUTH_LIMIT, other_client.read_exact(&mut witness)).await??;
                assert_eq!(&witness, b"c");

                let mut client = ClientOptions::new().open(&listener.name)?;
                let mut active = timeout(AUTH_LIMIT, listener.accept()).await??;
                // The second client occupies the only waiting instance.
                let mut candidate = ClientOptions::new().open(&listener.name)?;
                // Deliberately occupy the third kernel slot before accept
                // tries to replenish it. This fails immediately on C.
                let occupied = pipe(&listener.name, &listener.dir, false)?;
                match pipe(&listener.name, &listener.dir, false) {
                    Err(e) => assert_eq!(
                        e.raw_os_error(),
                        Some(windows_sys::Win32::Foundation::ERROR_PIPE_BUSY as i32)
                    ),
                    Ok(_) => panic!("kernel instance cap was not enforced"),
                }
                let mut accept = pin!(listener.accept());
                assert!(
                    futures_util::FutureExt::now_or_never(accept.as_mut()).is_none(),
                    "instance exhaustion must wait rather than end the owner"
                );
                // Existing connections are still usable during replenishment.
                timeout(AUTH_LIMIT, active.write_all(b"a")).await??;
                let mut byte = [0];
                timeout(AUTH_LIMIT, client.read_exact(&mut byte)).await??;
                assert_eq!(&byte, b"a");
                assert!(futures_util::FutureExt::now_or_never(accept.as_mut()).is_none());
                drop(occupied);
                let mut next = timeout(AUTH_LIMIT, accept).await??;
                timeout(AUTH_LIMIT, next.write_all(b"b")).await??;
                timeout(AUTH_LIMIT, candidate.read_exact(&mut byte)).await??;
                assert_eq!(&byte, b"b");
                // A new listener was created without replacing the first
                // peer or starting an additional owner or task.
                drop(active);
                drop(next);
                drop(other_client);
                drop(other_peer);
                drop(other);
                Ok(())
            })
    }

    #[test]
    fn local_hmac_known_answer() {
        let mut key = [0; 32];
        key[..20].fill(0x0b);
        let result = mac(&key, b"Hi There", b"");
        assert_eq!(
            hex(result),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        assert!(matches_proof(&hex(result), tag(&key, b"Hi There", b"")));
        assert!(!matches_proof(
            &"00".repeat(32),
            tag(&key, b"Hi There", b"")
        ));
        assert_ne!(mac(&key, b"same", b"client"), mac(&key, b"same", b"server"));
    }
}
