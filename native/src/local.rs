//! Private local attachment. One candidate handshake at a time, no task per
//! peer. The session owner decides whether to grant the authenticated takeover.
//! Same-principal workloads are trusted; this is not a sandbox.
use crate::{bootstrap::Anchor, wire::*};
use bytes::Bytes;
use futures_util::{Sink, SinkExt, Stream, StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{io, path::Path, time::Duration};
use tokio::time::timeout;

const AUTH_LIMIT: Duration = Duration::from_secs(1);
const AUTH_PACKET: usize = 4096;
const DOMAIN: &[u8] = b"sub-local-sp1.0/attach\0";

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(2 * bytes.len());
    for b in bytes {
        write!(&mut s, "{b:02x}").expect("String write");
    }
    s
}
#[cfg(target_os = "linux")]
pub(crate) fn random() -> io::Result<[u8; 32]> {
    use std::io::Read;
    let mut b = [0; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut b)?;
    Ok(b)
}
#[cfg(windows)]
pub(crate) fn random() -> io::Result<[u8; 32]> {
    use windows_sys::Win32::Security::Cryptography::{
        BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom,
    };
    let mut b = [0; 32];
    // SAFETY: the system-preferred RNG accepts a null algorithm handle;
    // output is exactly the length of this live array.
    let status = unsafe {
        BCryptGenRandom(
            std::ptr::null_mut(),
            b.as_mut_ptr(),
            b.len() as u32,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status != 0 {
        return Err(io::Error::other("system RNG failed"));
    }
    Ok(b)
}

// RFC 2104 HMAC-SHA-256 for a fixed, uniformly random 32-byte key. Reuse the
// pinned SHA-256 implementation; no general-purpose crypto API or new crate.
// Known-answer tests include RFC 4231 case 1 (key zero-padded to 32 bytes).
fn mac(key: &[u8; 32], transcript: &[u8], role: &[u8]) -> [u8; 32] {
    let mut inner = [0x36; 64];
    let mut outer = [0x5c; 64];
    for i in 0..32 {
        inner[i] ^= key[i];
        outer[i] ^= key[i];
    }
    let mut h = Sha256::new();
    h.update(inner);
    h.update(transcript);
    h.update(role);
    let mut out = Sha256::new();
    out.update(outer);
    out.update(h.finalize());
    out.finalize().into()
}
fn matches_proof(proof: &str, expected: &[u8; 32]) -> bool {
    if !fixed_hex(proof, 32) {
        return false;
    }
    // Fixed length, accumulate all differences rather than short-circuiting.
    // The private local principal boundary is also enforced by the OS.
    let encoded = hex(expected);
    let mut different = 0;
    for (&a, &b) in proof.as_bytes().iter().zip(encoded.as_bytes()) {
        different |= a ^ b;
    }
    std::hint::black_box(different) == 0
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalHello {
    namespace_id: String,
    session_id: String,
    incarnation: String,
    artifact: String,
    minor: u8,
    client_nonce: String,
    takeover: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Proof {
    proof: String,
}

pub(crate) struct Authority {
    anchor: Anchor,
    key: [u8; 32],
}
impl Authority {
    pub(crate) fn new(anchor: Anchor, key: [u8; 32]) -> Self {
        Self { anchor, key }
    }
    fn transcript(&self, hello: &LocalHello, nonce: &str) -> Vec<u8> {
        // All variable fields have a validated fixed ASCII width. Bind the
        // version, exact owner artifact, identity, admitted operation/digest,
        // both fresh nonces, and the requested takeover permission.
        let mut t = Vec::from(DOMAIN);
        for s in &self.anchor.ids {
            t.extend_from_slice(s.as_bytes());
        }
        for s in [
            &self.anchor.artifact,
            &self.anchor.operation,
            &self.anchor.digest,
            &hello.client_nonce,
        ] {
            t.extend_from_slice(s.as_bytes());
        }
        t.extend_from_slice(nonce.as_bytes());
        t.push(u8::from(hello.takeover));
        t
    }
    async fn authenticate<I, O>(
        &self,
        input: &mut I,
        out: &mut O,
        nonce: String,
    ) -> io::Result<bool>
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
        if h.kind != HELLO || h.epoch != 0 || h.request != 1 {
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
            json!({"server_nonce":nonce,"proof":hex(&mac(&self.key, &transcript, b"server"))});
        out.send(Frame::encode(
            CHALLENGE,
            1,
            0,
            &serde_json::to_vec(&response).map_err(io::Error::other)?,
        )?)
        .await?;
        let a = Frame::decode(
            input
                .try_next()
                .await?
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        )?;
        if a.kind != AUTH || a.epoch != 0 || a.request != 2 {
            return Err(invalid());
        }
        let proof = Proof::deserialize(a.value()?).map_err(|_| invalid())?;
        if !matches_proof(&proof.proof, &mac(&self.key, &transcript, b"client")) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(hello.takeover)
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
        // Disconnect can report that the client has already left. Drop still
        // releases the instance. No effect or session authority lives here.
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
            let next = pipe(&self.name, &self.dir, false)?;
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
        bool,
    )> {
        loop {
            let peer = self.accept().await?;
            let (read, write) = tokio::io::split(peer);
            // Same persistent framing continues after AUTH; no loss of bytes
            // read ahead. One bounded frame parser before authentication.
            let mut input = crate::frame_reader(read, AUTH_PACKET);
            let mut out = crate::writer(write);
            // An unavailable RNG is an owner failure, not a bad peer.
            let nonce = hex(&random()?);
            let result = {
                let mut preauth = (&mut input).map(crate::packet_bytes);
                timeout(AUTH_LIMIT, auth.authenticate(&mut preauth, &mut out, nonce)).await
            };
            if let Ok(Ok(takeover)) = result {
                input.decoder_mut().set_max_frame_length(crate::MAX_PACKET);
                return Ok((input.map(crate::packet_bytes), out, takeover));
            }
            // Invalid credentials, EOF, and handshake timeout cannot retire
            // the existing writer or refresh its session deadlines.
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(windows)]
pub(crate) async fn bridge(endpoint: &str) -> io::Result<()> {
    use futures_util::future::{Either, select};
    use std::pin::pin;
    use tokio::net::windows::named_pipe::ClientOptions;
    let peer = ClientOptions::new().open(endpoint)?;
    let (mut from_peer, mut to_peer) = tokio::io::split(peer);
    let (mut input, mut output) = crate::inherited()?;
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_hmac_known_answer() {
        let mut key = [0; 32];
        key[..20].fill(0x0b);
        let result = mac(&key, b"Hi There", b"");
        assert_eq!(
            hex(&result),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        assert!(matches_proof(&hex(&result), &result));
        assert!(!matches_proof(&"00".repeat(32), &result));
        assert_ne!(mac(&key, b"same", b"client"), mac(&key, b"same", b"server"));
    }
}
