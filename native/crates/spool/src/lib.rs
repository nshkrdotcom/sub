//! Bounded native retention and session directory operations.
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
use sub_guardian_core::StreamState;
use sub_protocol::{fixed, invalid, parse_json, random};
pub const SEGMENT: usize = 256 * 1024;
pub const RESERVATION: u64 = 64 * 1024 * 1024;
pub const DISK_QUOTA: u64 = 2 * 1024 * 1024 * 1024;
pub const MAX_SESSIONS: usize = 256;
fn err(s: &str) -> io::Error {
    io::Error::other(s)
}
fn private_dir(p: &Path) -> io::Result<()> {
    if !p.exists() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(p)?;
        }
        #[cfg(not(unix))]
        fs::create_dir(p)?;
    }
    let m = fs::symlink_metadata(p)?;
    if !m.is_dir() || m.file_type().is_symlink() {
        return Err(err("unsafe state directory"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if m.mode() & 0o077 != 0 || m.uid() != unsafe { libc::geteuid() } {
            return Err(err(
                "state directory must be private and owned by current user",
            ));
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if m.file_attributes() & 0x400 != 0 {
            return Err(err("reparse point"));
        }
    }
    Ok(())
}
fn options() -> OpenOptions {
    let mut o = OpenOptions::new();
    o.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
    }
    o
}
fn open_lock(p: &Path, create: bool) -> io::Result<File> {
    let f = options().create(create).open(p)?;
    if !f.metadata()?.is_file() {
        return Err(err("invalid lock file"));
    }
    Ok(f)
}
pub fn locked(p: &Path, create: bool) -> io::Result<File> {
    let f = open_lock(p, create)?;
    f.try_lock_exclusive()?;
    Ok(f)
}
pub fn is_contention(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::WouldBlock || (cfg!(windows) && e.raw_os_error() == Some(33))
}
fn safe_id(s: &str) -> io::Result<()> {
    fixed::<16>(&Value::String(s.into())).map(|_| ())
}
fn atomic(p: &Path, data: &[u8]) -> io::Result<()> {
    let temp = p.with_file_name(format!(".manifest.tmp-{}", hex_string(&random::<16>())));
    let result = (|| {
        let mut f = options().create_new(true).open(&temp)?;
        f.write_all(data)?;
        f.sync_all()?;
        drop(f);
        replace(&temp, p)?;
        #[cfg(unix)]
        File::open(p.parent().ok_or_else(invalid)?)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}
#[cfg(not(windows))]
fn replace(a: &Path, b: &Path) -> io::Result<()> {
    fs::rename(a, b)
}
#[cfg(windows)]
fn replace(a: &Path, b: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };
    let a: Vec<_> = a.as_os_str().encode_wide().chain(Some(0)).collect();
    let b: Vec<_> = b.as_os_str().encode_wide().chain(Some(0)).collect();
    if unsafe {
        MoveFileExW(
            a.as_ptr(),
            b.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    } == 0
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
pub fn hex_string(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Segment {
    pub start: u64,
    pub len: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct Retained {
    pub state: StreamState,
    pub segments: VecDeque<Segment>,
}
pub struct Channel {
    pub index: Retained,
    memory: VecDeque<u8>,
    dir: Option<PathBuf>,
    code: u8,
}
impl Channel {
    pub fn new(code: u8, dir: Option<PathBuf>) -> Self {
        Self {
            index: Retained::default(),
            memory: VecDeque::new(),
            dir,
            code,
        }
    }
    pub fn retained(code: u8, dir: PathBuf, index: Retained) -> Self {
        Self {
            index,
            memory: VecDeque::new(),
            dir: Some(dir),
            code,
        }
    }
    fn file(&self, start: u64) -> PathBuf {
        self.dir
            .as_ref()
            .unwrap()
            .join(format!("{}-{start:020}.bin", self.code))
    }
    pub fn retained_end(&self) -> u64 {
        if self.dir.is_some() {
            self.index
                .segments
                .back()
                .map(|s| s.start + s.len)
                .unwrap_or(self.index.state.earliest)
        } else {
            self.index.state.earliest + self.memory.len() as u64
        }
    }
    pub fn physical(&self) -> u64 {
        if self.dir.is_some() {
            self.index.segments.iter().map(|s| s.len).sum()
        } else {
            self.memory.len() as u64
        }
    }
    pub fn append(&mut self, mut data: &[u8]) -> io::Result<()> {
        if self.dir.is_none() {
            self.memory.extend(data);
            self.index.state.next += data.len() as u64;
            return Ok(());
        }
        while !data.is_empty() {
            let start = self.index.state.next;
            let new = self
                .index
                .segments
                .back()
                .is_none_or(|s| s.len >= SEGMENT as u64 || s.start + s.len != start);
            if new {
                self.index.segments.push_back(Segment { start, len: 0 });
            }
            let s = self.index.segments.back().unwrap();
            let n = data.len().min(SEGMENT - s.len as usize);
            let p = self.file(s.start);
            let mut f = options().create(new).open(p)?;
            f.seek(SeekFrom::Start(s.len))?;
            f.write_all(&data[..n])?;
            self.index.segments.back_mut().unwrap().len += n as u64;
            self.index.state.next += n as u64;
            data = &data[n..];
        }
        Ok(())
    }
    pub fn flush(&self) -> io::Result<()> {
        if self.dir.is_some() {
            for s in &self.index.segments {
                options().open(self.file(s.start))?.sync_all()?;
            }
        }
        Ok(())
    }
    pub fn read(&self, cursor: u64, max: usize) -> io::Result<Vec<u8>> {
        let s = &self.index.state;
        if cursor < s.earliest || cursor > s.next {
            return Err(invalid());
        }
        let n = self.retained_end().saturating_sub(cursor).min(max as u64) as usize;
        if self.dir.is_none() {
            return Ok(self
                .memory
                .iter()
                .skip((cursor - s.earliest) as usize)
                .take(n)
                .copied()
                .collect());
        }
        let mut out = Vec::with_capacity(n);
        let mut pos = cursor;
        for seg in &self.index.segments {
            if seg.start + seg.len <= pos {
                continue;
            }
            if seg.start > pos {
                break;
            }
            let count = (seg.start + seg.len - pos).min((n - out.len()) as u64) as usize;
            let mut f = options().open(self.file(seg.start))?;
            f.seek(SeekFrom::Start(pos - seg.start))?;
            let old = out.len();
            out.resize(old + count, 0);
            f.read_exact(&mut out[old..])?;
            pos += count as u64;
            if out.len() == n {
                break;
            }
        }
        if out.len() != n {
            return Err(err("retained range incomplete"));
        }
        Ok(out)
    }
    pub fn trim(&mut self, through: u64) -> io::Result<()> {
        if through < self.index.state.earliest || through > self.index.state.next {
            return Err(invalid());
        }
        if self.dir.is_none() {
            let n = (through - self.index.state.earliest).min(self.memory.len() as u64);
            self.memory.drain(..n as usize);
        } else {
            while self
                .index
                .segments
                .front()
                .is_some_and(|s| s.start + s.len <= through)
            {
                let start = self.index.segments.front().unwrap().start;
                fs::remove_file(self.file(start))?;
                self.index.segments.pop_front();
            }
        }
        self.index.state.earliest = through;
        Ok(())
    }
    pub fn discard(&mut self, n: usize, reason: &str) {
        self.index.state.next += n as u64;
        self.index.state.truncated = true;
        self.index.state.reason = Some(reason.into());
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub schema: u32,
    pub namespace_id: String,
    pub session_id: String,
    pub incarnation: String,
    pub secret: String,
    pub endpoint: String,
    pub phase: String,
    pub revision: u64,
    pub reservation: u64,
    pub snapshot: Value,
    pub streams: BTreeMap<u8, Retained>,
    pub start_op: Option<String>,
    pub spec_digest: Option<String>,
    pub created_ms: u64,
    pub retention_until: Option<u64>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}
impl Manifest {
    pub fn validate(&self, id: &str, ns: &str) -> io::Result<()> {
        safe_id(id)?;
        safe_id(ns)?;
        safe_id(&self.incarnation)?;
        fixed::<32>(&Value::String(self.secret.clone()))?;
        if self.schema != 1
            || self.session_id != id
            || self.namespace_id != ns
            || !matches!(
                self.phase.as_str(),
                "prepared" | "starting" | "running" | "finalized"
            )
            || self.reservation > RESERVATION
            || self.streams.len() > 3
        {
            return Err(invalid());
        }
        if self.phase == "finalized" && self.snapshot["final"].is_null() {
            return Err(invalid());
        }
        for (code, r) in &self.streams {
            if !(1..=3).contains(code)
                || r.state.earliest > r.state.next
                || r.state.ack > r.state.next
                || r.segments.len() > 260
            {
                return Err(invalid());
            }
            let mut end = 0;
            for s in &r.segments {
                if s.start < end || s.len > SEGMENT as u64 {
                    return Err(invalid());
                }
                end = s.start.checked_add(s.len).ok_or_else(invalid)?;
                if end > r.state.next {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }
    /// A terminal result is immutable, but retained output may be acknowledged
    /// after finalization. The persisted stream indexes are the cursor authority.
    pub fn observation(&self) -> Value {
        let mut snapshot = self.snapshot.clone();
        if self.phase == "finalized" {
            let streams = self
                .streams
                .iter()
                .map(|(code, stream)| {
                    let name = match code {
                        1 => "stdout",
                        2 => "stderr",
                        _ => "terminal",
                    };
                    (name.to_owned(), stream.state.value())
                })
                .collect();
            snapshot["streams"] = Value::Object(streams);
            snapshot["retained_bytes"] = json!(
                self.streams
                    .values()
                    .flat_map(|r| r.segments.iter())
                    .map(|s| s.len)
                    .sum::<u64>()
            );
        }
        snapshot
    }
    pub fn public(&self) -> Value {
        json!({"namespace_id":self.namespace_id,"session_id":self.session_id,"incarnation":self.incarnation,"snapshot":self.observation(),"phase":self.phase})
    }
}
pub struct Namespace {
    pub root: PathBuf,
    pub id: String,
}
impl Namespace {
    pub fn open(root: &Path) -> io::Result<Self> {
        if !root.is_absolute() {
            return Err(invalid());
        }
        private_dir(root)?;
        let _admission = locked(&root.join("admission.lock"), true)?;
        private_dir(&root.join("sessions"))?;
        private_dir(&root.join(".deleting"))?;
        let p = root.join("namespace.id");
        let id = if p.exists() {
            let id = fs::read_to_string(p)?;
            safe_id(&id)?;
            id
        } else {
            let id = hex_string(&random::<16>());
            atomic(&p, id.as_bytes())?;
            id
        };
        Ok(Self {
            root: root.to_owned(),
            id,
        })
    }
    pub fn session(&self, id: &str) -> io::Result<PathBuf> {
        safe_id(id)?;
        Ok(self.root.join("sessions").join(id))
    }
    pub fn entries(&self) -> io::Result<Vec<String>> {
        let mut v = vec![];
        for e in fs::read_dir(self.root.join("sessions"))? {
            if v.len() >= MAX_SESSIONS {
                return Err(err("record limit"));
            }
            let e = e?;
            let id = e.file_name().into_string().map_err(|_| invalid())?;
            safe_id(&id)?;
            v.push(id);
        }
        v.sort();
        Ok(v)
    }
    pub fn load(&self, id: &str) -> io::Result<Manifest> {
        let p = self.session(id)?;
        if !p.is_dir() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "session not found"));
        }
        private_dir(&p)?;
        let mut b = Vec::new();
        options()
            .open(p.join("manifest.json"))?
            .take(245_761)
            .read_to_end(&mut b)?;
        let m: Manifest = serde_json::from_value(parse_json(&b)?).map_err(|_| invalid())?;
        m.validate(id, &self.id)?;
        Ok(m)
    }
    pub fn create(
        &self,
        id: &str,
        incarnation: String,
        secret: String,
        endpoint: String,
        created_ms: u64,
    ) -> io::Result<Session> {
        let _a = locked(&self.root.join("admission.lock"), true)?;
        let ids = self.entries()?;
        if ids.len() >= MAX_SESSIONS {
            return Err(err("quota_exceeded"));
        }
        let mut charge = 0u64;
        for x in ids {
            charge =
                charge.saturating_add(self.load(&x).map(|m| m.reservation).unwrap_or(RESERVATION));
        }
        if fs::read_dir(self.root.join(".deleting"))?.next().is_some() {
            return Err(err("quota_exceeded"));
        }
        if charge + RESERVATION > DISK_QUOTA {
            return Err(err("quota_exceeded"));
        }
        let p = self.session(id)?;
        if p.exists() {
            return Err(err("session_exists"));
        }
        private_dir(&p)?;
        let lock = locked(&p.join("lock"), true)?;
        private_dir(&p.join("output"))?;
        let m = Manifest {
            schema: 1,
            namespace_id: self.id.clone(),
            session_id: id.into(),
            incarnation,
            secret,
            endpoint,
            phase: "prepared".into(),
            revision: 0,
            reservation: RESERVATION,
            snapshot: json!({"phase":"prepared"}),
            streams: BTreeMap::new(),
            start_op: None,
            spec_digest: None,
            created_ms,
            retention_until: None,
            metadata: BTreeMap::new(),
        };
        let mut session = Session {
            dir: p,
            manifest: m,
            _lock: lock,
        };
        session.publish()?;
        Ok(session)
    }
    pub fn inspect(&self, id: &str) -> io::Result<(Manifest, &'static str)> {
        let _a = locked(&self.root.join("admission.lock"), true)?;
        let p = self.session(id)?;
        if !p.is_dir() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "session not found"));
        }
        match locked(&p.join("lock"), false) {
            Ok(_l) => {
                let m = self.load(id)?;
                let outcome = match m.phase.as_str() {
                    "prepared" => "never_started",
                    "starting" => "outcome_unknown",
                    "running" => "lost",
                    "finalized" => "finished",
                    _ => return Err(invalid()),
                };
                Ok((m, outcome))
            }
            Err(e) if is_contention(&e) => Ok((self.load(id)?, "unreachable")),
            Err(e) => Err(e),
        }
    }
    pub fn retained(&self, id: &str) -> io::Result<Session> {
        let _a = locked(&self.root.join("admission.lock"), true)?;
        let p = self.session(id)?;
        let lock = locked(&p.join("lock"), false)?;
        let m = self.load(id)?;
        if m.phase != "finalized" {
            return Err(err("not_finalized"));
        }
        Ok(Session {
            dir: p,
            manifest: m,
            _lock: lock,
        })
    }
    pub fn forget(&self, id: &str, incarnation: &str) -> io::Result<()> {
        let _a = locked(&self.root.join("admission.lock"), true)?;
        let p = self.session(id)?;
        let lock = locked(&p.join("lock"), false)?;
        let m = self.load(id)?;
        if m.incarnation != incarnation || !matches!(m.phase.as_str(), "finalized" | "prepared") {
            return Err(err("not_finalized"));
        }
        let dst = self.root.join(".deleting").join(id);
        drop(lock);
        fs::rename(p, &dst)?;
        fs::remove_dir_all(dst)?;
        Ok(())
    }
}
pub struct Session {
    pub dir: PathBuf,
    pub manifest: Manifest,
    _lock: File,
}
impl Session {
    pub fn publish(&mut self) -> io::Result<()> {
        self.manifest.revision += 1;
        let data = serde_json::to_vec(&self.manifest).map_err(|_| invalid())?;
        if data.len() > 245_760 {
            return Err(invalid());
        }
        atomic(&self.dir.join("manifest.json"), &data)
    }
    pub fn output(&self) -> PathBuf {
        self.dir.join("output")
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn memory_replay() {
        let mut c = Channel::new(1, None);
        c.append(b"abc\0def").unwrap();
        assert_eq!(c.read(2, 3).unwrap(), b"c\0d");
        c.trim(3).unwrap();
        assert!(c.read(0, 1).is_err());
        assert_eq!(c.read(3, 99).unwrap(), b"\0def");
    }
    #[test]
    fn native_manifest_lock_and_final() {
        let p = std::env::temp_dir().join(format!("sub-test-{}", hex_string(&random::<16>())));
        let ns = Namespace::open(&p).unwrap();
        let id = hex_string(&random::<16>());
        let inc = hex_string(&random::<16>());
        let mut s = ns
            .create(
                &id,
                inc.clone(),
                hex_string(&random::<32>()),
                "private".into(),
                0,
            )
            .unwrap();
        assert_eq!(ns.inspect(&id).unwrap().1, "unreachable");
        assert!(ns.forget(&id, &inc).is_err());
        let mut channel = Channel::new(1, Some(s.output()));
        channel.append(b"hello").unwrap();
        channel.index.state.eof = true;
        channel.flush().unwrap();
        let summary = json!({"stdout":channel.index.state.value()});
        s.manifest.phase = "finalized".into();
        s.manifest.snapshot = json!({"streams":summary,"retained_bytes":5,"final":{"root_exit":["code",0],"stream_summaries":summary}});
        s.manifest.streams.insert(1, channel.index.clone());
        s.publish().unwrap();
        let final_result = s.manifest.snapshot["final"].clone();
        drop(s);
        let mut s = ns.retained(&id).unwrap();
        let mut channel = Channel::retained(1, s.output(), s.manifest.streams[&1].clone());
        assert_eq!(channel.read(0, 5).unwrap(), b"hello");
        channel.index.state.deliver(0, 5).unwrap();
        channel.index.state.acknowledge(5).unwrap();
        // Publish the ACK and updated retained index before removing the data.
        let mut planned = channel.index.clone();
        planned.state.earliest = 5;
        planned.segments.clear();
        s.manifest.streams.insert(1, planned);
        s.publish().unwrap();
        channel.trim(5).unwrap();
        drop(s);
        let (m, outcome) = ns.inspect(&id).unwrap();
        assert_eq!(outcome, "finished");
        assert_eq!(m.snapshot["streams"]["stdout"]["ack"], "0");
        assert_eq!(m.observation()["streams"]["stdout"]["ack"], "5");
        assert_eq!(m.observation()["streams"]["stdout"]["earliest"], "5");
        assert_eq!(m.observation()["retained_bytes"], 0);
        assert_eq!(m.observation()["final"], final_result);
        ns.forget(&id, &inc).unwrap();
        fs::remove_dir_all(p).unwrap();
    }
}
