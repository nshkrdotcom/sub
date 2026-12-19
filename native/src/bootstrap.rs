//! Local independent preparation. A descriptor is a discovery fact, not a
//! credential or a process-control capability. No listener exists in C2.
use crate::{startup::vm_identity, wire::fixed_hex};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::time::Instant as Deadline;

#[cfg(target_os = "linux")]
#[path = "bootstrap/linux.rs"]
mod platform;
#[cfg(windows)]
#[path = "bootstrap/windows.rs"]
mod platform;

const MAX_RECORDS: usize = 256;
const MAX_RESIDENT: usize = 32;
const MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const MAX_RECORD: u64 = 4096;
const LOCK_WAIT: Duration = Duration::from_millis(250);
const LAUNCH_WAIT: Duration = Duration::from_secs(5);
pub(crate) const NEGATIVE_TTL: Duration = Duration::from_secs(2);

fn invalid(detail: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, detail)
}
fn busy(detail: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, detail)
}
fn denied(detail: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, detail)
}

// The caller chooses the complete recovery anchor before launch. Neither a
// PID nor a path nor a mutable descriptor confers START authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Anchor {
    pub(crate) ids: [String; 3],
    pub(crate) operation: String,
    pub(crate) digest: String,
    pub(crate) bytes: u64,
    pub(crate) claim_ms: u64,
    artifact: String,
}
impl Anchor {
    fn validate(&self) -> io::Result<()> {
        if !self.ids.iter().all(|s| fixed_hex(s, 16))
            || !fixed_hex(&self.operation, 16)
            || !fixed_hex(&self.digest, 32)
            || !fixed_hex(&self.artifact, 32)
            || !(1..=64 * 1024 * 1024).contains(&self.bytes)
            || !(100..=30_000).contains(&self.claim_ms)
        {
            return Err(invalid("invalid independent anchor"));
        }
        Ok(())
    }
    fn parse(args: &[String], artifact: String) -> io::Result<Self> {
        let [ns, session, inc, operation, digest, bytes, claim_ms] = args else {
            return Err(invalid(
                "expected namespace session incarnation operation digest bytes claim_ms",
            ));
        };
        let value = Self {
            ids: [ns.clone(), session.clone(), inc.clone()],
            operation: operation.clone(),
            digest: digest.clone(),
            bytes: bytes
                .parse()
                .map_err(|_| invalid("invalid reservation bytes"))?,
            claim_ms: claim_ms
                .parse()
                .map_err(|_| invalid("invalid claim budget"))?,
            artifact,
        };
        value.validate()?;
        Ok(value)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Witness {
    pid: u32,
    identity: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Reserved,
    Prepared,
    Sealed,
    NeverStarted,
    Settled,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    schema: u32,
    profile: String,
    containment: String,
    anchor: Anchor,
    phase: Phase,
    owner: Option<Witness>,
}
impl Record {
    fn validate(&self, namespace: &str, session: &str) -> io::Result<()> {
        self.anchor.validate()?;
        if self.schema != 1
            || self.profile != "local_vm_independent"
            || self.containment != containment()
            || self.anchor.ids[0] != namespace
            || self.anchor.ids[1] != session
            || (self.phase == Phase::Reserved && self.owner.is_some())
            || (matches!(self.phase, Phase::Prepared | Phase::Sealed | Phase::Settled)
                && self.owner.is_none())
            || self
                .owner
                .as_ref()
                .is_some_and(|w| w.pid == 0 || w.identity.is_empty() || w.identity.len() > 128)
        {
            return Err(invalid("invalid reservation record"));
        }
        Ok(())
    }
}
#[derive(Serialize)]
struct Observation {
    record: Record,
    // Exclusion only: this is not a liveness or custody receipt.
    lifetime_locked: bool,
}

fn containment() -> &'static str {
    if cfg!(windows) { "strong" } else { "root" }
}

fn lock(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e),
    }
}
fn open_file(path: &Path, create: bool, exclusive: bool, write: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(write)
        .create(create && !exclusive)
        .create_new(exclusive)
        .truncate(false);
    platform::private_options(&mut options);
    let file = options.open(path)?;
    platform::check_file(&file, false)?;
    Ok(file)
}
fn read_record(dir: &Path, ns: &str, sid: &str) -> io::Result<Record> {
    // An interrupted update is ambiguous, even if the previous record parses.
    // Never discard the pending publication to free capacity.
    let mut entries = 0;
    for item in fs::read_dir(dir)? {
        entries += 1;
        let item = item?;
        if entries > 2 || !matches!(item.file_name().to_str(), Some("record" | "life")) {
            return Err(invalid("interrupted or unexpected reservation metadata"));
        }
    }
    let file = open_file(&dir.join("record"), false, false, false)?;
    let mut bytes = Vec::new();
    file.take(MAX_RECORD + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_RECORD {
        return Err(invalid("reservation record exceeds bound"));
    }
    let value: Record = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    value.validate(ns, sid)?;
    Ok(value)
}
fn publish(dir: &Path, record: &Record) -> io::Result<()> {
    let bytes = serde_json::to_vec(record).map_err(io::Error::other)?;
    if bytes.len() as u64 > MAX_RECORD {
        return Err(invalid("reservation record exceeds bound"));
    }
    let next = dir.join("next");
    let mut file = open_file(&next, false, true, true)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(next, dir.join("record"))?;
    platform::sync_directory(dir)
}

#[derive(Clone)]
struct Namespace {
    root: PathBuf,
    id: String,
}
impl Namespace {
    fn open(path: &Path, id: &str) -> io::Result<Self> {
        if !path.is_absolute()
            || !fixed_hex(id, 16)
            || path.file_name().and_then(|n| n.to_str()) != Some(id)
        {
            return Err(invalid(
                "expected absolute private namespace directory named by namespace ID",
            ));
        }
        platform::check_namespace(path)?;
        Ok(Self {
            root: path.to_path_buf(),
            id: id.into(),
        })
    }
    fn guard(&self) -> io::Result<File> {
        platform::check_namespace(&self.root)?;
        let file = open_file(&self.root.join("admission.lock"), true, false, true)?;
        // Cold-path contention only. No lock held while sleeping or waiting
        // for a child. This does not run on the direct path.
        let end = Instant::now() + LOCK_WAIT;
        while !lock(&file)? {
            if Instant::now() >= end {
                return Err(busy("namespace admission busy"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(file)
    }
    fn dir(&self, session: &str) -> io::Result<PathBuf> {
        if !fixed_hex(session, 16) {
            return Err(invalid("invalid session ID"));
        }
        let path = self.root.join(session);
        platform::check_directory(&path)?;
        Ok(path)
    }
    fn reserve(&self, anchor: &Anchor) -> io::Result<()> {
        anchor.validate()?;
        if anchor.ids[0] != self.id {
            return Err(invalid("namespace mismatch"));
        }
        let _guard = self.guard()?;
        let mut records = 0;
        let mut resident = 0;
        let mut bytes = 0u64;
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            if name == "admission.lock" {
                continue;
            }
            records += 1;
            if records >= MAX_RECORDS {
                return Err(busy("namespace record limit"));
            }
            let sid = name
                .to_str()
                .ok_or_else(|| invalid("unexpected namespace entry"))?;
            if sid == anchor.ids[1] {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "session identity reserved",
                ));
            }
            let dir = self.dir(sid)?;
            let mut record = read_record(&dir, &self.id, sid)?;
            let life = open_file(&dir.join("life"), false, false, true)?;
            let vacant = lock(&life)?;
            // A well-formed PREPARED with no lifetime holder can never have
            // acquired a root: every START must first publish SEALED. The
            // record is never claimable again. RESERVED and SEALED are debt.
            if vacant && record.phase == Phase::Prepared {
                record.phase = Phase::NeverStarted;
                publish(&dir, &record)?;
            }
            if !vacant || !matches!(record.phase, Phase::NeverStarted | Phase::Settled) {
                resident += 1;
                bytes = bytes
                    .checked_add(record.anchor.bytes)
                    .ok_or_else(|| invalid("reservation overflow"))?;
            }
        }
        if resident >= MAX_RESIDENT
            || bytes
                .checked_add(anchor.bytes)
                .is_none_or(|n| n > MAX_BYTES)
        {
            return Err(busy("namespace resident or retained-byte limit"));
        }
        let dir = self.root.join(&anchor.ids[1]);
        platform::create_directory(&dir)?;
        // Any interruption from here leaves either a sealed record or an
        // incomplete directory that blocks new admission. Never overwrite it.
        open_file(&dir.join("life"), false, true, true)?;
        publish(
            &dir,
            &Record {
                schema: 1,
                profile: "local_vm_independent".into(),
                containment: containment().into(),
                anchor: anchor.clone(),
                phase: Phase::Reserved,
                owner: None,
            },
        )?;
        platform::sync_directory(&self.root)
    }
    fn reject_unclaimed(&self, anchor: &Anchor) -> io::Result<()> {
        let _guard = self.guard()?;
        let dir = self.dir(&anchor.ids[1])?;
        let mut record = read_record(&dir, &self.id, &anchor.ids[1])?;
        let life = open_file(&dir.join("life"), false, false, true)?;
        if record.anchor != *anchor || record.phase != Phase::Reserved || !lock(&life)? {
            return Err(invalid("cannot prove unclaimed reservation"));
        }
        record.phase = Phase::NeverStarted;
        publish(&dir, &record)
    }
    fn inspect(&self, sid: &str) -> io::Result<Observation> {
        let _guard = self.guard()?;
        let dir = self.dir(sid)?;
        let record = read_record(&dir, &self.id, sid)?;
        let life = open_file(&dir.join("life"), false, false, true)?;
        Ok(Observation {
            record,
            lifetime_locked: !lock(&life)?,
        })
    }
    fn claim(&self, anchor: &Anchor) -> io::Result<Reservation> {
        let _guard = self.guard()?;
        let dir = self.dir(&anchor.ids[1])?;
        let mut record = read_record(&dir, &self.id, &anchor.ids[1])?;
        if record.anchor != *anchor || record.phase != Phase::Reserved {
            return Err(invalid("reservation cannot be claimed"));
        }
        let life = open_file(&dir.join("life"), false, false, true)?;
        if !lock(&life)? {
            return Err(busy("reservation already owned"));
        }
        let claim_at = Deadline::now() + Duration::from_millis(anchor.claim_ms);
        record.owner = Some(Witness {
            pid: std::process::id(),
            identity: vm_identity(std::process::id())?,
        });
        record.phase = Phase::Prepared;
        publish(&dir, &record)?;
        Ok(Reservation {
            namespace: self.clone(),
            dir,
            record,
            claim_at,
            acquisition_entered: false,
            _life: life,
        })
    }
}

pub(crate) struct Reservation {
    namespace: Namespace,
    dir: PathBuf,
    record: Record,
    claim_at: Deadline,
    acquisition_entered: bool,
    _life: File,
}
impl Reservation {
    pub(crate) fn anchor(&self) -> &Anchor {
        &self.record.anchor
    }
    pub(crate) fn claim_at(&self) -> Option<Deadline> {
        (self.record.phase == Phase::Prepared).then_some(self.claim_at)
    }
    fn transition(&mut self, next: Phase) -> io::Result<()> {
        let _guard = self.namespace.guard()?;
        let dir = self.namespace.dir(&self.record.anchor.ids[1])?;
        if dir != self.dir
            || read_record(&dir, &self.namespace.id, &self.record.anchor.ids[1])? != self.record
        {
            return Err(invalid("reservation changed outside owner"));
        }
        // The admission decision linearizes under the structural lock. A
        // contender that waited beyond the claim deadline cannot seal.
        if next == Phase::Sealed && Deadline::now() >= self.claim_at {
            return Err(invalid("claim deadline elapsed"));
        }
        let mut record = self.record.clone();
        record.phase = next;
        publish(&dir, &record)?;
        self.record = record;
        Ok(())
    }
    pub(crate) fn is_sealed(&self) -> bool {
        self.record.phase == Phase::Sealed
    }
    pub(crate) fn seal(&mut self) -> io::Result<()> {
        if self.record.phase != Phase::Prepared || Deadline::now() >= self.claim_at {
            return Err(invalid("claim deadline elapsed or already sealed"));
        }
        self.transition(Phase::Sealed)
    }
    pub(crate) fn enter_acquisition(&mut self) -> io::Result<()> {
        if self.record.phase != Phase::Sealed || self.acquisition_entered {
            return Err(invalid("acquisition already entered or not sealed"));
        }
        self.acquisition_entered = true;
        Ok(())
    }
    pub(crate) fn acquisition_entered(&self) -> bool {
        self.acquisition_entered
    }
    // Only the owner may use these after positive pre-effect or cleanup
    // evidence. No Drop implementation ever forgives an uncertain record.
    pub(crate) fn never_started(&mut self) -> io::Result<()> {
        if !matches!(self.record.phase, Phase::Prepared | Phase::Sealed) {
            return Err(invalid("invalid negative transition"));
        }
        self.transition(Phase::NeverStarted)
    }
    pub(crate) fn settled(&mut self) -> io::Result<()> {
        if self.record.phase != Phase::Sealed {
            return Err(invalid("invalid settlement transition"));
        }
        self.transition(Phase::Settled)
    }
}

fn artifact(exe: &Path) -> io::Result<String> {
    let mut file = File::open(exe)?.take(128 * 1024 * 1024 + 1);
    let mut hash = Sha256::new();
    let mut buf = [0u8; 16 * 1024];
    let mut size = 0usize;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        size += n;
        if size > 128 * 1024 * 1024 {
            return Err(invalid("native artifact exceeds bound"));
        }
        hash.update(&buf[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

// The self-launcher reserves before spawning, never holds the structural
// lock across spawn or waits, and never retries an ambiguous launch.
fn prepare(ns: &Namespace, anchor: &Anchor, exe: &Path, args: &[String]) -> io::Result<()> {
    ns.reserve(anchor)?;
    // A failed native spawn is not an observed child exit. Retain RESERVED
    // debt on errors, including uncertain rollback. The identity cannot be
    // silently recycled or retried. A witnessed exit below can release it.
    let mut child = platform::spawn(exe, &ns.root, args)?;
    let pid = platform::child_pid(&child)?;
    let end = Instant::now() + LAUNCH_WAIT;
    loop {
        match ns.inspect(&anchor.ids[1]) {
            Ok(obs)
                if obs.record.anchor == *anchor
                    && obs.record.phase == Phase::Prepared
                    && obs.lifetime_locked
                    && obs.record.owner.as_ref().is_some_and(|w| {
                        w.pid == pid && vm_identity(pid).is_ok_and(|id| id == w.identity)
                    }) =>
            {
                if child.try_wait()?.is_none() {
                    return receipt(&obs);
                }
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
        if let Some(status) = child.try_wait()? {
            // A real exit is witnessed. No retry; seal a still-unclaimed record.
            if ns.inspect(&anchor.ids[1])?.record.phase == Phase::Reserved {
                ns.reject_unclaimed(anchor)?;
            }
            return Err(io::Error::other(format!(
                "independent owner exited before receipt: {status}"
            )));
        }
        if Instant::now() >= end {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "prepared receipt unknown; inspect original anchor",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn receipt(observation: &Observation) -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(
        out,
        "{}",
        serde_json::to_string(observation).map_err(io::Error::other)?
    )?;
    out.flush()
}

/// Private engineering CLI. No authorization or endpoint, no executable spec,
/// no workload command. It is not exposed by the Elixir package.
#[doc(hidden)]
pub fn command(args: &[String]) -> io::Result<()> {
    match args {
        [mode, path, ns, sid] if mode == "independent-inspect" => {
            let namespace = Namespace::open(Path::new(path), ns)?;
            receipt(&namespace.inspect(sid)?)
        }
        [mode, path, rest @ ..]
            if matches!(mode.as_str(), "independent-prepare" | "independent-owner") =>
        {
            let exe = std::env::current_exe()?;
            let anchor = Anchor::parse(rest, artifact(&exe)?)?;
            let ns = Namespace::open(Path::new(path), &anchor.ids[0])?;
            if mode == "independent-prepare" {
                let child_args = std::iter::once("independent-owner".to_string())
                    .chain(args[1..].iter().cloned())
                    .collect::<Vec<_>>();
                prepare(&ns, &anchor, &exe, &child_args)
            } else {
                platform::check_owner_placement()?;
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(async {
                        let reservation = ns.claim(&anchor)?;
                        crate::startup::prepared(reservation).await
                    })
            }
        }
        _ => Err(denied("unsupported independent bootstrap command")),
    }
}

#[cfg(test)]
pub(crate) mod tests;
