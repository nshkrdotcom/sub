//! Local independent preparation. A descriptor is a discovery fact, not a
//! credential or a process-control capability. Private IPC is admitted separately.
use crate::{local, startup::vm_identity, wire::fixed_hex};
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

// These markers are emitted only before creating the requested identity.
// Never classify an arbitrary I/O error after the reservation boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ReserveRefusal {
    GuardBusy,
    RecordLimit,
    ResourceLimit,
    IdentityExists,
    MetadataUnverifiable,
}

impl std::fmt::Display for ReserveRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::GuardBusy => "namespace admission busy",
            Self::RecordLimit => "namespace record limit",
            Self::ResourceLimit => "namespace resident or retained-byte limit",
            Self::IdentityExists => "session identity reserved",
            Self::MetadataUnverifiable => "namespace metadata unverifiable",
        })
    }
}
impl std::error::Error for ReserveRefusal {}

impl ReserveRefusal {
    fn error(self) -> io::Error {
        let kind = match self {
            Self::GuardBusy | Self::RecordLimit | Self::ResourceLimit => io::ErrorKind::WouldBlock,
            Self::IdentityExists => io::ErrorKind::AlreadyExists,
            Self::MetadataUnverifiable => io::ErrorKind::InvalidData,
        };
        io::Error::new(kind, self)
    }

    fn from_error(error: &io::Error) -> Option<Self> {
        error.get_ref()?.downcast_ref::<Self>().copied()
    }

    fn before_reservation(error: io::Error) -> io::Error {
        if Self::from_error(&error).is_some() {
            error
        } else {
            Self::MetadataUnverifiable.error()
        }
    }
}

fn refusal_receipt(anchor: &Anchor, reason: ReserveRefusal, await_receipt: bool) -> io::Result<()> {
    receipt(
        &serde_json::json!({
            "schema": 1,
            "kind": "prepare_refusal",
            "stage": "bootstrap",
            "effect": "not_reserved_by_attempt",
            "reason": reason,
            "anchor": anchor,
        }),
        await_receipt,
    )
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
    pub(crate) artifact: String,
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
    launch_commitment: String,
    credential_digest: String,
    endpoint: Option<String>,
}
impl Record {
    fn validate(&self, namespace: &str, session: &str) -> io::Result<()> {
        self.anchor.validate()?;
        if self.schema != 2
            || !fixed_hex(&self.launch_commitment, 32)
            || !fixed_hex(&self.credential_digest, 32)
            || self.profile != "local_vm_independent"
            || self.containment != containment()
            || self.anchor.ids[0] != namespace
            || self.anchor.ids[1] != session
            || (self.phase == Phase::Reserved && (self.owner.is_some() || self.endpoint.is_some()))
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
        if entries > 4 {
            return Err(invalid("reservation metadata entry limit"));
        }
        let item = item?;
        let name = item.file_name();
        if name == "socket" && cfg!(target_os = "linux") {
            if let Err(e) = platform::check_socket(&item.path())
                && e.kind() != io::ErrorKind::NotFound
            {
                return Err(e);
            }
        } else if !matches!(name.to_str(), Some("record" | "life" | "credential")) {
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
    if let Some(endpoint) = &value.endpoint
        && *endpoint != platform::endpoint(dir, &value.launch_commitment)?
    {
        return Err(invalid("invalid endpoint identity"));
    }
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

// One bounded census under the native namespace guard. A lock is exclusion,
// not proof of a running root. Unlocked PREPARED is still charged until
// positive pre-effect reclamation has published a negative tombstone.
#[derive(Default, Debug, PartialEq, Eq, Serialize)]
struct Capacity {
    records: usize,
    resident: usize,
    bytes: u64,
    locked: usize,
    unlocked_debt: usize,
    reclaimable_prepared: usize,
    tombstones: usize,
    reserved: usize,
    prepared: usize,
    sealed: usize,
    never_started: usize,
    settled: usize,
}
impl Capacity {
    fn account(&mut self, record: &Record, vacant: bool) -> io::Result<()> {
        match record.phase {
            Phase::Reserved => self.reserved += 1,
            Phase::Prepared => self.prepared += 1,
            Phase::Sealed => self.sealed += 1,
            Phase::NeverStarted => self.never_started += 1,
            Phase::Settled => self.settled += 1,
        }
        if !vacant {
            self.locked += 1;
        } else if matches!(record.phase, Phase::NeverStarted | Phase::Settled) {
            self.tombstones += 1;
            return Ok(());
        } else {
            self.unlocked_debt += 1;
            if record.phase == Phase::Prepared {
                self.reclaimable_prepared += 1;
            }
        }
        self.resident += 1;
        self.bytes = self
            .bytes
            .checked_add(record.anchor.bytes)
            .ok_or_else(|| invalid("reservation overflow"))?;
        Ok(())
    }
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
    fn guard_file(&self) -> io::Result<File> {
        platform::check_namespace(&self.root)?;
        open_file(&self.root.join("admission.lock"), true, false, true)
    }
    // Only an observed lock conflict is a retryable outcome. Open, ACL,
    // validation and publication errors must retain their original origin.
    fn try_guard(&self) -> io::Result<Option<File>> {
        let file = self.guard_file()?;
        Ok(lock(&file)?.then_some(file))
    }
    fn guard(&self) -> io::Result<File> {
        let file = self.guard_file()?;
        // Cold-path contention only. No lock held while sleeping or waiting
        // for a child. This does not run on the direct path.
        let end = Instant::now() + LOCK_WAIT;
        while !lock(&file)? {
            if Instant::now() >= end {
                return Err(ReserveRefusal::GuardBusy.error());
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
    // Caller holds the structural guard. At most MAX_RECORDS complete
    // records are opened; the next entry fails closed. No census result
    // survives the guard or authorizes a subsequent reservation.
    fn census(&self, requested: Option<&str>, reclaim: bool) -> io::Result<Capacity> {
        let mut capacity = Capacity::default();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            if name == "admission.lock" {
                continue;
            }
            capacity.records += 1;
            if capacity.records > MAX_RECORDS {
                return Err(ReserveRefusal::RecordLimit.error());
            }
            let sid = name
                .to_str()
                .ok_or_else(|| invalid("unexpected namespace entry"))?;
            if requested == Some(sid) {
                return Err(ReserveRefusal::IdentityExists.error());
            }
            let dir = self.dir(sid)?;
            let mut record = read_record(&dir, &self.id, sid)?;
            let life = open_file(&dir.join("life"), false, false, true)?;
            let vacant = lock(&life)?;
            if reclaim && vacant && record.phase != Phase::Reserved {
                platform::retire_stale_endpoint(&dir)?;
                remove_credential(&dir, &record)?;
            }
            // PREPARED cannot have acquired a root without SEALED. Preserve
            // the original negative publication rule; never forgive RESERVED
            // or SEALED just because the lifetime exclusion is vacant.
            if reclaim && vacant && record.phase == Phase::Prepared {
                record.phase = Phase::NeverStarted;
                publish(&dir, &record)?;
            }
            capacity.account(&record, vacant)?;
        }
        Ok(capacity)
    }
    fn capacity(&self) -> io::Result<Capacity> {
        let _guard = self.guard()?;
        self.census(None, false)
    }
    fn reserve(&self, anchor: &Anchor, launch: &[u8; 32], key: &[u8; 32]) -> io::Result<()> {
        self.reserve_with_byte_limit(anchor, launch, key, MAX_BYTES)
    }
    fn reserve_with_byte_limit(
        &self,
        anchor: &Anchor,
        launch: &[u8; 32],
        key: &[u8; 32],
        byte_limit: u64,
    ) -> io::Result<()> {
        anchor.validate()?;
        if anchor.ids[0] != self.id {
            return Err(invalid("namespace mismatch"));
        }
        let commitment = local::digest(launch);
        let _guard = self.guard().map_err(ReserveRefusal::before_reservation)?;
        let dir = self.root.join(&anchor.ids[1]);
        // Test the exact identity before any bounded census can stop at quota.
        // An existing or incomplete identity is never a fresh admission.
        match fs::symlink_metadata(&dir) {
            Ok(_) => return Err(ReserveRefusal::IdentityExists.error()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return Err(ReserveRefusal::MetadataUnverifiable.error()),
        }
        let capacity = self
            .census(Some(&anchor.ids[1]), true)
            .map_err(ReserveRefusal::before_reservation)?;
        if capacity.records >= MAX_RECORDS {
            return Err(ReserveRefusal::RecordLimit.error());
        }
        if capacity.resident >= MAX_RESIDENT
            || capacity
                .bytes
                .checked_add(anchor.bytes)
                .is_none_or(|n| n > byte_limit)
        {
            return Err(ReserveRefusal::ResourceLimit.error());
        }
        // No typed pre-effect refusal may originate past this boundary.
        platform::create_directory(&dir)?;
        // Any interruption from here leaves either a sealed record or an
        // incomplete directory that blocks new admission. Never overwrite it.
        open_file(&dir.join("life"), false, true, true)?;
        let mut credential = open_file(&dir.join("credential"), false, true, true)?;
        credential.write_all(key)?;
        credential.sync_all()?;
        drop(credential);
        publish(
            &dir,
            &Record {
                schema: 2,
                profile: "local_vm_independent".into(),
                containment: containment().into(),
                anchor: anchor.clone(),
                phase: Phase::Reserved,
                owner: None,
                launch_commitment: commitment,
                credential_digest: local::digest(key),
                endpoint: None,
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
        publish(&dir, &record)?;
        remove_credential(&dir, &record)
    }
    fn inspect(&self, sid: &str) -> io::Result<Observation> {
        self.observe(sid, false)
    }
    fn observe(&self, sid: &str, resolve: bool) -> io::Result<Observation> {
        let expected_artifact = if resolve {
            Some(artifact(&std::env::current_exe()?)?)
        } else {
            None
        };
        let _guard = self.guard()?;
        let dir = self.dir(sid)?;
        let record = read_record(&dir, &self.id, sid)?;
        let life = open_file(&dir.join("life"), false, false, true)?;
        let lifetime_locked = !lock(&life)?;
        if resolve {
            if !lifetime_locked
                || record.endpoint.is_none()
                || expected_artifact.as_ref() != Some(&record.anchor.artifact)
            {
                return Err(denied("owner unavailable or build mismatch"));
            }
            // Validate the actual private file before returning discovery facts.
            // The trusted-principal client reads it separately, never via stdout.
            credential(&dir, &record)?;
        }
        Ok(Observation {
            record,
            lifetime_locked,
        })
    }
    fn claim(&self, anchor: &Anchor, launch: &[u8; 32]) -> io::Result<Reservation> {
        let _guard = self.guard()?;
        let dir = self.dir(&anchor.ids[1])?;
        let mut record = read_record(&dir, &self.id, &anchor.ids[1])?;
        if record.anchor != *anchor
            || record.phase != Phase::Reserved
            || record.launch_commitment != local::digest(launch)
        {
            return Err(denied("reservation cannot be claimed"));
        }
        let life = open_file(&dir.join("life"), false, false, true)?;
        if !lock(&life)? {
            return Err(busy("reservation already owned"));
        }
        let key = credential(&dir, &record)?;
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
            key,
            _life: life,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SealOutcome {
    Sealed,
    Busy,
    ClaimExpired,
}

pub(crate) struct Reservation {
    namespace: Namespace,
    dir: PathBuf,
    record: Record,
    claim_at: Deadline,
    acquisition_entered: bool,
    key: [u8; 32],
    _life: File,
}
impl Reservation {
    pub(crate) fn anchor(&self) -> &Anchor {
        &self.record.anchor
    }
    // Publish only a bound, usable endpoint, under the same layout guard as
    // admission. A crash before publication cannot authorize workload effects.
    pub(crate) fn listen(&mut self) -> io::Result<(local::Listener, local::Authority)> {
        let _guard = self.namespace.guard()?;
        if self.record.phase != Phase::Prepared
            || self.record.endpoint.is_some()
            || Deadline::now() >= self.claim_at
            || read_record(&self.dir, &self.namespace.id, &self.record.anchor.ids[1])?
                != self.record
        {
            return Err(invalid("invalid endpoint preparation"));
        }
        let endpoint = platform::endpoint(&self.dir, &self.record.launch_commitment)?;
        let listener = local::Listener::bind(&endpoint, &self.dir)?;
        let mut record = self.record.clone();
        record.endpoint = Some(endpoint);
        publish(&self.dir, &record)?;
        self.record = record;
        Ok((
            listener,
            local::Authority::new(self.record.anchor.clone(), self.key),
        ))
    }
    // At expiry do not add another structural wait to owner residence.
    // If busy, leave the credential and conservative record for later policy;
    // the listener is already gone and lifetime exclusion is released on drop.
    pub(crate) fn retire_credentials(&self) -> io::Result<bool> {
        let Some(_guard) = self.namespace.try_guard()? else {
            return Ok(false);
        };
        self.validate_current()?;
        remove_credential(&self.dir, &self.record)?;
        Ok(true)
    }
    pub(crate) fn claim_at(&self) -> Option<Deadline> {
        (self.record.phase == Phase::Prepared).then_some(self.claim_at)
    }
    // The caller holds the namespace guard through validation and publication.
    fn validate_current(&self) -> io::Result<()> {
        let dir = self.namespace.dir(&self.record.anchor.ids[1])?;
        if dir != self.dir
            || read_record(&dir, &self.namespace.id, &self.record.anchor.ids[1])? != self.record
        {
            return Err(invalid("reservation changed outside owner"));
        }
        Ok(())
    }
    fn publish_phase(&mut self, next: Phase) -> io::Result<()> {
        let mut record = self.record.clone();
        record.phase = next;
        publish(&self.dir, &record)?;
        self.record = record;
        Ok(())
    }
    pub(crate) fn is_sealed(&self) -> bool {
        self.record.phase == Phase::Sealed
    }
    pub(crate) fn seal(&mut self) -> io::Result<SealOutcome> {
        self.seal_with_clock(Deadline::now)
    }
    // The injected clock is used by native tests to exercise the exact
    // under-guard comparison without relying on a narrow scheduling race.
    fn seal_with_clock(&mut self, mut now: impl FnMut() -> Deadline) -> io::Result<SealOutcome> {
        if self.record.phase != Phase::Prepared {
            return Err(invalid("reservation already sealed or terminal"));
        }
        if now() >= self.claim_at {
            return Ok(SealOutcome::ClaimExpired);
        }
        let Some(_guard) = self.namespace.try_guard()? else {
            return Ok(SealOutcome::Busy);
        };
        self.validate_current()?;
        if now() >= self.claim_at {
            return Ok(SealOutcome::ClaimExpired);
        }
        self.publish_phase(Phase::Sealed)?;
        Ok(SealOutcome::Sealed)
    }
    // False is exclusively a pre-publication guard conflict, not a failed
    // or ambiguous publication. No retry follows a real I/O error.
    fn try_transition(&mut self, next: Phase) -> io::Result<bool> {
        let Some(_guard) = self.namespace.try_guard()? else {
            return Ok(false);
        };
        self.validate_current()?;
        self.publish_phase(next)?;
        Ok(true)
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
    pub(crate) fn never_started(&mut self) -> io::Result<bool> {
        if !matches!(self.record.phase, Phase::Prepared | Phase::Sealed) {
            return Err(invalid("invalid negative transition"));
        }
        self.try_transition(Phase::NeverStarted)
    }
    pub(crate) fn settled(&mut self) -> io::Result<bool> {
        if self.record.phase != Phase::Sealed {
            return Err(invalid("invalid settlement transition"));
        }
        self.try_transition(Phase::Settled)
    }
}

fn credential(dir: &Path, record: &Record) -> io::Result<[u8; 32]> {
    let file = open_file(&dir.join("credential"), false, false, false)?;
    let mut bytes = Vec::with_capacity(33);
    file.take(33).read_to_end(&mut bytes)?;
    let key: [u8; 32] = bytes
        .try_into()
        .map_err(|_| denied("invalid credential length"))?;
    if local::digest(&key) != record.credential_digest {
        return Err(denied("credential binding mismatch"));
    }
    Ok(key)
}

fn remove_credential(dir: &Path, record: &Record) -> io::Result<()> {
    match credential(dir, record) {
        Ok(_) => fs::remove_file(dir.join("credential")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(windows)]
pub(crate) fn check_rendezvous_dir(dir: &Path) -> io::Result<()> {
    platform::check_directory(dir)
}

fn artifact(exe: &Path) -> io::Result<String> {
    // Match the installer and BEAM verifier's executable size contract.
    const MAX_BYTES: u64 = 64 * 1024 * 1024;
    let file = File::open(exe)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || !(1..=MAX_BYTES).contains(&metadata.len()) {
        return Err(invalid("native artifact size outside bound"));
    }
    let mut file = file.take(MAX_BYTES + 1);
    let mut hash = Sha256::new();
    let mut buf = [0u8; 16 * 1024];
    let mut size = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        size += n as u64;
        if size > MAX_BYTES {
            return Err(invalid("native artifact exceeds bound"));
        }
        hash.update(&buf[..n]);
    }
    if size != metadata.len() {
        return Err(invalid("native artifact size changed"));
    }
    Ok(format!("{:x}", hash.finalize()))
}

// The self-launcher reserves before spawning, never holds the structural
// lock across spawn or waits, and never retries an ambiguous launch.
fn prepare(
    ns: &Namespace,
    anchor: &Anchor,
    exe: &Path,
    args: &[String],
    await_receipt: bool,
) -> io::Result<()> {
    let launch = local::random()?;
    let key = local::random()?;
    platform::endpoint(&ns.root.join(&anchor.ids[1]), &local::digest(&launch))?;
    if let Err(error) = ns.reserve(anchor, &launch, &key) {
        if let Some(reason) = ReserveRefusal::from_error(&error) {
            return refusal_receipt(anchor, reason, await_receipt);
        }
        return Err(error);
    }
    let (reader, mut writer) = io::pipe()?;
    // A failed native spawn is not an observed child exit. Retain RESERVED
    // debt on errors, including uncertain rollback. The identity cannot be
    // silently recycled or retried. A witnessed exit below can release it.
    let mut child = platform::spawn(exe, &ns.root, args, reader)?;
    writer.write_all(&launch)?;
    drop(writer);
    let pid = platform::child_pid(&child)?;
    let end = Instant::now() + LAUNCH_WAIT;
    loop {
        match ns.inspect(&anchor.ids[1]) {
            Ok(obs)
                if obs.record.anchor == *anchor
                    && obs.record.phase == Phase::Prepared
                    && obs.record.endpoint.is_some()
                    && obs.lifetime_locked
                    && obs.record.owner.as_ref().is_some_and(|w| {
                        w.pid == pid && vm_identity(pid).is_ok_and(|id| id == w.identity)
                    }) =>
            {
                if child.try_wait()?.is_none() {
                    return receipt(&obs, await_receipt);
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

fn receipt(observation: &impl Serialize, await_receipt: bool) -> io::Result<()> {
    {
        let mut out = io::stdout().lock();
        writeln!(
            out,
            "{}",
            serde_json::to_string(observation).map_err(io::Error::other)?
        )?;
        out.flush()?;
    }
    if await_receipt {
        // The Windows port driver may observe exit before pending stdout.
        // Match the bounded one-line native command receipt protocol.
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _reader = std::thread::Builder::new().spawn(move || {
            let mut byte = [0];
            let result = io::stdin().read_exact(&mut byte).and_then(|()| {
                if byte == [1] {
                    Ok(())
                } else {
                    Err(invalid("invalid command receipt"))
                }
            });
            let _ = tx.send(result);
        })?;
        rx.recv_timeout(LAUNCH_WAIT)
            .map_err(|_| io::ErrorKind::TimedOut)??;
    }
    Ok(())
}

// The launch proof is never persisted or passed in argv. Bound the read even
// for a manually invoked internal command with an open but silent stdin.
fn launch_proof() -> io::Result<[u8; 32]> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let _reader = std::thread::Builder::new().spawn(move || {
        let result = (|| {
            let mut input = platform::bootstrap_reader()?;
            let mut proof = [0; 32];
            input.read_exact(&mut proof)?;
            let mut trailing = [0];
            if input.read(&mut trailing)? != 0 {
                return Err(invalid("invalid launch proof"));
            }
            Ok(proof)
        })();
        let _ = tx.send(result);
    })?;
    rx.recv_timeout(LAUNCH_WAIT)
        .map_err(|_| io::ErrorKind::TimedOut)?
}

/// Private engineering CLI, not an Elixir capability or public interface.
#[doc(hidden)]
pub fn command(args: &[String]) -> io::Result<()> {
    let await_receipt = args.last().is_some_and(|arg| arg == "--await-receipt");
    let args = if await_receipt {
        &args[..args.len() - 1]
    } else {
        args
    };
    if await_receipt
        && !args.first().is_some_and(|mode| {
            matches!(
                mode.as_str(),
                "independent-prepare" | "independent-inspect" | "independent-resolve"
            )
        })
    {
        return Err(invalid("unsupported receipt mode"));
    }
    match args {
        [mode, path, ns] if mode == "independent-admission" => {
            let namespace = Namespace::open(Path::new(path), ns)?;
            let capacity = namespace.capacity()?;
            let report = serde_json::json!({
                "schema": 1,
                "limits": {"records": MAX_RECORDS, "resident": MAX_RESIDENT, "bytes": MAX_BYTES},
                "capacity": capacity,
            });
            let mut out = io::stdout().lock();
            writeln!(out, "{}", report)?;
            out.flush()
        }
        [mode, path, ns, sid]
            if matches!(mode.as_str(), "independent-inspect" | "independent-resolve") =>
        {
            let namespace = Namespace::open(Path::new(path), ns)?;
            receipt(
                &namespace.observe(sid, mode == "independent-resolve")?,
                await_receipt,
            )
        }
        #[cfg(windows)]
        [mode, path, ns, sid] if mode == "independent-bridge" => {
            let namespace = Namespace::open(Path::new(path), ns)?;
            let obs = namespace.inspect(sid)?;
            if !obs.lifetime_locked
                || obs.record.anchor.artifact != artifact(&std::env::current_exe()?)?
            {
                return Err(denied("bridge owner unavailable or build mismatch"));
            }
            let endpoint = obs
                .record
                .endpoint
                .ok_or_else(|| invalid("endpoint not published"))?;
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(local::bridge(&endpoint))
        }
        [mode, path, rest @ ..]
            if matches!(mode.as_str(), "independent-prepare" | "independent-owner") =>
        {
            let exe = std::env::current_exe()?;
            let anchor = Anchor::parse(rest, artifact(&exe)?)?;
            let ns = match Namespace::open(Path::new(path), &anchor.ids[0]) {
                Ok(ns) => ns,
                Err(_) if mode == "independent-prepare" => {
                    return refusal_receipt(
                        &anchor,
                        ReserveRefusal::MetadataUnverifiable,
                        await_receipt,
                    );
                }
                Err(error) => return Err(error),
            };
            if mode == "independent-prepare" {
                let child_args = std::iter::once("independent-owner".to_string())
                    .chain(args[1..].iter().cloned())
                    .collect::<Vec<_>>();
                prepare(&ns, &anchor, &exe, &child_args, await_receipt)
            } else {
                platform::check_owner_placement()?;
                let proof = launch_proof()?;
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(async {
                        let reservation = ns.claim(&anchor, &proof)?;
                        crate::startup::prepared(reservation).await
                    })
            }
        }
        _ => Err(denied("unsupported independent bootstrap command")),
    }
}

#[cfg(test)]
pub(crate) mod tests;
