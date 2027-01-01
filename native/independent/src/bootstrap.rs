//! Local independent preparation. A descriptor is a discovery fact, not a
//! credential or a process-control capability. Private IPC is admitted separately.
use crate::admission::{self, Charge, Phase};
use crate::local;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, TryLockError},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use sub_custody::vm_identity;
use sub_wire::fixed_hex;
use tokio::time::Instant as Deadline;

#[cfg(target_os = "linux")]
#[path = "bootstrap/linux.rs"]
mod platform;
#[cfg(windows)]
#[path = "bootstrap/windows.rs"]
mod platform;

mod management;

const GENERATION_SCHEMA: u32 = 1;
const RECORD_SCHEMA: u32 = 1;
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
    InvalidEndpoint,
    MetadataUnverifiable,
    GenerationRetired,
    GenerationRetiring,
    NotQuiescent,
    BuildMismatch,
}

impl std::fmt::Display for ReserveRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::GuardBusy => "namespace admission busy",
            Self::RecordLimit => "namespace record limit",
            Self::ResourceLimit => "namespace resident or retained-byte limit",
            Self::IdentityExists => "session identity reserved",
            Self::InvalidEndpoint => "invalid custody endpoint",
            Self::MetadataUnverifiable => "namespace metadata unverifiable",
            Self::GenerationRetired => "namespace generation retired or unknown",
            Self::GenerationRetiring => "namespace generation retirement pending",
            Self::NotQuiescent => "namespace has outstanding custody or lifetime debt",
            Self::BuildMismatch => "namespace build mismatch",
        })
    }
}
impl std::error::Error for ReserveRefusal {}

impl ReserveRefusal {
    fn error(self) -> io::Error {
        let kind = match self {
            Self::GuardBusy | Self::RecordLimit | Self::ResourceLimit => io::ErrorKind::WouldBlock,
            Self::IdentityExists => io::ErrorKind::AlreadyExists,
            Self::InvalidEndpoint | Self::MetadataUnverifiable => io::ErrorKind::InvalidData,
            Self::GenerationRetired | Self::BuildMismatch => io::ErrorKind::PermissionDenied,
            Self::GenerationRetiring | Self::NotQuiescent => io::ErrorKind::WouldBlock,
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
    pub(crate) host: String,
    pub(crate) profile_id: String,
    pub(crate) profile_sha256: String,
    pub(crate) principal: String,
    pub(crate) lease_ms: Option<u64>,
}
impl Anchor {
    pub(crate) fn hash(&self) -> String {
        let mut data = b"sub-anchor-v2\0".to_vec();
        for field in [
            "2",
            &self.host,
            &self.ids[0],
            &self.ids[2],
            &self.ids[1],
            &self.operation,
            &self.digest,
            &self.artifact,
            &self.profile_id,
            &self.profile_sha256,
            &self.bytes.to_string(),
            &self.claim_ms.to_string(),
        ] {
            data.extend_from_slice(&(field.len() as u32).to_be_bytes());
            data.extend_from_slice(field.as_bytes());
        }
        local::digest(&data)
    }
    fn validate(&self) -> io::Result<()> {
        if !self.ids.iter().all(|s| fixed_hex(s, 16))
            || !fixed_hex(&self.operation, 16)
            || !fixed_hex(&self.digest, 32)
            || !fixed_hex(&self.artifact, 32)
            || !fixed_hex(&self.profile_sha256, 32)
            || [&self.host, &self.profile_id, &self.principal]
                .iter()
                .any(|s| s.is_empty() || s.len() > 256 || s.contains('\0'))
            || self
                .lease_ms
                .is_some_and(|ms| !(300..=300_000).contains(&ms))
            || self.bytes > 64 * 1024 * 1024
            || !(100..=30_000).contains(&self.claim_ms)
        {
            return Err(invalid("invalid independent anchor"));
        }
        Ok(())
    }
    fn parse(args: &[String], artifact: String) -> io::Result<Self> {
        let [
            ns,
            session,
            inc,
            operation,
            digest,
            bytes,
            claim_ms,
            host,
            profile_id,
            profile_sha256,
            principal,
            ttl,
        ] = args
        else {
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
            host: host.clone(),
            profile_id: profile_id.clone(),
            profile_sha256: profile_sha256.clone(),
            principal: principal.clone(),
            lease_ms: if ttl == "retain" {
                None
            } else {
                Some(ttl.parse().map_err(|_| invalid("invalid lease"))?)
            },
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
#[derive(Serialize, Deserialize)]
#[serde(remote = "Phase", rename_all = "snake_case")]
enum WirePhase {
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
    #[serde(with = "WirePhase")]
    phase: Phase,
    owner: Option<Witness>,
    launch_commitment: String,
    credential_digest: String,
    endpoint: Option<String>,
}
impl Record {
    fn validate(&self, namespace: &str, session: &str) -> io::Result<()> {
        self.anchor.validate()?;
        if self.schema != RECORD_SCHEMA
            || !fixed_hex(&self.launch_commitment, 32)
            || !fixed_hex(&self.credential_digest, 32)
            || self.profile != "local_vm_independent"
            || !(self.containment == DEFAULT_SCOPE
                || (cfg!(target_os = "linux")
                    && self.containment == "group"
                    && self.owner.is_some()
                    && matches!(
                        self.phase,
                        Phase::Sealed | Phase::Settled | Phase::NeverStarted
                    )))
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

pub(crate) const DEFAULT_SCOPE: &str = if cfg!(windows) { "strong" } else { "root" };

fn lock(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e),
    }
}
fn open_file(path: &Path, create: bool, exclusive: bool, write: bool) -> io::Result<File> {
    let file = platform::open_file(path, create, exclusive, write)?;
    platform::check_file(&file, false)?;
    Ok(file)
}

// The caller holds the store's exclusive lock from observation through replace.
// Only the final name is authoritative. No effect may follow a failed commit.
fn replace(
    root: &Path,
    name: &str,
    stage: &str,
    bytes: &[u8],
    limit: u64,
    maintenance: bool,
) -> io::Result<()> {
    if bytes.len() as u64 > limit {
        return Err(invalid("catalog exceeds bound"));
    }
    let next = root.join(stage);
    let mut file = open_file(&next, false, true, true)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    #[cfg(test)]
    if name == "generation" {
        tests::interrupt(if maintenance {
            "stage fence"
        } else {
            "stage clear"
        });
    }
    let _ = maintenance;
    fs::rename(next, root.join(name))?;
    #[cfg(test)]
    if name == "generation" {
        tests::interrupt(if maintenance {
            "publish fence"
        } else {
            "publish clear"
        });
    }
    platform::sync_directory(root)
}
fn load<T: serde::de::DeserializeOwned>(path: &Path, limit: u64) -> io::Result<T> {
    let file = open_file(path, false, false, false)?;
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(invalid("catalog exceeds bound"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}
fn physical(dir: &Path, value: &Record) -> io::Result<()> {
    let mut entries = 0;
    for item in fs::read_dir(dir)? {
        entries += 1;
        if entries > 4 {
            return Err(invalid("reservation metadata entry limit"));
        }
        let item = item?;
        let name = item.file_name();
        if (name == "socket" || name == "data") && cfg!(target_os = "linux") {
            if let Err(e) = platform::check_socket(&item.path())
                && e.kind() != io::ErrorKind::NotFound
            {
                return Err(e);
            }
        } else if !matches!(name.to_str(), Some("life" | "credential")) {
            return Err(invalid("interrupted or unexpected reservation metadata"));
        }
    }
    if let Some(endpoint) = &value.endpoint
        && *endpoint != platform::endpoint(dir, &value.launch_commitment)?
    {
        return Err(invalid("invalid endpoint identity"));
    }
    Ok(())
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
    #[serde(skip)]
    survivors: Vec<Slot>,
    #[serde(skip)]
    vacant: Vec<Slot>,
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
        let slot = Slot::of(&record.anchor)?;
        match record.phase.charge(vacant) {
            Charge::Locked => self.locked += 1,
            Charge::Reclaim => {
                self.vacant.push(slot);
                self.tombstones += 1;
                return Ok(());
            }
            charge => {
                self.unlocked_debt += 1;
                if charge == Charge::Prepared {
                    self.reclaimable_prepared += 1;
                }
            }
        }
        self.survivors.push(slot);
        self.resident += 1;
        self.bytes = self
            .bytes
            .checked_add(record.anchor.bytes)
            .ok_or_else(|| invalid("reservation overflow"))?;
        Ok(())
    }
}

// Bind the immutable anchor (including operation, original incarnation and
// artifact), never the mutable phase. Fixed lowercase hex needs no escaping.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Slot(String, String);
impl Slot {
    fn of(anchor: &Anchor) -> io::Result<Self> {
        Ok(Self(
            anchor.ids[1].clone(),
            local::digest(&serde_json::to_vec(anchor).map_err(io::Error::other)?),
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Generation {
    schema: u32,
    artifact: String,
    incarnation: String,
    survivors: Vec<Slot>,
    retiring: Option<Vec<Slot>>,
    maintenance: bool,
    records: Vec<Record>,
}
const MAX_GENERATION: u64 = MAX_RECORDS as u64 * (MAX_RECORD + 106) + 512;
impl Generation {
    fn record(&self, dir: &Path, sid: &str) -> io::Result<Record> {
        let r = self
            .records
            .iter()
            .find(|r| r.anchor.ids[1] == sid)
            .ok_or(io::ErrorKind::NotFound)?;
        physical(dir, r)?;
        Ok(r.clone())
    }
    fn check(&self, ns: &str) -> io::Result<()> {
        self.validate()?;
        if self.records.len() > MAX_RECORDS {
            return Err(ReserveRefusal::RecordLimit.error());
        }
        let mut seen = std::collections::BTreeSet::new();
        for r in &self.records {
            let id = &r.anchor.ids[1];
            r.validate(ns, id)?;
            if !seen.insert(id) || serde_json::to_vec(r)?.len() as u64 > MAX_RECORD {
                return Err(invalid("duplicate or oversized record"));
            }
            if let Some(slot) = self.retiring.iter().flatten().find(|s| &s.0 == id) {
                if Slot::of(&r.anchor)? != *slot
                    || r.anchor.ids[2] >= self.incarnation
                    || r.anchor.artifact != self.artifact
                    || r.phase.charge(true) != Charge::Reclaim
                {
                    return Err(invalid("invalid retirement authority"));
                }
            } else {
                self.verify(&r.anchor)?;
            }
        }
        if self
            .survivors
            .iter()
            .chain(self.retiring.iter().flatten())
            .any(|s| !seen.contains(&s.0))
        {
            return Err(invalid("missing inventory record"));
        }
        Ok(())
    }
    fn validate(&self) -> io::Result<()> {
        let deleting = self.retiring.as_deref().unwrap_or_default();
        if self.schema != GENERATION_SCHEMA
            || !fixed_hex(&self.incarnation, 16)
            || !fixed_hex(&self.artifact, 32)
            || self.survivors.len() + deleting.len() > MAX_RECORDS
            || (self.maintenance && deleting.is_empty())
            || (!self.maintenance && self.retiring.is_some() && !self.survivors.is_empty())
            || [self.survivors.as_slice(), deleting].iter().any(|slots| {
                !slots
                    .iter()
                    .all(|s| fixed_hex(&s.0, 16) && fixed_hex(&s.1, 32))
                    || !slots.windows(2).all(|p| p[0].0 < p[1].0)
            })
            || deleting
                .iter()
                .any(|s| self.survivors.binary_search_by(|v| v.0.cmp(&s.0)).is_ok())
        {
            return Err(invalid("invalid generation inventory"));
        }
        Ok(())
    }
    fn verify(&self, a: &Anchor) -> io::Result<()> {
        let survivor = self.survivors.binary_search_by(|s| s.0.cmp(&a.ids[1])).ok();
        if a.artifact != self.artifact
            || match survivor {
                Some(i) => a.ids[2] >= self.incarnation || self.survivors[i] != Slot::of(a)?,
                None => a.ids[2] != self.incarnation,
            }
        {
            return Err(ReserveRefusal::GenerationRetired.error());
        }
        Ok(())
    }
}

fn next_generation(incarnation: &str) -> io::Result<String> {
    if !fixed_hex(incarnation, 16) {
        return Err(invalid("invalid incarnation"));
    }
    u128::from_str_radix(incarnation, 16)
        .ok()
        .and_then(admission::successor)
        .map(|n| format!("{n:032x}"))
        .ok_or_else(|| invalid("namespace generation exhausted"))
}

#[derive(Clone)]
struct Namespace {
    #[cfg(test)]
    release_on_contention: Option<std::sync::Arc<File>>,
    root: PathBuf,
    id: String,
    artifact: String,
}
impl Namespace {
    fn open(path: &Path, id: &str, artifact: &str) -> io::Result<Self> {
        if !path.is_absolute()
            || !fixed_hex(id, 16)
            || !fixed_hex(artifact, 32)
            || path.file_name().and_then(|n| n.to_str()) != Some(id)
        {
            return Err(invalid(
                "expected absolute private namespace directory named by namespace ID",
            ));
        }
        platform::check_namespace(path)?;
        Ok(Self {
            #[cfg(test)]
            release_on_contention: None,
            root: path.to_path_buf(),
            id: id.into(),
            artifact: artifact.into(),
        })
    }
    fn guard_file(&self, create: bool) -> io::Result<File> {
        platform::check_namespace(&self.root)?;
        open_file(&self.root.join("admission.lock"), create, false, true)
    }
    // Only an observed lock conflict is a retryable outcome. Open, ACL,
    // validation and publication errors must retain their original origin.
    fn try_guard(&self) -> io::Result<Option<File>> {
        let file = self.guard_file(false)?;
        Ok(lock(&file)?.then_some(file))
    }
    fn guard(&self) -> io::Result<File> {
        self.acquire(self.guard_file(true)?)
    }
    fn read_guard(&self) -> io::Result<File> {
        self.acquire(self.guard_file(false)?)
    }
    fn acquire(&self, file: File) -> io::Result<File> {
        if lock(&file)? {
            return Ok(file);
        }
        #[cfg(test)]
        if let Some(holder) = &self.release_on_contention {
            holder.unlock()?;
        }
        // Only contend on the cold path. The worker owns the file so even a
        // lock acquired after the caller timed out is immediately released.
        bounded(
            LOCK_WAIT,
            || ReserveRefusal::GuardBusy.error(),
            move || {
                file.lock()?;
                Ok(file)
            },
        )
    }
    // All fence reads and publications below hold the admission guard.
    // Unlike a session's pending publication, an unpublished fence update
    // cannot have authorized deletion or admission. Discard only this exact
    // private pending file, after validating the authoritative fence (or an
    // otherwise empty, never-issued namespace).
    fn generation_state(&self, initialize: bool) -> io::Result<Generation> {
        let state = self.read_generation(initialize)?;
        self.remove_pending_generation(&self.root.join("generation.next"))?;
        Ok(state)
    }
    fn read_generation(&self, initialize: bool) -> io::Result<Generation> {
        let path = self.root.join("generation");
        let pending = self.root.join("generation.next");
        let state = match load::<Generation>(&path, MAX_GENERATION) {
            Ok(state) => {
                state.check(&self.id)?;
                if state.artifact != self.artifact {
                    return Err(ReserveRefusal::BuildMismatch.error());
                }
                state
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && initialize => {
                for entry in fs::read_dir(&self.root)? {
                    if !matches!(
                        entry?.file_name().to_str(),
                        Some("admission.lock" | "generation.next")
                    ) {
                        return Err(invalid("missing generation in nonempty namespace"));
                    }
                }
                self.remove_pending_generation(&pending)?;
                let random = local::random()?;
                // Random initial namespace epoch, then non-wrapping increments.
                let mut initial = [0; 16];
                initial.copy_from_slice(&random[..16]);
                let state = Generation {
                    records: Vec::new(),
                    schema: GENERATION_SCHEMA,
                    maintenance: false,
                    survivors: Vec::new(),
                    artifact: self.artifact.clone(),
                    incarnation: format!("{:032x}", u128::from_be_bytes(initial)),
                    retiring: None,
                };
                self.publish_generation(&state)?;
                state
            }
            Err(e) => return Err(e),
        };
        Ok(state)
    }
    fn remove_pending_generation(&self, path: &Path) -> io::Result<()> {
        match open_file(path, false, false, false) {
            Ok(file) => {
                drop(file);
                fs::remove_file(path)?;
                platform::sync_directory(&self.root)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }
    fn publish_generation(&self, state: &Generation) -> io::Result<()> {
        state.check(&self.id)?;
        if state.artifact != self.artifact {
            return Err(invalid("cannot publish another build generation"));
        }
        replace(
            &self.root,
            "generation",
            "generation.next",
            &serde_json::to_vec(state)?,
            MAX_GENERATION,
            state.maintenance,
        )
    }
    fn update(&self, record: &Record) -> io::Result<()> {
        let mut state = self.read_generation(false)?;
        state.verify(&record.anchor)?;
        let current = state
            .records
            .iter_mut()
            .find(|r| r.anchor == record.anchor)
            .ok_or_else(|| invalid("unknown anchor"))?;
        if !(current.phase.permits(record.phase)
            || (current.phase == Phase::Prepared
                && record.phase == Phase::Prepared
                && current.endpoint.is_none()
                && record.endpoint.is_some()))
            || current.launch_commitment != record.launch_commitment
            || current.credential_digest != record.credential_digest
            || current.owner.is_some() && current.owner != record.owner
            || current.endpoint.is_some() && current.endpoint != record.endpoint
        {
            return Err(invalid("invalid catalog transition"));
        }
        *current = record.clone();
        self.publish_generation(&state)
    }
    fn generation(&self) -> io::Result<String> {
        let _guard = self.guard()?;
        let mut state = self.generation_state(true)?;
        if state.maintenance {
            return self.finish_retirement(state);
        }
        if state.retiring.is_some() {
            return Err(ReserveRefusal::GenerationRetiring.error());
        }
        // Only planning may advance the admission fence under record pressure.
        let mut occupied = 0;
        for entry in fs::read_dir(&self.root)? {
            let name = entry?.file_name();
            if matches!(name.to_str(), Some("generation" | "admission.lock")) {
                continue;
            }
            if !name.to_str().is_some_and(|id| fixed_hex(id, 16)) {
                return Err(invalid("unexpected namespace entry"));
            }
            occupied += 1;
            if occupied > MAX_RECORDS {
                return Err(ReserveRefusal::RecordLimit.error());
            }
        }
        if occupied != state.records.len() {
            return Err(invalid("unresolved physical inventory"));
        }
        if occupied < state.survivors.len() {
            return Err(invalid("missing survivor"));
        }
        if occupied == MAX_RECORDS {
            let census = self.census(None, true, &state)?;
            if census.vacant.is_empty() {
                return Err(ReserveRefusal::RecordLimit.error());
            }
            state = self.publish_inventory(&state, census, true)?;
            return self.finish_retirement(state);
        }
        Ok(state.incarnation)
    }
    fn active_generation(&self, expected: Option<&str>) -> io::Result<Generation> {
        let state = self.generation_state(false)?;
        if expected.is_some_and(|id| id != state.incarnation) {
            return Err(ReserveRefusal::GenerationRetired.error());
        }
        if state.retiring.is_some() {
            return Err(ReserveRefusal::GenerationRetiring.error());
        }
        Ok(state)
    }
    fn existing(&self, sid: &str, expected: Option<&str>) -> io::Result<(PathBuf, Record)> {
        self.lookup(&self.generation_state(false)?, sid, expected)
    }
    fn lookup(
        &self,
        state: &Generation,
        sid: &str,
        expected: Option<&str>,
    ) -> io::Result<(PathBuf, Record)> {
        if state.retiring.is_some() && !state.maintenance {
            return Err(ReserveRefusal::GenerationRetiring.error());
        }
        let dir = self.dir(sid)?;
        let record = state.record(&dir, sid)?;
        state.verify(&record.anchor)?;
        if expected.is_some_and(|id| id != record.anchor.ids[2]) {
            return Err(ReserveRefusal::GenerationRetired.error());
        }
        Ok((dir, record))
    }
    // Intentionally close a generation only after all custody and lifetime
    // credits are positively released. No age-based forgiveness. The fence
    // moves first; the exact bounded inventory is then safely resumable.
    fn retire(&self, expected: &str) -> io::Result<String> {
        let _guard = self.guard()?;
        let mut state = self.generation_state(false)?;
        if state.maintenance {
            return Err(ReserveRefusal::GenerationRetiring.error());
        }
        if state.retiring.is_some() {
            if next_generation(expected)? != state.incarnation {
                return Err(ReserveRefusal::GenerationRetired.error());
            }
        } else {
            if state.incarnation != expected {
                return Err(ReserveRefusal::GenerationRetired.error());
            }
            state = self.begin_retirement(&state)?;
        }
        self.finish_retirement(state)
    }
    fn begin_retirement(&self, state: &Generation) -> io::Result<Generation> {
        // Reclaim positively pre-effect PREPARED records as usual. Every
        // RESERVED/SEALED debt, locked terminal or incomplete record blocks.
        let capacity = self
            .census(None, true, state)
            .map_err(|_| invalid("cannot verify quiescence"))?;
        if capacity.resident != 0 || capacity.locked != 0 || capacity.records != capacity.tombstones
        {
            return Err(ReserveRefusal::NotQuiescent.error());
        }
        self.publish_inventory(state, capacity, false)
    }
    fn publish_inventory(
        &self,
        state: &Generation,
        mut census: Capacity,
        maintenance: bool,
    ) -> io::Result<Generation> {
        census.survivors.sort_unstable();
        census.vacant.sort_unstable();
        let next = Generation {
            records: self.read_generation(false)?.records,
            schema: GENERATION_SCHEMA,
            artifact: self.artifact.clone(),
            incarnation: next_generation(&state.incarnation)?,
            survivors: census.survivors,
            retiring: Some(census.vacant),
            maintenance,
        };
        self.publish_generation(&next)?;
        Ok(next)
    }
    fn finish_retirement(&self, mut state: Generation) -> io::Result<String> {
        platform::sync_directory(&self.root)?;
        let ids = state
            .retiring
            .as_ref()
            .ok_or_else(|| invalid("retirement not published"))?;
        for slot in &state.survivors {
            let dir = self.dir(&slot.0)?;
            let r = state.record(&dir, &slot.0)?;
            state.verify(&r.anchor)?;
            open_file(&dir.join("life"), false, false, true)?;
        }
        let mut count = 0;
        for entry in fs::read_dir(&self.root)? {
            let name = entry?.file_name();
            if matches!(name.to_str(), Some("admission.lock" | "generation")) {
                continue;
            }
            count += 1;
            let id = name
                .to_str()
                .ok_or_else(|| invalid("unexpected namespace entry"))?;
            if count > MAX_RECORDS
                || (ids.binary_search_by(|s| s.0.as_str().cmp(id)).is_err()
                    && state
                        .survivors
                        .binary_search_by(|s| s.0.as_str().cmp(id))
                        .is_err())
            {
                return Err(invalid("unexpected retirement entry"));
            }
        }
        for slot in ids {
            let sid = &slot.0;
            let dir = self.root.join(sid);
            match fs::symlink_metadata(&dir) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
                Ok(_) => platform::check_directory(&dir)?,
            }

            // Every deletion was bound to this exact terminal record before touching the directory.
            for entry in fs::read_dir(&dir)? {
                if entry?.file_name() != "life" {
                    return Err(invalid("unexpected retired session metadata"));
                }
            }
            let life = dir.join("life");
            match open_file(&life, false, false, true) {
                Ok(file) => {
                    if !lock(&file)? {
                        return Err(invalid("retired lifetime unexpectedly locked"));
                    }
                    drop(file);
                    fs::remove_file(&life)?;
                    #[cfg(test)]
                    tests::interrupt("life");
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            fs::remove_dir(&dir)?;
            #[cfg(test)]
            tests::interrupt("directory");
        }
        platform::sync_directory(&self.root)?;

        state
            .records
            .retain(|r| !ids.iter().any(|slot| slot.0 == r.anchor.ids[1]));
        state.retiring = None;
        state.maintenance = false;
        self.publish_generation(&state)?;
        Ok(state.incarnation)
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
    fn census(
        &self,
        requested: Option<&str>,
        reclaim: bool,
        generation: &Generation,
    ) -> io::Result<Capacity> {
        let mut capacity = Capacity::default();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_str(), Some("admission.lock" | "generation")) {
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

            let mut record = generation.record(&dir, sid)?;
            generation.verify(&record.anchor)?;
            let life = open_file(&dir.join("life"), false, false, true)?;
            let vacant = lock(&life)?;
            // PREPARED cannot have acquired a root without SEALED. Preserve
            // the original negative publication rule; never forgive RESERVED
            // or SEALED just because the lifetime exclusion is vacant.
            if reclaim && record.phase.charge(vacant) == Charge::Prepared {
                record.phase = Phase::NeverStarted;
                self.update(&record)?;
            }
            if reclaim && vacant && record.phase != Phase::Reserved {
                platform::retire_stale_endpoint(&dir)?;
                remove_credential(&dir, &record)?;
            }
            capacity.account(&record, vacant)?;
        }
        if capacity.records != generation.records.len() {
            return Err(invalid("missing physical reservation"));
        }
        for prior in &generation.survivors {
            if !capacity.survivors.contains(prior) && !capacity.vacant.contains(prior) {
                return Err(invalid("missing survivor"));
            }
        }
        Ok(capacity)
    }
    fn capacity(&self) -> io::Result<Capacity> {
        let _guard = self.guard()?;
        let generation = self.active_generation(None)?;
        self.census(None, false, &generation)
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
        if anchor.artifact != self.artifact {
            return Err(ReserveRefusal::BuildMismatch.error());
        }
        let commitment = local::digest(launch);
        let _guard = self.guard().map_err(ReserveRefusal::before_reservation)?;
        let generation = self
            .active_generation(Some(&anchor.ids[2]))
            .map_err(ReserveRefusal::before_reservation)?;
        let dir = self.root.join(&anchor.ids[1]);
        // Test the exact identity before any bounded census can stop at quota.
        // An existing or incomplete identity is never a fresh admission.
        match fs::symlink_metadata(&dir) {
            Ok(_) => return Err(ReserveRefusal::IdentityExists.error()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return Err(ReserveRefusal::MetadataUnverifiable.error()),
        }
        let capacity = self
            .census(Some(&anchor.ids[1]), true, &generation)
            .map_err(ReserveRefusal::before_reservation)?;
        if capacity.records >= MAX_RECORDS {
            return Err(ReserveRefusal::RecordLimit.error());
        }
        if !admission::permits(
            capacity.resident,
            MAX_RESIDENT,
            capacity.bytes,
            anchor.bytes,
            byte_limit,
        ) {
            return Err(ReserveRefusal::ResourceLimit.error());
        }
        platform::endpoint(&dir, &commitment)
            .map_err(|_| ReserveRefusal::InvalidEndpoint.error())?;
        // No typed pre-effect refusal may originate past this boundary.

        let mut state = self.read_generation(false)?;
        state.records.push(Record {
            schema: RECORD_SCHEMA,
            profile: "local_vm_independent".into(),
            containment: DEFAULT_SCOPE.into(),
            anchor: anchor.clone(),
            phase: Phase::Reserved,
            owner: None,
            launch_commitment: commitment,
            credential_digest: local::digest(key),
            endpoint: None,
        });
        self.publish_generation(&state)?;
        #[cfg(test)]
        tests::interrupt("reserve committed");
        platform::create_directory(&dir)?;
        // Any interruption from here leaves either a sealed record or an
        // incomplete directory that blocks new admission. Never overwrite it.
        open_file(&dir.join("life"), false, true, true)?;
        let mut credential = open_file(&dir.join("credential"), false, true, true)?;
        credential.write_all(key)?;
        credential.sync_all()?;
        drop(credential);
        platform::sync_directory(&self.root)
    }
    fn reject_unclaimed(&self, anchor: &Anchor) -> io::Result<()> {
        let _guard = self.guard()?;
        let (dir, mut record) = self.existing(&anchor.ids[1], Some(&anchor.ids[2]))?;
        let life = open_file(&dir.join("life"), false, false, true)?;
        if record.anchor != *anchor || record.phase != Phase::Reserved || !lock(&life)? {
            return Err(invalid("cannot prove unclaimed reservation"));
        }
        record.phase = Phase::NeverStarted;
        self.update(&record)?;
        remove_credential(&dir, &record)
    }
    fn inspect(&self, sid: &str) -> io::Result<Observation> {
        self.observe(sid, false, None)
    }
    fn observe(&self, sid: &str, resolve: bool, expected: Option<&str>) -> io::Result<Observation> {
        let _guard = self.read_guard()?;
        let obs = self.observe_locked(sid, resolve, expected)?;
        if resolve {
            // Local discovery checks the private credential but never emits it.
            credential(&self.dir(sid)?, &obs.record)?;
        }
        Ok(obs)
    }
    fn observe_locked(
        &self,
        sid: &str,
        resolve: bool,
        expected: Option<&str>,
    ) -> io::Result<Observation> {
        // Discovery must leave interrupted publications for a writer to reconcile.
        let (dir, record) = self.lookup(&self.read_generation(false)?, sid, expected)?;
        let life = open_file(&dir.join("life"), false, false, true)?;
        let lifetime_locked = !lock(&life)?;
        if resolve && !lifetime_locked {
            return Err(denied("owner lifetime lock released"));
        }
        if resolve && record.endpoint.is_none() {
            return Err(denied("owner endpoint unpublished"));
        }
        Ok(Observation {
            record,
            lifetime_locked,
        })
    }
    fn claim(&self, anchor: &Anchor, launch: &[u8; 32]) -> io::Result<Reservation> {
        let _guard = self.guard()?;
        let (dir, mut record) = self.existing(&anchor.ids[1], Some(&anchor.ids[2]))?;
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
        self.update(&record)?;
        Ok(Reservation {
            namespace: self.clone(),
            dir,
            record,
            claim_at,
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
    key: [u8; 32],
    _life: File,
}
impl Reservation {
    pub(crate) fn data_directory(&self) -> &Path {
        &self.dir
    }
    pub(crate) fn anchor(&self) -> &Anchor {
        &self.record.anchor
    }
    // Publish only a bound, usable endpoint, under the same layout guard as
    // admission. A crash before publication cannot authorize workload effects.
    pub(crate) fn listen(&mut self) -> io::Result<(local::Listener, local::Authority)> {
        let _guard = self.namespace.guard()?;
        self.validate_current()?;
        if self.record.phase != Phase::Prepared
            || self.record.endpoint.is_some()
            || Deadline::now() >= self.claim_at
        {
            return Err(invalid("invalid endpoint preparation"));
        }
        let endpoint = platform::endpoint(&self.dir, &self.record.launch_commitment)?;
        let listener = local::Listener::bind(&endpoint, &self.dir)?;
        let mut record = self.record.clone();
        record.endpoint = Some(endpoint);
        self.namespace.update(&record)?;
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
        let (dir, record) = self
            .namespace
            .existing(&self.record.anchor.ids[1], Some(&self.record.anchor.ids[2]))?;
        if dir != self.dir || record != self.record {
            return Err(invalid("reservation changed outside owner"));
        }
        Ok(())
    }
    fn publish_phase(&mut self, next: Phase, scope: Option<&str>) -> io::Result<()> {
        let mut record = self.record.clone();
        record.phase = next;
        if let Some(scope) = scope {
            scope.clone_into(&mut record.containment);
        }
        self.namespace.update(&record)?;
        self.record = record;
        Ok(())
    }
    pub(crate) fn is_sealed(&self) -> bool {
        self.record.phase == Phase::Sealed
    }
    pub(crate) fn seal(&mut self, scope: &str) -> io::Result<SealOutcome> {
        self.seal_with_clock(scope, Deadline::now)
    }
    // The injected clock is used by native tests to exercise the exact
    // under-guard comparison without relying on a narrow scheduling race.
    fn seal_with_clock(
        &mut self,
        scope: &str,
        mut now: impl FnMut() -> Deadline,
    ) -> io::Result<SealOutcome> {
        if !self.record.phase.permits(Phase::Sealed) {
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
        // PREPARED knows only the platform default. Bind the verified
        // START scope atomically with the seal, before any workload effect.
        self.publish_phase(Phase::Sealed, Some(scope))?;
        Ok(SealOutcome::Sealed)
    }
    // False is exclusively a pre-publication guard conflict, not a failed
    // or ambiguous publication. No retry follows a real I/O error.
    fn try_transition(&mut self, next: Phase) -> io::Result<bool> {
        if !self.record.phase.permits(next) {
            return Err(invalid("invalid settlement transition"));
        }
        let Some(_guard) = self.namespace.try_guard()? else {
            return Ok(false);
        };
        self.validate_current()?;
        self.publish_phase(next, None)?;
        Ok(true)
    }
    // Only the owner may use these after positive pre-effect or cleanup
    // evidence. No Drop implementation ever forgives an uncertain record.
    pub(crate) fn never_started(&mut self) -> io::Result<bool> {
        self.try_transition(Phase::NeverStarted)
    }
    pub(crate) fn settled(&mut self) -> io::Result<bool> {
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
    let (mut ready, notify) = io::pipe()?;
    let mut child = platform::spawn(exe, &ns.root, args, reader, notify)
        .map_err(|e| io::Error::new(e.kind(), format!("spawn owner: {e}")))?;
    writer.write_all(&launch)?;
    drop(writer);
    let pid = platform::child_pid(&child)?;
    // The private pipe wakes us after publication or on owner exit. It
    // conveys no authority. Validate the record and the original child.
    let unknown = || {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "prepared receipt unknown; inspect original anchor",
        )
    };
    let mut child = bounded(LAUNCH_WAIT, unknown, move || {
        if ready.read(&mut [0])? == 0 {
            child.wait()?;
        }
        Ok(child)
    })?;
    let obs = ns.inspect(&anchor.ids[1])?;
    if let Some(status) = child.try_wait()? {
        // Only a witnessed exit can release a still-unclaimed reservation.
        if obs.record.phase == Phase::Reserved {
            ns.reject_unclaimed(anchor)?;
        }
        return Err(io::Error::other(format!(
            "independent owner exited before receipt: {status}"
        )));
    }
    if obs.record.anchor != *anchor
        || obs.record.phase != Phase::Prepared
        || obs.record.endpoint.is_none()
        || !obs.lifetime_locked
        || !obs
            .record
            .owner
            .as_ref()
            .is_some_and(|w| w.pid == pid && vm_identity(pid).is_ok_and(|id| id == w.identity))
        || child.try_wait()?.is_some()
    {
        return Err(invalid(
            "prepared owner not confirmed; inspect original anchor",
        ));
    }
    receipt(&obs, await_receipt)
}

// Blocking operations here are confined to single-use bootstrap commands.
// A timeout never authorizes a mutation in the worker.
pub(crate) fn bounded<T: Send + 'static>(
    limit: Duration,
    timeout: impl FnOnce() -> io::Error,
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    use std::sync::mpsc::{RecvTimeoutError, sync_channel};
    let (tx, rx) = sync_channel(1);
    std::thread::Builder::new().spawn(move || {
        let _ = tx.send(work());
    })?;
    rx.recv_timeout(limit).map_err(|error| match error {
        RecvTimeoutError::Timeout => timeout(),
        RecvTimeoutError::Disconnected => io::Error::other(error),
    })?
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
        bounded(
            LAUNCH_WAIT,
            || io::ErrorKind::TimedOut.into(),
            || {
                let mut byte = [0];
                io::stdin().read_exact(&mut byte)?;
                if byte != [1] {
                    return Err(invalid("invalid command receipt"));
                }
                Ok(())
            },
        )?;
    }
    Ok(())
}

// The launch proof is never persisted or passed in argv. Bound the read even
// for a manually invoked internal command with an open but silent stdin.
fn launch_proof() -> io::Result<[u8; 32]> {
    bounded(
        LAUNCH_WAIT,
        || io::ErrorKind::TimedOut.into(),
        || {
            let mut input = platform::bootstrap_reader()?;
            let mut proof = [0; 32];
            input.read_exact(&mut proof)?;
            let mut trailing = [0];
            if input.read(&mut trailing)? != 0 {
                return Err(invalid("invalid launch proof"));
            }
            Ok(proof)
        },
    )
}

/// Private engineering CLI, not an Elixir capability or public interface.
#[doc(hidden)]
/// Resolve a private endpoint under the native lifetime and credential checks.
/// An agent may present only the exact host-pinned principal and portable intent.
pub fn check_installation(path: &Path, audit: &Path, ns: &str, artifact: &str) -> io::Result<()> {
    Namespace::open(path, ns, artifact)?;
    if !audit.is_absolute() || audit.starts_with(path) || path.starts_with(audit) {
        return Err(invalid("audit location"));
    }
    platform::check_namespace(audit)
}

pub fn resolve(
    path: &Path,
    artifact: &str,
    ns: &str,
    sid: &str,
    principal: &str,
) -> io::Result<(String, local::Authority, serde_json::Value)> {
    let ns = Namespace::open(path, ns, artifact)?;
    // The long-lived agent must never leave a lock waiter behind.
    let _guard = ns
        .try_guard()?
        .ok_or_else(|| ReserveRefusal::GuardBusy.error())?;
    resolve_locked(&ns, sid, principal)
}

/// Read original terminal evidence without requiring a live private endpoint.
/// A vacant lifetime lock alone never proves no execution or cleanup.
pub fn inspect_terminal(
    path: &Path,
    artifact: &str,
    namespace: &str,
    sid: &str,
    principal: &str,
) -> io::Result<Option<serde_json::Value>> {
    let ns = Namespace::open(path, namespace, artifact)?;
    let _guard = ns
        .try_guard()?
        .ok_or_else(|| ReserveRefusal::GuardBusy.error())?;
    let observation = ns.observe_locked(sid, false, None)?;
    let record = observation.record;
    if record.anchor.principal != principal || record.anchor.artifact != ns.artifact {
        return Err(denied("binding mismatch"));
    }
    if observation.lifetime_locked || !matches!(record.phase, Phase::Settled | Phase::NeverStarted)
    {
        return Ok(None);
    }
    let phase = if record.phase == Phase::Settled {
        "settled"
    } else {
        "never_started"
    };
    Ok(Some(serde_json::json!({"anchor":record.anchor,"record":{
        "session":sid,"incarnation":record.anchor.ids[2],"scope":record.containment,
        "phase":phase,"locked":false,"bytes":record.anchor.bytes
    }})))
}

fn resolve_locked(
    ns: &Namespace,
    sid: &str,
    principal: &str,
) -> io::Result<(String, local::Authority, serde_json::Value)> {
    let r = ns.observe_locked(sid, true, None)?.record;
    if r.anchor.principal != principal || r.anchor.artifact != ns.artifact {
        return Err(denied("binding mismatch"));
    }
    let key = credential(&ns.dir(sid)?, &r)?;
    let facts = serde_json::to_value(&r.anchor)?;
    Ok((
        r.endpoint.ok_or_else(|| denied("no endpoint"))?,
        local::Authority::new(r.anchor, key),
        facts,
    ))
}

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
                "independent-prepare"
                    | "independent-claim"
                    | "independent-inspect"
                    | "independent-resolve"
                    | "independent-generation"
                    | "independent-manage"
                    | "independent-retire"
            )
        })
    {
        return Err(invalid("unsupported receipt mode"));
    }
    match args {
        [mode, path, ns, action @ ..] if mode == "independent-manage" => {
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
            let report = management::execute(&namespace, action)?;
            receipt(&report, await_receipt)
        }
        [mode, path, ns] if mode == "independent-generation" => {
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
            let report = match namespace.generation() {
                Ok(incarnation) => {
                    serde_json::json!({"schema": 1, "namespace": ns, "artifact": namespace.artifact, "incarnation": incarnation})
                }
                Err(error) => match ReserveRefusal::from_error(&error) {
                    Some(reason) => {
                        serde_json::json!({"schema": 1, "namespace": ns, "artifact": namespace.artifact, "reason": reason})
                    }
                    None => return Err(error),
                },
            };
            receipt(&report, await_receipt)
        }
        [mode, path, ns, incarnation, audit, op] if mode == "independent-retire" => {
            if !fixed_hex(incarnation, 16) {
                return Err(invalid("invalid incarnation"));
            }
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
            let report = match management::audit::retire(
                &namespace,
                incarnation,
                Path::new(audit),
                op,
            ) {
                Ok(current) => {
                    serde_json::json!({"schema": 1, "namespace": ns, "artifact": namespace.artifact, "retired": current["retired"], "incarnation": current["incarnation"], "operation_id":current["operation_id"]})
                }
                Err(error) => match ReserveRefusal::from_error(&error) {
                    Some(reason) => {
                        serde_json::json!({"schema": 1, "namespace": ns, "artifact": namespace.artifact, "incarnation": incarnation, "reason": reason})
                    }
                    None if await_receipt => {
                        serde_json::json!({"schema":1, "namespace": ns, "artifact": namespace.artifact, "incarnation": incarnation, "reason": "unverifiable"})
                    }
                    None => return Err(error),
                },
            };
            receipt(&report, await_receipt)
        }
        [mode, path, ns] if mode == "independent-admission" => {
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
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
        [mode, path, ns, sid] if mode == "independent-claim" => {
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
            let (endpoint, auth, anchor) = {
                let _guard = match namespace.read_guard() {
                    Ok(guard) => guard,
                    Err(e) if ReserveRefusal::from_error(&e) == Some(ReserveRefusal::GuardBusy) => {
                        return receipt(&serde_json::json!({"error":"busy"}), await_receipt);
                    }
                    Err(e) => return Err(e),
                };
                resolve_locked(&namespace, sid, "local")?
            };
            let (_, _, info) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(async {
                    tokio::time::timeout(
                        Duration::from_secs(2),
                        local::handshake(&endpoint, &auth, "inspect", None, None),
                    )
                    .await?
                })?;
            receipt(
                &serde_json::json!({"anchor":anchor,"attachment_epoch":info["attachment_epoch"],"attach_id":info["attach_id"]}),
                await_receipt,
            )
        }
        [mode, path, ns, sid] if mode == "independent-inspect" => {
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
            receipt(&namespace.inspect(sid)?, await_receipt)
        }
        [mode, path, ns, sid, incarnation] if mode == "independent-resolve" => {
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
            let observation = namespace.observe(sid, true, Some(incarnation))?;
            receipt(&observation, await_receipt)
        }
        #[cfg(windows)]
        [mode, path, ns, sid, incarnation] if mode == "independent-bridge" => {
            let namespace =
                Namespace::open(Path::new(path), ns, &artifact(&std::env::current_exe()?)?)?;
            let obs = namespace.observe(sid, true, Some(incarnation))?;
            let endpoint = obs
                .record
                .endpoint
                .as_deref()
                .ok_or_else(|| invalid("endpoint not published"))?;
            let report = serde_json::to_vec(&obs)?;
            if report.len() > 8192 {
                return Err(invalid("resolution exceeds limit"));
            }
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(local::bridge(endpoint, report))
        }
        [mode, path, rest @ ..]
            if matches!(mode.as_str(), "independent-prepare" | "independent-owner") =>
        {
            let exe = std::env::current_exe()?;
            let anchor = Anchor::parse(rest, artifact(&exe)?)?;
            let ns = match Namespace::open(Path::new(path), &anchor.ids[0], &anchor.artifact) {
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
