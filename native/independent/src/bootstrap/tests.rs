#[path = "../../../examples/support/private_root.rs"]
mod private_root;
use super::*;
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicU32, Ordering},
};

// Linux flock rights survive fork until exec even for CLOEXEC descriptors.
// Give each namespace test its own process, just like a real owner. Other
// tests can fork concurrently without ever inheriting this test's locks.
#[path = "../../../examples/support/child.rs"]
mod child;

#[cfg(target_os = "linux")]
pub(crate) fn namespace_worker() -> io::Result<bool> {
    let thread = std::thread::current();
    let name = thread.name().expect("named libtest case");
    const WORKER: &str = "SUB_NAMESPACE_TEST";
    if std::env::var(WORKER).as_deref() == Ok(name) {
        return Ok(true);
    }
    let output = child::run(
        std::process::Command::new(std::env::current_exe()?)
            .args(["--include-ignored", "--nocapture", "--exact", name])
            .env(WORKER, name)
            .stdin(std::process::Stdio::null()),
        Duration::from_secs(60),
    )?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "{name}: {}\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    for line in stdout
        .lines()
        .filter(|line| line.starts_with("catalog_us "))
    {
        println!("{line}");
    }
    Ok(false)
}

macro_rules! isolated_namespace {
    () => {
        #[cfg(target_os = "linux")]
        if !crate::bootstrap::tests::namespace_worker()? {
            return Ok(());
        }
    };
}
#[cfg(feature = "managed")]
pub(crate) use isolated_namespace;

impl Reservation {
    #[cfg(feature = "managed")]
    pub(crate) fn expire_claim_for_test(&mut self) -> Deadline {
        self.claim_at = Deadline::now();
        self.claim_at
    }
}

static SERIAL: AtomicU32 = AtomicU32::new(0);
pub(crate) struct Fixture {
    root: PathBuf,
    namespace: Namespace,
    pub(crate) anchor: Anchor,
}
impl Fixture {
    pub(crate) fn new(operation: &str, digest: &str, claim_ms: u64) -> io::Result<Self> {
        let base = std::env::var_os("SUB_C2_TEST_ROOT")
            .map_or_else(std::env::temp_dir, PathBuf::from)
            .canonicalize()?;
        let root = base.join(format!(
            "sub-c2-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        private_root::create_test_root(&root, true)?;
        private_root::check_test_object(&root)?;
        let mut ids = ["aa".repeat(16), "bb".repeat(16), String::new()];
        let path = root.join(&ids[0]);
        let result = (|| {
            platform::create_directory(&path)?;
            let namespace = Namespace::open(&path, &ids[0], &"dd".repeat(32))?;
            ids[2] = namespace.generation()?;
            let anchor = Anchor {
                ids,
                operation: operation.into(),
                digest: digest.into(),
                bytes: 65536,
                claim_ms,
                host: "local".into(),
                profile_id: "local".into(),
                profile_sha256: "aa".repeat(32),
                principal: "local".into(),
                lease_ms: None,
                artifact: "dd".repeat(32),
            };
            Ok(Self {
                root: root.clone(),
                namespace,
                anchor,
            })
        })();
        if result.is_err() {
            fs::remove_dir_all(&root)?;
        }
        result
    }
    pub(crate) fn reserve_and_claim(&self) -> io::Result<Reservation> {
        // Windows rendezvous names are global to the local pipe namespace,
        // not scoped to this fixture's private directory. Independent tests
        // may listen concurrently; use the same fresh launch proof as prepare.
        let launch = local::random()?;
        self.namespace.reserve(&self.anchor, &launch, &[2; 32])?;
        self.namespace.claim(&self.anchor, &launch)
    }
    pub(crate) fn assert_state(&self, phase: &str, locked: bool) -> io::Result<()> {
        let observation = self.namespace.inspect(&self.anchor.ids[1])?;
        assert_eq!(
            serde_json::to_value(&observation.record).map_err(io::Error::other)?["phase"],
            phase
        );
        assert_eq!(observation.lifetime_locked, locked);
        assert_eq!(observation.record.anchor, self.anchor);
        Ok(())
    }
    pub(crate) fn hold_admission(&self) -> io::Result<File> {
        self.namespace.guard()
    }
    #[cfg(feature = "managed")]
    pub(crate) fn endpoint(&self) -> io::Result<String> {
        self.namespace
            .inspect(&self.anchor.ids[1])?
            .record
            .endpoint
            .ok_or_else(|| invalid("fixture listener not published"))
    }
    #[cfg(feature = "managed")]
    pub(crate) fn assert_expired_debt(&self) -> io::Result<()> {
        self.assert_state("sealed", false)?;
        let dir = self.namespace.dir(&self.anchor.ids[1])?;
        let record = self.namespace.inspect(&self.anchor.ids[1])?.record;
        assert_eq!(credential(&dir, &record)?, [2; 32]);
        let error = self.namespace.retire(&self.anchor.ids[2]).unwrap_err();
        assert_eq!(
            ReserveRefusal::from_error(&error),
            Some(ReserveRefusal::NotQuiescent)
        );
        assert_eq!(self.namespace.generation()?, self.anchor.ids[2]);
        assert!(!dir.join("credential").exists());
        self.assert_state("sealed", false)?;
        let c = self.namespace.capacity()?;
        assert_eq!((c.records, c.resident, c.bytes), (1, 1, self.anchor.bytes));
        assert_eq!(
            (c.locked, c.unlocked_debt, c.sealed, c.tombstones),
            (0, 1, 1, 0)
        );
        Ok(())
    }
    pub(crate) fn missing_executable(&self) -> PathBuf {
        self.root.join("missing-executable")
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        // Fixture owns only this fresh root; no production namespace removal.
        let _ = fs::remove_dir_all(&self.root);
    }
}
fn fixture() -> io::Result<Fixture> {
    Fixture::new(&"11".repeat(16), &"22".repeat(32), 30_000)
}
fn alternate(f: &Fixture, i: usize) -> Anchor {
    let mut a = f.anchor.clone();
    a.ids[1] = format!("{i:032x}");
    a
}

#[test]
fn bootstrap_anchor_and_exclusion() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32])?;
    f.assert_state("reserved", false)?;
    for field in 0..11 {
        let mut other = f.anchor.clone();
        match field {
            0 => other.ids[2] = "ee".repeat(16),
            1 => other.operation = "ee".repeat(16),
            2 => other.digest = "ee".repeat(32),
            3 => other.artifact = "ee".repeat(32),
            4 => other.host = "other".into(),
            5 => other.profile_id = "other".into(),
            6 => other.profile_sha256 = "ee".repeat(32),
            7 => other.bytes -= 1,
            8 => other.claim_ms -= 1,
            9 => other.principal = "other".into(),
            _ => other.lease_ms = Some(3000),
        }
        // Lease and principal are checked independently of portable identity.
        assert_eq!(other.hash() == f.anchor.hash(), field >= 9);
        assert!(f.namespace.claim(&other, &[1; 32]).is_err());
    }
    let mut owner = f.namespace.claim(&f.anchor, &[1; 32])?;
    f.assert_state("prepared", true)?;
    assert!(f.namespace.claim(&f.anchor, &[1; 32]).is_err());
    assert!(f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32]).is_err());
    assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
    assert!(owner.seal(DEFAULT_SCOPE).is_err());
    f.assert_state("sealed", true)?;
    drop(owner);
    f.assert_state("sealed", false)?;
    assert!(f.namespace.claim(&f.anchor, &[1; 32]).is_err());
    assert!(f.namespace.reject_unclaimed(&f.anchor).is_err());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn group_scope_binds_only_at_seal_and_survives_settlement() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let mut owner = f.reserve_and_claim()?;
    let mut premature = owner.record.clone();
    premature.containment = "group".into();
    assert!(
        premature
            .validate(&f.anchor.ids[0], &f.anchor.ids[1])
            .is_err()
    );
    assert_eq!(owner.seal("group")?, SealOutcome::Sealed);
    assert!(owner.settled()?);
    let observation = f.namespace.inspect(&f.anchor.ids[1])?;
    assert_eq!(observation.record.containment, "group");
    assert_eq!(observation.record.phase, Phase::Settled);
    Ok(())
}

#[test]
fn bootstrap_contested_claim() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32])?;
    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = (0..2)
        .map(|_| {
            let ns = f.namespace.clone();
            let anchor = f.anchor.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                ns.claim(&anchor, &[1; 32])
            })
        })
        .collect();
    // Hold the winning reservation while both attempts finish.
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    f.assert_state("prepared", true)?;
    drop(results);
    f.assert_state("prepared", false)?;
    assert!(f.namespace.claim(&f.anchor, &[1; 32]).is_err());
    Ok(())
}

#[test]
fn bootstrap_capacity_and_debt() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let owner = f.reserve_and_claim()?;
    drop(owner); // witnessed pre-effect state; no future claim of this ID
    let sealed = alternate(&f, 0);
    f.namespace.reserve(&sealed, &[1; 32], &[2; 32])?;
    let mut owner = f.namespace.claim(&sealed, &[1; 32])?;
    assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
    drop(owner); // unknown acquisition, must remain charged
    for i in 1..MAX_RESIDENT {
        f.namespace.reserve(&alternate(&f, i), &[1; 32], &[2; 32])?;
    }
    f.assert_state("never_started", false)?; // reclaimed during admission
    assert!(
        f.namespace
            .reserve(&alternate(&f, MAX_RESIDENT), &[1; 32], &[2; 32])
            .is_err()
    );
    f.namespace.reject_unclaimed(&alternate(&f, 1))?;
    f.namespace
        .reserve(&alternate(&f, MAX_RESIDENT), &[1; 32], &[2; 32])?;
    assert!(
        f.namespace
            .reserve(&alternate(&f, MAX_RESIDENT + 1), &[1; 32], &[2; 32])
            .is_err()
    );
    assert_eq!(
        f.namespace.inspect(&sealed.ids[1])?.record.phase,
        Phase::Sealed
    );
    Ok(())
}

#[test]
fn bootstrap_bounded_records_and_metadata() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    terminal_records(&f, 0..MAX_RECORDS)?;
    assert!(f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32]).is_err());
    let capacity = f.namespace.capacity()?;
    assert_eq!(
        (capacity.records, capacity.tombstones, capacity.resident),
        (MAX_RECORDS, MAX_RECORDS, 0)
    );
    // The requested ID remains discoverable at the cap; no enumeration is
    // necessary for a known recovery anchor.
    let a = alternate(&f, MAX_RECORDS - 1);
    let mut record = f.namespace.inspect(&a.ids[1])?.record;
    assert_eq!(record.anchor, a);
    // Even a valid extra tombstone must not permit unbounded enumeration.
    record.anchor = alternate(&f, MAX_RECORDS);
    let dir = f.namespace.root.join(&record.anchor.ids[1]);
    platform::create_directory(&dir)?;
    open_file(&dir.join("life"), false, true, true)?;
    let mut excess = f.namespace.read_generation(false)?;
    excess.records.push(record);
    assert!(f.namespace.publish_generation(&excess).is_err());
    assert!(f.namespace.capacity().is_err());
    assert_eq!(f.namespace.inspect(&a.ids[1])?.record.anchor, a);
    Ok(())
}

#[test]
fn bootstrap_rejects_incomplete_swapped_and_oversized_records() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32])?;
    let other = alternate(&f, 1);
    f.namespace.reserve(&other, &[1; 32], &[2; 32])?;
    let dir = f.namespace.dir(&f.anchor.ids[1])?;
    let record = f.namespace.root.join("generation");
    let original = fs::read(&record)?;
    let mut swapped = f.namespace.read_generation(false)?;
    swapped.records[0] = swapped.records[1].clone();
    fs::write(&record, serde_json::to_vec(&swapped)?)?;
    assert!(f.namespace.inspect(&f.anchor.ids[1]).is_err());
    assert!(
        f.namespace
            .reserve(&alternate(&f, 2), &[1; 32], &[2; 32])
            .is_err()
    );
    fs::write(&record, vec![b'x'; MAX_RECORD as usize + 1])?;
    assert!(f.namespace.inspect(&f.anchor.ids[1]).is_err());
    fs::write(&record, &original)?;
    open_file(&dir.join("next"), false, true, true)?;
    assert!(f.namespace.inspect(&f.anchor.ids[1]).is_err());
    assert!(
        f.namespace
            .reserve(&alternate(&f, 2), &[1; 32], &[2; 32])
            .is_err()
    );
    fs::remove_file(dir.join("next"))?;
    fs::remove_file(dir.join("life"))?;
    assert!(f.namespace.inspect(&f.anchor.ids[1]).is_err());
    assert!(
        f.namespace
            .reserve(&alternate(&f, 2), &[1; 32], &[2; 32])
            .is_err()
    );
    Ok(())
}

#[test]
fn bootstrap_rejects_insecure_namespace() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let id = "ee".repeat(16);
    let path = f.root.join(&id);
    private_root::create_test_root(&path, false)?;
    assert!(Namespace::open(&path, &id, &"dd".repeat(32)).is_err());
    assert!(!path.join("admission.lock").exists());
    #[cfg(target_os = "linux")]
    {
        let link_id = "ff".repeat(16);
        let link = f.root.join(&link_id);
        std::os::unix::fs::symlink(&f.namespace.root, &link)?;
        assert!(Namespace::open(&link, &link_id, &"dd".repeat(32)).is_err());
        // A symlink in a trusted namespace is not followed either.
        fs::remove_file(f.namespace.root.join("admission.lock"))?;
        std::os::unix::fs::symlink(&path, f.namespace.root.join("admission.lock"))?;
        assert!(f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32]).is_err());
    }
    Ok(())
}

#[test]
fn bootstrap_claim_requires_inherited_launch_proof() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32])?;
    assert!(f.namespace.claim(&f.anchor, &[2; 32]).is_err());
    f.assert_state("reserved", false)?;
    let owner = f.namespace.claim(&f.anchor, &[1; 32])?;
    assert!(f.namespace.claim(&f.anchor, &[1; 32]).is_err());
    drop(owner);
    assert!(f.namespace.claim(&f.anchor, &[1; 32]).is_err());
    Ok(())
}

#[test]
fn bootstrap_byte_limit_below_resident_limit() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    f.namespace
        .reserve_with_byte_limit(&f.anchor, &[1; 32], &[2; 32], 98_304)?;
    let other = alternate(&f, 1);
    assert!(
        f.namespace
            .reserve_with_byte_limit(&other, &[1; 32], &[2; 32], 98_304)
            .is_err()
    );
    assert!(!f.namespace.root.join(&other.ids[1]).exists());
    Ok(())
}

#[test]
fn bootstrap_seal_guard_contention() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let mut owner = f.reserve_and_claim()?;
    let guard = f.hold_admission()?;
    assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Busy);
    assert!(!owner.never_started()?);
    assert!(!owner.retire_credentials()?);

    let inspect = ["inspect".into(), f.anchor.ids[1].clone()];
    // Release the real lock only after this reader observes contention.
    let mut reader = f.namespace.clone();
    reader.release_on_contention = Some(Arc::new(guard));
    let report = management::execute(&reader, &inspect)?;
    assert_eq!(
        report["body"]["ok"]["rows"][0]["incarnation"],
        f.anchor.ids[2]
    );

    let guard = f.namespace.try_guard()?.expect("reader released the guard");
    let refused = management::execute(&f.namespace, &inspect)?;
    assert_eq!(refused["body"]["error"], "busy");
    drop(guard);
    f.assert_state("prepared", true)?;
    // The timed-out inspection can still acquire and release its lock after return.
    // Never use its namespace for an uncontended transition assertion.
    Ok(())
}

#[test]
fn bootstrap_seal_claim_clock() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let mut owner = f.reserve_and_claim()?;
    let at = owner.claim_at().unwrap();
    // A deterministic boundary: first comparison is before expiry; the
    // second occurs with the guard held, after metadata validation.
    let mut calls = 0;
    assert_eq!(
        owner.seal_with_clock(DEFAULT_SCOPE, || {
            calls += 1;
            if calls == 1 {
                at - Duration::from_millis(1)
            } else {
                assert!(f.namespace.try_guard().unwrap().is_none());
                at
            }
        })?,
        SealOutcome::ClaimExpired
    );
    assert_eq!(calls, 2);
    f.assert_state("prepared", true)?;
    assert!(owner.never_started()?);
    f.assert_state("never_started", true)?;
    Ok(())
}

#[test]
fn bootstrap_transition_validation_is_not_contention() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let mut owner = f.reserve_and_claim()?;
    let guard = f.hold_admission()?;
    let mut changed = owner.record.clone();
    changed.anchor.digest = "44".repeat(32);
    let mut state = f.namespace.read_generation(false)?;
    state.records[0] = changed.clone();
    f.namespace.publish_generation(&state)?;
    drop(guard);
    assert_eq!(
        owner.seal(DEFAULT_SCOPE).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        owner.never_started().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        owner.retire_credentials().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(owner.record.phase, Phase::Prepared);
    assert_eq!(f.namespace.inspect(&f.anchor.ids[1])?.record, changed);
    Ok(())
}

#[test]
fn bootstrap_capacity_census_preserves_debt() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let owner = f.reserve_and_claim()?;
    let capacity = f.namespace.capacity()?;
    assert_eq!(
        (
            capacity.records,
            capacity.resident,
            capacity.bytes,
            capacity.locked
        ),
        (1, 1, f.anchor.bytes, 1)
    );
    assert_eq!(capacity.prepared, 1);
    drop(owner);
    let capacity = f.namespace.capacity()?;
    assert_eq!(
        (
            capacity.resident,
            capacity.unlocked_debt,
            capacity.reclaimable_prepared
        ),
        (1, 1, 1)
    );
    // Diagnostics must not mutate the record or credential.
    f.assert_state("prepared", false)?;
    assert!(
        f.namespace
            .dir(&f.anchor.ids[1])?
            .join("credential")
            .exists()
    );
    let a = alternate(&f, 1);
    f.namespace.reserve(&a, &[1; 32], &[2; 32])?;
    f.assert_state("never_started", false)?;
    let mut owner = f.namespace.claim(&a, &[1; 32])?;
    assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
    // This fixture never enters acquisition. Exercise the retained terminal
    // accounting rule while keeping lifetime exclusion, not custody claims.
    assert!(owner.settled()?);
    let capacity = f.namespace.capacity()?;
    assert_eq!(
        (
            capacity.settled,
            capacity.locked,
            capacity.resident,
            capacity.tombstones
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(capacity.bytes, a.bytes);
    drop(owner);
    let capacity = f.namespace.capacity()?;
    assert_eq!(
        (capacity.resident, capacity.bytes, capacity.tombstones),
        (0, 0, 2)
    );
    assert_eq!(capacity.records, 2);
    Ok(())
}

#[test]
fn bootstrap_contested_byte_budget() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = (0..2)
        .map(|i| {
            let ns = f.namespace.clone();
            let a = alternate(&f, i);
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                ns.reserve_with_byte_limit(&a, &[1; 32], &[2; 32], 98_304)
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    let loser = results.iter().find_map(|r| r.as_ref().err()).unwrap();
    assert_eq!(loser.kind(), io::ErrorKind::WouldBlock);
    let capacity = f.namespace.capacity()?;
    assert_eq!(
        (
            capacity.records,
            capacity.resident,
            capacity.bytes,
            capacity.unlocked_debt
        ),
        (1, 1, 65_536, 1)
    );
    // Independently verify capacity refusal, not merely a transient lock loss.
    assert_eq!(
        f.namespace
            .reserve_with_byte_limit(&alternate(&f, 2), &[1; 32], &[2; 32], 98_304)
            .unwrap_err()
            .to_string(),
        "namespace resident or retained-byte limit"
    );
    assert!(!f.namespace.root.join(&alternate(&f, 2).ids[1]).exists());
    Ok(())
}

#[test]
fn bootstrap_failed_publication_retains_charge() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32])?;
    let dir = f.namespace.dir(&f.anchor.ids[1])?;
    let original = fs::read(f.namespace.root.join("generation"))?;
    let mut next = f.namespace.inspect(&f.anchor.ids[1])?.record;
    next.phase = Phase::NeverStarted;
    let staging = f.namespace.root.join("generation.next");
    {
        let _guard = f.namespace.guard()?;
        open_file(&staging, false, true, true)?;
        assert!(f.namespace.update(&next).is_err());
    }
    assert_eq!(fs::read(f.namespace.root.join("generation"))?, original);
    assert_eq!(f.namespace.capacity()?.resident, 1);
    assert!(!staging.exists());
    assert!(dir.join("life").exists());
    Ok(())
}

#[test]
fn artifact_size_matches_installer_bound() -> io::Result<()> {
    isolated_namespace!();
    let fixture = Fixture::new(&"ab".repeat(16), &"cd".repeat(32), 1000)?;
    let path = fixture.root.join("artifact-test");
    fs::write(&path, b"abc")?;
    assert_eq!(artifact(&path)?, format!("{:x}", Sha256::digest(b"abc")));
    fs::write(&path, b"")?;
    let error = artifact(&path).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    File::create(&path)?.set_len(64 * 1024 * 1024 + 1)?;
    let error = artifact(&path).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    Ok(())
}

#[test]
fn bootstrap_typed_refusal_is_pre_reservation_only() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let guard = f.hold_admission()?;
    let e = f
        .namespace
        .reserve(&f.anchor, &[1; 32], &[2; 32])
        .unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&e),
        Some(ReserveRefusal::GuardBusy)
    );
    assert!(!f.namespace.root.join(&f.anchor.ids[1]).exists());
    drop(guard);

    f.namespace
        .reserve_with_byte_limit(&f.anchor, &[1; 32], &[2; 32], 98_304)?;
    let e = f
        .namespace
        .reserve_with_byte_limit(&alternate(&f, 1), &[1; 32], &[2; 32], 98_304)
        .unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&e),
        Some(ReserveRefusal::ResourceLimit)
    );

    let mut different = f.anchor.clone();
    different.ids[2] = "ff".repeat(16);
    let e = f
        .namespace
        .reserve(&different, &[1; 32], &[2; 32])
        .unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&e),
        Some(ReserveRefusal::GenerationRetired)
    );
    let duplicate = f
        .namespace
        .reserve(&f.anchor, &[1; 32], &[2; 32])
        .unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&duplicate),
        Some(ReserveRefusal::IdentityExists)
    );

    let dir = f.namespace.dir(&f.anchor.ids[1])?;
    let original = f.namespace.inspect(&f.anchor.ids[1])?.record;
    open_file(&dir.join("next"), false, true, true)?;
    let e = f
        .namespace
        .reserve(&alternate(&f, 2), &[1; 32], &[2; 32])
        .unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&e),
        Some(ReserveRefusal::MetadataUnverifiable)
    );
    assert!(!f.namespace.root.join(&alternate(&f, 2).ids[1]).exists());

    // A real failed publication after reservation is not a pre-effect
    // rejection. Preserve the pending record and its conservative debt.
    let pending = f.namespace.update(&original).unwrap_err();
    assert_eq!(ReserveRefusal::from_error(&pending), None);
    assert!(f.namespace.inspect(&f.anchor.ids[1]).is_err());
    assert!(dir.join("next").exists());
    Ok(())
}

fn terminal_record(f: &Fixture, i: usize) -> io::Result<Anchor> {
    terminal_records(f, i..i + 1)?;
    Ok(alternate(f, i))
}
fn terminal_records(f: &Fixture, range: std::ops::Range<usize>) -> io::Result<()> {
    let mut state = f.namespace.read_generation(false)?;
    for i in range {
        let anchor = alternate(f, i);
        let dir = f.namespace.root.join(&anchor.ids[1]);
        platform::create_directory(&dir)?;
        open_file(&dir.join("life"), false, true, true)?;
        state.records.push(Record {
            schema: RECORD_SCHEMA,
            profile: "local_vm_independent".into(),
            containment: DEFAULT_SCOPE.into(),
            anchor: anchor.clone(),
            phase: Phase::NeverStarted,
            owner: None,
            launch_commitment: local::digest(&[1; 32]),
            credential_digest: local::digest(&[2; 32]),
            endpoint: None,
        });
    }
    f.namespace.publish_generation(&state)
}

#[test]
#[ignore = "full catalog publication and recovery qualification"]
fn catalog_publication_at_capacity() -> io::Result<()> {
    use std::time::Instant;
    isolated_namespace!();
    for count in [64, 128, MAX_RECORDS] {
        let f = fixture()?;
        terminal_records(&f, 0..count - 1)?;
        let ns = &f.namespace;
        let launch = local::random()?;
        let mut mark = Instant::now();
        let mut elapsed = || {
            let now = Instant::now();
            let us = (now - mark).as_micros();
            mark = now;
            us
        };
        ns.reserve(&f.anchor, &launch, &[2; 32])?;
        let reserve = elapsed();
        let mut owner = ns.claim(&f.anchor, &launch)?;
        let claim = elapsed();
        let guard = ns.guard()?;
        let acquire = elapsed();
        assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Busy);
        drop(guard);
        let contend = elapsed();
        assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
        let seal = elapsed();
        assert!(owner.settled()?);
        let settle = elapsed();
        assert!(ns.inspect(&f.anchor.ids[1])?.lifetime_locked);
        let inspect = elapsed();
        assert!(owner.retire_credentials()?);
        let retire = elapsed();
        drop(owner);
        let unlock = elapsed();
        let census = ns.capacity()?;
        let scan = elapsed();
        assert_eq!(
            (census.records, census.tombstones, census.resident),
            (count, count, 0)
        );
        println!(
            "catalog_us n={count} reserve={reserve} claim={claim} acquire={acquire} contend={contend} seal={seal} settle={settle} inspect={inspect} retire={retire} unlock={unlock} census={scan}"
        );
    }
    Ok(())
}

#[test]
fn bootstrap_retirement_fences_full_generation() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let old = terminal_record(&f, 0)?;
    terminal_records(&f, 1..MAX_RECORDS)?;
    let capacity = f.namespace.capacity()?;
    assert_eq!(
        (
            capacity.records,
            capacity.tombstones,
            capacity.resident,
            capacity.bytes
        ),
        (MAX_RECORDS, MAX_RECORDS, 0, 0)
    );
    let denied = f
        .namespace
        .reserve(&f.anchor, &[1; 32], &[2; 32])
        .unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&denied),
        Some(ReserveRefusal::RecordLimit)
    );
    let snapshot = management::execute(&f.namespace, &["list".into()])?;
    let rows = snapshot["body"]["ok"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), MAX_RECORDS);
    assert!(
        rows.windows(2)
            .all(|r| r[0]["session"].as_str() < r[1]["session"].as_str())
    );
    assert_eq!(capacity, f.namespace.capacity()?);
    let previous = f.anchor.ids[2].clone();
    let current = f.namespace.retire(&previous)?;
    assert_eq!(current, next_generation(&previous)?);
    assert_eq!(f.namespace.generation()?, current);
    assert_eq!(f.namespace.capacity()?, Capacity::default());
    assert_eq!(fs::read_dir(&f.namespace.root)?.count(), 2);
    for stale in [&old, &f.anchor] {
        let refused = f.namespace.reserve(stale, &[1; 32], &[2; 32]).unwrap_err();
        assert_eq!(
            ReserveRefusal::from_error(&refused),
            Some(ReserveRefusal::GenerationRetired)
        );
        assert!(f.namespace.claim(stale, &[1; 32]).is_err());
        assert!(
            f.namespace
                .observe(&stale.ids[1], true, Some(&stale.ids[2]))
                .is_err()
        );
        assert!(!f.namespace.root.join(&stale.ids[1]).exists());
    }
    // Reuse the session ID and operation under a genuinely new full identity.
    let mut fresh = old.clone();
    fresh.ids[2] = current.clone();
    f.namespace.reserve(&fresh, &[1; 32], &[2; 32])?;
    assert!(f.namespace.claim(&old, &[1; 32]).is_err());
    assert_eq!(f.namespace.inspect(&fresh.ids[1])?.record.anchor, fresh);
    let busy = f.namespace.retire(&current).unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&busy),
        Some(ReserveRefusal::NotQuiescent)
    );
    f.namespace.reject_unclaimed(&fresh)?;
    let third = f.namespace.retire(&current)?;
    assert_eq!(third, next_generation(&current)?);
    assert_eq!(f.namespace.capacity()?, Capacity::default());
    assert!(f.namespace.reserve(&old, &[1; 32], &[2; 32]).is_err());
    assert!(f.namespace.reserve(&fresh, &[1; 32], &[2; 32]).is_err());
    Ok(())
}

#[test]
fn bootstrap_retirement_preserves_debt_and_build_boundary() -> io::Result<()> {
    isolated_namespace!();
    let mut f = fixture()?;
    f.anchor.bytes = 0;
    let epoch = &f.anchor.ids[2];
    f.namespace.reserve(&f.anchor, &[1; 32], &[2; 32])?;
    let debt = f.namespace.retire(epoch).unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&debt),
        Some(ReserveRefusal::NotQuiescent)
    );
    let mut owner = f.namespace.claim(&f.anchor, &[1; 32])?;
    assert!(f.namespace.retire(epoch).is_err());
    assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
    drop(owner);
    assert!(f.namespace.retire(epoch).is_err());
    let debt = f.namespace.capacity()?;
    assert_eq!((debt.unlocked_debt, debt.bytes, debt.resident), (1, 0, 1));
    let old = Namespace::open(&f.namespace.root, &f.namespace.id, &"ee".repeat(32))?;
    assert_eq!(
        ReserveRefusal::from_error(&old.generation().unwrap_err()),
        Some(ReserveRefusal::BuildMismatch)
    );
    assert!(old.retire(epoch).is_err());
    assert_eq!(&f.namespace.generation()?, epoch);
    let f = fixture()?;
    let epoch = &f.anchor.ids[2];
    let mut owner = f.reserve_and_claim()?;
    assert!(owner.never_started()?);
    // A terminal publication is not proof that the owner released its life lock.
    assert!(f.namespace.retire(epoch).is_err());
    drop(owner);
    let a = terminal_record(&f, 1)?;
    let dir = f.namespace.dir(&a.ids[1])?;
    open_file(&dir.join("next"), false, true, true)?;
    assert!(f.namespace.retire(epoch).is_err());
    assert!(dir.join("next").exists());
    assert_eq!(&f.namespace.generation()?, epoch);
    Ok(())
}

#[test]
fn bootstrap_retirement_resumes_exact_inventory() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let old = terminal_record(&f, 0)?;
    let a = terminal_record(&f, 1)?;
    let previous = &f.anchor.ids[2];
    let next;
    {
        let _guard = f.namespace.guard()?;
        // Crash before fence publication: the old records remain authoritative.
        let mut pending = open_file(&f.namespace.root.join("generation.next"), false, true, true)?;
        pending.write_all(b"interrupted")?;
        drop(pending);
        let state = f.namespace.generation_state(false)?;
        assert_eq!(&state.incarnation, previous);
        assert!(f.namespace.root.join(&old.ids[1]).exists());
        next = f.namespace.begin_retirement(&state)?;
        // Crash after publishing the fence, during exact inventory deletion.
        let dir = f.namespace.dir(&old.ids[1])?;
        fs::remove_file(dir.join("life"))?;
        fs::remove_dir(&dir)?;
        let dir = f.namespace.dir(&a.ids[1])?;
        fs::remove_file(dir.join("life"))?;
        let mut pending = open_file(&f.namespace.root.join("generation.next"), false, true, true)?;
        pending.write_all(b"interrupted final publication")?;
    }
    assert!(f.namespace.generation().is_err());
    let stale = f.namespace.reserve(&old, &[1; 32], &[2; 32]).unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&stale),
        Some(ReserveRefusal::GenerationRetired)
    );
    let mut unissued = old.clone();
    unissued.ids[2] = next.incarnation.clone();
    let blocked = f
        .namespace
        .reserve(&unissued, &[1; 32], &[2; 32])
        .unwrap_err();
    assert_eq!(
        ReserveRefusal::from_error(&blocked),
        Some(ReserveRefusal::GenerationRetiring)
    );
    // Unexpected metadata is never covered by the published inventory.
    let extra = f.namespace.root.join("unexpected");
    open_file(&extra, false, true, true)?;
    assert!(f.namespace.retire(previous).is_err());
    assert!(extra.exists());
    fs::remove_file(extra)?;
    let current = f.namespace.retire(previous)?;
    assert_eq!(current, next.incarnation);
    assert_eq!(f.namespace.capacity()?, Capacity::default());
    assert_eq!(f.namespace.generation()?, current);
    assert_eq!(fs::read_dir(&f.namespace.root)?.count(), 2);
    assert!(f.namespace.retire(previous).is_err());
    assert_eq!(f.namespace.generation()?, current);
    Ok(())
}

#[test]
fn bootstrap_retirement_serializes_last_slot() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    terminal_records(&f, 0..(MAX_RECORDS - 1))?;
    let barrier = Arc::new(Barrier::new(2));
    let reserve_ns = f.namespace.clone();
    let anchor = f.anchor.clone();
    let wait = barrier.clone();
    let reserve = std::thread::spawn(move || {
        wait.wait();
        reserve_ns.reserve(&anchor, &[1; 32], &[2; 32])
    });
    barrier.wait();
    let retirement = f.namespace.retire(&f.anchor.ids[2]);
    let admission = reserve.join().unwrap();
    assert_ne!(retirement.is_ok(), admission.is_ok());
    if retirement.is_ok() {
        assert_eq!(f.namespace.capacity()?, Capacity::default());
        assert!(!f.namespace.root.join(&f.anchor.ids[1]).exists());
    } else {
        let c = f.namespace.capacity()?;
        assert_eq!(
            (c.records, c.resident, c.bytes),
            (MAX_RECORDS, 1, f.anchor.bytes)
        );
        f.namespace.reject_unclaimed(&f.anchor)?;
        f.namespace.retire(&f.anchor.ids[2])?;
        assert_eq!(f.namespace.capacity()?, Capacity::default());
    }
    Ok(())
}

#[test]
fn foundation_turnover_two_rotations_with_live_reservation() -> io::Result<()> {
    isolated_namespace!();
    let mut f = fixture()?;
    f.anchor.bytes = 0;
    let original = f.anchor.clone();
    let mut owner = f.reserve_and_claim()?;
    for wave in 0..2 {
        let old = terminal_record(&f, 0)?;
        terminal_records(&f, 1..MAX_RECORDS - 1)?;
        let state = {
            let _guard = f.namespace.guard()?;
            let state = f.namespace.generation_state(false)?;
            let census = f.namespace.census(None, true, &state)?;
            assert_eq!(
                (census.records, census.locked, census.tombstones),
                (256, 1, 255)
            );
            f.namespace.publish_inventory(&state, census, true)?
        };
        assert!(serde_json::to_vec(&state)?.len() <= MAX_GENERATION as usize);
        assert_eq!(
            f.namespace.inspect(&original.ids[1])?.record.anchor,
            original
        );
        if wave == 0 {
            assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
        }
        // Interrupt deletion after the life file. A second planner resumes
        // only this inventory. The owner can still publish while pending.
        fs::remove_file(f.namespace.dir(&old.ids[1])?.join("life"))?;
        f.anchor.ids[2] = f.namespace.generation()?;
        assert_eq!(f.anchor.ids[2], next_generation(&old.ids[2])?);
        let c = f.namespace.capacity()?;
        assert_eq!(
            (c.records, c.locked, c.resident, c.bytes),
            (1, 1, 1, original.bytes)
        );
        assert!(f.namespace.reserve(&old, &[1; 32], &[2; 32]).is_err());
        assert!(f.namespace.claim(&old, &[1; 32]).is_err());
    }
    assert!(owner.settled()?);
    drop(owner);
    let mut current = original.clone();
    current.ids[2] = f.anchor.ids[2].clone();
    let next = f.namespace.retire(&current.ids[2])?;
    current.ids[2] = next;
    f.namespace.reserve(&current, &[1; 32], &[2; 32])?;
    assert!(f.namespace.claim(&original, &[1; 32]).is_err());
    assert_eq!(f.namespace.inspect(&current.ids[1])?.record.anchor, current);
    Ok(())
}

#[test]
fn foundation_turnover_rejects_missing_or_changed_survivor() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let owner = f.reserve_and_claim()?;
    terminal_record(&f, 0)?;
    let state = {
        let _guard = f.namespace.guard()?;
        let state = f.namespace.generation_state(false)?;
        let census = f.namespace.census(None, true, &state)?;
        f.namespace.publish_inventory(&state, census, true)?
    };
    let mut duplicate = state.clone();
    duplicate
        .retiring
        .as_mut()
        .unwrap()
        .push(state.survivors[0].clone());
    assert!(duplicate.validate().is_err());
    assert!(next_generation(&"ff".repeat(16)).is_err());
    drop(owner);
    let dir = f.namespace.dir(&f.anchor.ids[1])?;
    let mut state = f.namespace.read_generation(false)?;
    state
        .records
        .iter_mut()
        .find(|r| r.anchor == f.anchor)
        .unwrap()
        .anchor
        .operation = "ff".repeat(16);
    fs::write(
        f.namespace.root.join("generation"),
        serde_json::to_vec(&state)?,
    )?;
    assert!(f.namespace.generation().is_err());
    fs::remove_file(dir.join("life"))?;
    assert!(f.namespace.generation().is_err());
    Ok(())
}

// Armed only in the one libtest subprocess doing maintenance. Exit the
// process while it owns the structural guard, bypassing all Rust drops.
static INTERRUPTION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
pub(super) fn interrupt(point: &str) {
    if INTERRUPTION.get().is_some_and(|p| p == point) {
        std::process::exit(86);
    }
}

#[test]
fn foundation_turnover_process_interruption() -> io::Result<()> {
    const POINT: &str = "SUB_TEST_TURNOVER_POINT";
    const DIR: &str = "SUB_TEST_TURNOVER_DIR";
    if let Ok(point) = std::env::var(POINT) {
        let path = PathBuf::from(std::env::var_os(DIR).unwrap());
        let ns = Namespace::open(&path, &"aa".repeat(16), &"dd".repeat(32))?;
        INTERRUPTION.set(point).unwrap();
        ns.generation()?;
        panic!("maintenance returned before interruption");
    }
    isolated_namespace!();
    let f = fixture()?;
    let mut owner = f.reserve_and_claim()?;
    assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
    terminal_records(&f, 0..MAX_RECORDS - 1)?;
    let thread = std::thread::current();
    let name = thread.name().unwrap();
    for point in [
        "stage fence",
        "publish fence",
        "life",
        "directory",
        "stage clear",
        "publish clear",
    ] {
        let output = child::run(
            std::process::Command::new(std::env::current_exe()?)
                .args(["--include-ignored", "--nocapture", "--exact", name])
                .env(POINT, point)
                .env(DIR, &f.namespace.root)
                .stdin(std::process::Stdio::null()),
            Duration::from_secs(30),
        )?;
        assert_eq!(
            output.status.code(),
            Some(86),
            "{point}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let pending = f.namespace.root.join("generation.next");
        let staged = pending
            .try_exists()?
            .then(|| fs::read(&pending))
            .transpose()?;
        let inventory =
            management::execute(&f.namespace, &["inspect".into(), f.anchor.ids[1].clone()])?;
        assert_eq!(
            inventory["body"]["ok"]["rows"][0]["incarnation"],
            f.anchor.ids[2]
        );
        f.assert_state("sealed", true)?;
        match staged {
            Some(bytes) => assert_eq!(fs::read(&pending)?, bytes),
            None => assert!(!pending.try_exists()?),
        }
        assert!(f.namespace.reserve(&f.anchor, &[0; 32], &[1; 32]).is_err());
    }
    assert_eq!(
        f.namespace.generation()?,
        next_generation(&f.anchor.ids[2])?
    );
    let c = f.namespace.capacity()?;
    assert_eq!(
        (c.records, c.resident, c.locked, c.bytes),
        (1, 1, 1, f.anchor.bytes)
    );
    assert!(owner.settled()?);
    Ok(())
}

#[test]
fn operator_recovery_fences_claim_and_resumes_only_published_maintenance() -> io::Result<()> {
    if let Some(path) = std::env::var_os("SUB_TEST_INTERRUPTED_AUDIT") {
        let root = PathBuf::from(path);
        let ns = Namespace::open(
            &root.join("aa".repeat(16)),
            &"aa".repeat(16),
            &"dd".repeat(32),
        )?;
        let args = stop_args(&root, &std::env::var("SUB_TEST_AUDIT_INC").unwrap());
        INTERRUPTION.set("audit receipt".into()).unwrap();
        panic!(
            "operator returned before interruption: {:?}",
            management::execute(&ns, &args)
        );
    }
    isolated_namespace!();
    let mut f = fixture()?;
    f.anchor.bytes = 0;
    let ns = &f.namespace;
    let audit = f.root.join("audit");
    platform::create_directory(&audit)?;
    ns.reserve(&f.anchor, &[1; 32], &[2; 32])?;
    let args = [
        "reclaim".into(),
        f.anchor.ids[1].clone(),
        f.anchor.ids[2].clone(),
        audit.to_str().unwrap().into(),
        "ef".repeat(16),
        "lost database".into(),
    ];
    let before = ns.capacity()?;
    assert_eq!((before.bytes, before.resident), (0, 1));
    // Unavailable, locked and corrupt stores all fail before a reservation
    // can be fenced. Use the same private-file and lock primitives as the CLI.
    let mut missing = args.clone();
    missing[3] = f.missing_executable().to_string_lossy().into_owned();
    assert!(management::execute(ns, &missing)?["body"]["ok"].is_null());
    let guard = open_file(&audit.join("audit.lock"), true, false, true)?;
    assert!(lock(&guard)?);
    assert_eq!(management::execute(ns, &args)?["body"]["error"], "busy");
    drop(guard);
    let corrupt = audit.join("ee".repeat(16));
    open_file(&corrupt, false, true, true)?.write_all(b"{")?;
    assert!(management::execute(ns, &args)?["body"]["ok"].is_null());
    fs::remove_file(corrupt)?;
    assert_eq!(ns.capacity()?, before);
    let receipt = management::execute(ns, &args)?;
    assert_eq!(receipt["body"]["ok"]["disposition"], "never_started");
    assert!(ns.claim(&f.anchor, &[1; 32]).is_err());
    let pending = audit.join("pending");
    open_file(&pending, false, true, true)?.write_all(b"{")?;
    assert_eq!(management::execute(ns, &args)?, receipt);
    assert!(!pending.exists());
    let after = ns.capacity()?;
    assert_eq!((after.resident, after.records), (0, 1));
    let generation = {
        let _guard = ns.guard()?;
        let old = ns.generation_state(false)?;
        ns.publish_inventory(&old, after, true)?
    };
    assert!(ns.retire(&generation.incarnation).is_err());
    let report = management::execute(ns, &["resume".into(), generation.incarnation.clone()])?;
    assert_eq!(report["body"]["ok"]["generation"], generation.incarnation);
    assert_eq!(ns.capacity()?, Capacity::default());
    Ok(())
}

fn stop_args(root: &Path, inc: &str) -> [String; 6] {
    [
        "reclaim".into(),
        "bb".repeat(16),
        inc.into(),
        root.join("audit").to_str().unwrap().into(),
        "ec".repeat(16),
        "lost owner record".into(),
    ]
}
impl Fixture {
    #[cfg(feature = "managed")]
    pub(crate) fn interrupt_live_stop(&self) -> io::Result<()> {
        let audit = self.root.join("audit");
        platform::create_directory(&audit)?;
        let args = stop_args(&self.root, &self.anchor.ids[2]);
        let output = child::run(
            std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", "bootstrap::tests::operator_recovery_fences_claim_and_resumes_only_published_maintenance"])
                .env("SUB_TEST_INTERRUPTED_AUDIT", &self.root)
                .env("SUB_TEST_AUDIT_INC", &self.anchor.ids[2])
                .stdin(std::process::Stdio::null()),
            Duration::from_secs(12),
        )?;
        assert_eq!(output.status.code(), Some(86), "{output:?}");
        let journal: serde_json::Value = serde_json::from_slice(&fs::read(audit.join("journal"))?)?;
        let intent = &journal["entries"][0];
        assert_eq!(intent["operation"], args[4]);
        assert_eq!(intent["observed"], "sealed");
        assert!(intent["outcome"].is_null());
        let before = self.namespace.capacity()?;
        assert_eq!((before.resident, before.records, before.settled), (1, 1, 1));
        let mut changed = args.clone();
        changed[5] = "different request".into();
        assert_eq!(
            management::execute(&self.namespace, &changed)?["body"]["error"],
            "conflict"
        );
        let receipt = management::execute(&self.namespace, &args)?;
        assert_eq!(receipt["body"]["ok"]["resident_held"], true);
        assert_eq!(receipt["body"]["ok"]["disposition"], "settled");
        assert_eq!(self.namespace.capacity()?, before);
        Ok(())
    }

    #[cfg(feature = "managed")]
    pub(crate) fn assert_vacant_record(&self) -> io::Result<()> {
        let c = self.namespace.capacity()?;
        assert_eq!((c.resident, c.records, c.tombstones), (0, 1, 1));
        Ok(())
    }
}

#[test]
fn terminal_inspection_authorizes_the_original_record() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let mut owner = f.reserve_and_claim()?;
    let inspect = |principal: &str| {
        inspect_terminal(
            &f.namespace.root,
            &f.anchor.artifact,
            &f.anchor.ids[0],
            &f.anchor.ids[1],
            principal,
        )
    };
    assert!(inspect("local")?.is_none());
    assert_eq!(
        inspect("other").unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(owner.seal(DEFAULT_SCOPE)?, SealOutcome::Sealed);
    assert!(owner.settled()?);
    assert!(inspect("local")?.is_none());
    drop(owner);
    let proof = inspect("local")?.expect("original unlocked terminal record");
    assert_eq!(proof["record"]["phase"], "settled");
    assert_eq!(proof["record"]["locked"], false);
    assert_eq!(proof["record"]["incarnation"], f.anchor.ids[2]);
    assert_eq!(proof["anchor"]["operation"], f.anchor.operation);
    assert_eq!(
        inspect("other").unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    Ok(())
}

#[test]
fn unlocked_prepared_is_not_terminal_inspection_evidence() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    drop(f.reserve_and_claim()?);
    assert!(
        inspect_terminal(
            &f.namespace.root,
            &f.anchor.artifact,
            &f.anchor.ids[0],
            &f.anchor.ids[1],
            "local"
        )?
        .is_none()
    );
    Ok(())
}

#[test]
fn terminal_inspection_keeps_never_started_distinct_from_absence() -> io::Result<()> {
    isolated_namespace!();
    let f = fixture()?;
    let launch = local::random()?;
    f.namespace.reserve(&f.anchor, &launch, &[2; 32])?;
    let mut owner = f.namespace.claim(&f.anchor, &launch)?;
    assert!(owner.never_started()?);
    drop(owner);
    assert!(f.namespace.claim(&f.anchor, &launch).is_err());
    assert!(f.namespace.reserve(&f.anchor, &launch, &[2; 32]).is_err());
    let proof = inspect_terminal(
        &f.namespace.root,
        &f.anchor.artifact,
        &f.anchor.ids[0],
        &f.anchor.ids[1],
        "local",
    )?
    .expect("retained original record");
    assert_eq!(proof["record"]["phase"], "never_started");
    assert_eq!(proof["record"]["locked"], false);
    assert_eq!(proof["anchor"]["operation"], f.anchor.operation);
    assert!(
        inspect_terminal(
            &f.namespace.root,
            &"ee".repeat(32),
            &f.anchor.ids[0],
            &f.anchor.ids[1],
            "local"
        )
        .is_err()
    );
    Ok(())
}
