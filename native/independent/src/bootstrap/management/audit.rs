//! Operator-only recovery. An intent outlives the requesting VM. A terminal
//! receipt describes the observation at that instant, not a reusable quota.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

const SLOTS: usize = 1024;
const WINDOW: u64 = 86400;
const LIMIT: u64 = 4096;

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Target {
    operator: String,
    action: String,
    ids: [String; 3],
    artifact: String,
    reason: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    operation: String,
    target: Target,
    observed: String,
    outcome: Option<Value>,
    time: u64,
}
fn now() -> io::Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_secs())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Journal {
    schema: u32,
    entries: Vec<Entry>,
}
const BOUND: u64 = SLOTS as u64 * (LIMIT + 1) + 64;
// The store has one exclusive writer across all namespaces and helpers.
// Each final name is either the last synced intent or its complete receipt.
struct Store<'a> {
    root: &'a Path,
    _guard: File,
    journal: Journal,
}
impl<'a> Store<'a> {
    fn open(root: &'a Path) -> io::Result<Self> {
        platform::check_namespace(root)?;
        let guard = open_file(&root.join("audit.lock"), true, false, true)?;
        if !lock(&guard)? {
            return Err(busy("audit in use"));
        }
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            match entry.file_name().to_str() {
                Some("audit.lock" | "journal") => {}
                Some("pending") => {
                    drop(open_file(&entry.path(), false, false, false)?);
                    fs::remove_file(entry.path())?;
                }
                _ => return Err(invalid("unexpected audit entry")),
            }
        }
        let mut journal = match load::<Journal>(&root.join("journal"), BOUND) {
            Ok(j) => j,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Journal {
                schema: 1,
                entries: Vec::new(),
            },
            Err(e) => return Err(e),
        };
        if journal.schema != 1 || journal.entries.len() > SLOTS {
            return Err(invalid("audit store bound"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for entry in &journal.entries {
            if !fixed_hex(&entry.operation, 16)
                || !seen.insert(&entry.operation)
                || serde_json::to_vec(entry)?.len() as u64 > LIMIT
                || !entry.target.ids.iter().all(|id| fixed_hex(id, 16))
                || !fixed_hex(&entry.target.artifact, 32)
                || entry.outcome.as_ref().is_some_and(|v| {
                    !matches!(
                        v["disposition"].as_str(),
                        Some("settled" | "never_started" | "refused" | "retired")
                    )
                })
            {
                return Err(invalid("audit identity"));
            }
        }
        let now = now()?;
        journal
            .entries
            .retain(|e| e.outcome.is_none() || now.saturating_sub(e.time) <= WINDOW);
        Ok(Self {
            root,
            _guard: guard,
            journal,
        })
    }
    fn load(&self, op: &str) -> io::Result<Option<Entry>> {
        let found = self.journal.entries.iter().find(|e| e.operation == op);
        if found.is_none() && self.journal.entries.len() >= SLOTS {
            return Err(invalid("audit full"));
        }
        Ok(found.cloned())
    }
    fn publish(&mut self, entry: &Entry) -> io::Result<()> {
        if serde_json::to_vec(entry)?.len() as u64 > LIMIT {
            return Err(invalid("audit limit"));
        }
        self.journal
            .entries
            .retain(|e| e.operation != entry.operation);
        self.journal.entries.push(entry.clone());
        replace(
            self.root,
            "journal",
            "pending",
            &serde_json::to_vec(&self.journal)?,
            BOUND,
            false,
        )
    }
}

fn observed(ns: &Namespace, entry: &mut Entry, store: &mut Store<'_>) -> io::Result<Value> {
    let [_, sid, inc] = &entry.target.ids;
    let (endpoint, authority) = {
        let _guard = ns.guard()?;
        let (dir, mut record) = ns.existing(sid, Some(inc))?;
        let life = open_file(&dir.join("life"), false, false, true)?;
        let vacant = lock(&life)?;
        entry.observed = phase(record.phase).into();
        store.publish(entry)?;
        if vacant && matches!(record.phase, Phase::Reserved | Phase::Prepared) {
            // Same guard and life lock as claim. No root can precede a seal.
            record.phase = Phase::NeverStarted;
            ns.update(&record)?;
            platform::retire_stale_endpoint(&dir)?;
            remove_credential(&dir, &record)?;
        }
        if matches!(record.phase, Phase::NeverStarted | Phase::Settled) {
            return disposition(&record, !vacant);
        }
        if vacant {
            return Err(invalid("unproven sealed custody"));
        }
        let key = credential(&dir, &record)?;
        (
            record.endpoint.ok_or_else(|| invalid("missing endpoint"))?,
            local::Authority::new(record.anchor, key),
        )
    };
    // No namespace lock while the owner authenticates, stops and settles.
    // A lost reply is resolved exclusively by the durable native phase.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(25),
            local::stop_owner(&endpoint, authority),
        )
        .await?
    });
    let _guard = ns.guard()?;
    let (dir, record) = ns.existing(sid, Some(inc))?;
    let life = open_file(&dir.join("life"), false, false, true)?;
    let held = !lock(&life)?;
    if !matches!(record.phase, Phase::NeverStarted | Phase::Settled) {
        result?;
    }
    disposition(&record, held)
}

fn disposition(record: &Record, held: bool) -> io::Result<Value> {
    if !matches!(record.phase, Phase::NeverStarted | Phase::Settled) {
        return Err(invalid("settlement unresolved"));
    }
    Ok(
        json!({"disposition":phase(record.phase),"resident_held":held,"record_held":true,"observed_at":now()?}),
    )
}

pub(super) fn reclaim(
    ns: &Namespace,
    sid: &str,
    inc: &str,
    root: &Path,
    op: &str,
    reason: &str,
) -> io::Result<Value> {
    if ![sid, inc, op].iter().all(|s| fixed_hex(s, 16))
        || reason.is_empty()
        || reason.len() > 256
        || !root.is_absolute()
        || root.starts_with(&ns.root)
        || ns.root.starts_with(root)
    {
        return Err(invalid("invalid operator request"));
    }
    let target = Target {
        operator: platform::principal()?,
        action: "reclaim".into(),
        ids: [ns.id.clone(), sid.into(), inc.into()],
        artifact: ns.artifact.clone(),
        reason: reason.into(),
    };
    let mut store = Store::open(root)?;
    let mut entry = match store.load(op)? {
        Some(e) if e.target != target => return Err(io::ErrorKind::AlreadyExists.into()),
        Some(e) => e,
        None => Entry {
            operation: op.into(),
            target,
            observed: "unverified".into(),
            time: now()?,
            outcome: None,
        },
    };
    if let Some(value) = entry.outcome {
        return Ok(value);
    }
    let result = observed(ns, &mut entry, &mut store);
    #[cfg(test)]
    if result.is_ok() {
        crate::bootstrap::tests::interrupt("audit receipt");
    }
    entry.time = now()?;
    match result {
        Ok(mut value) => {
            value["session_id"] = json!(sid);
            value["generation"] = json!(inc);
            value["operation_id"] = json!(op);
            value["observed_at"] = json!(value["observed_at"].to_string());
            entry.outcome = Some(value);
        }
        Err(e) if entry.observed == "unverified" && e.kind() != io::ErrorKind::WouldBlock => {
            entry.outcome = Some(json!({"disposition":"refused","observed_at":entry.time}));
        }
        Err(e) => return Err(e),
    }
    store.publish(&entry)?;
    entry.outcome.ok_or_else(|| invalid("missing outcome"))
}

// Use the same bounded operator journal for the generation fence. The native
// guard, never a successor observed after an interruption, authorizes deletion.
pub(in crate::bootstrap) fn retire(
    ns: &Namespace,
    inc: &str,
    root: &Path,
    op: &str,
) -> io::Result<Value> {
    if !fixed_hex(inc, 16)
        || !fixed_hex(op, 16)
        || !root.is_absolute()
        || root.starts_with(&ns.root)
        || ns.root.starts_with(root)
    {
        return Err(invalid("invalid retirement"));
    }
    let target = Target {
        operator: platform::principal()?,
        action: "retire".into(),
        ids: [ns.id.clone(), ns.id.clone(), inc.into()],
        artifact: ns.artifact.clone(),
        reason: "retire".into(),
    };
    let mut store = Store::open(root)?;
    let mut entry = match store.load(op)? {
        Some(e) if e.target != target => return Err(io::ErrorKind::AlreadyExists.into()),
        Some(e) => e,
        None => Entry {
            operation: op.into(),
            target,
            observed: "requested".into(),
            time: now()?,
            outcome: None,
        },
    };
    if let Some(receipt) = entry.outcome {
        return Ok(receipt);
    }
    store.publish(&entry)?;
    let successor = ns.retire(inc)?;
    let receipt =
        json!({"disposition":"retired","operation_id":op,"retired":inc,"incarnation":successor});
    entry.time = now()?;
    entry.outcome = Some(receipt.clone());
    store.publish(&entry)?;
    Ok(receipt)
}
