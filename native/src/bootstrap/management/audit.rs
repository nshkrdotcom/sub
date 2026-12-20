//! Operator-only recovery. An intent outlives the requesting VM. A terminal
//! receipt describes the observation at that instant, not a reusable quota.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

const SLOTS: usize = 1024;
const WINDOW: u64 = 86400;
const LIMIT: u64 = 4096;

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Target {
    operator: String,
    ids: [String; 3],
    artifact: String,
    reason: String,
}
#[derive(Serialize, Deserialize)]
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

// The store has one exclusive writer across all namespaces and helpers.
// Each final name is either the last synced intent or its complete receipt.
struct Store<'a> {
    root: &'a Path,
    _guard: File,
}
impl<'a> Store<'a> {
    fn open(root: &'a Path) -> io::Result<Self> {
        platform::check_namespace(root)?;
        let guard = open_file(&root.join("audit.lock"), true, false, true)?;
        if !lock(&guard)? {
            return Err(busy("audit in use"));
        }
        Ok(Self {
            root,
            _guard: guard,
        })
    }
    fn load(&self, op: &str) -> io::Result<Option<Entry>> {
        let mut count = 0;
        let mut keep = 0;
        let mut found = None;
        let time = now()?;
        for item in fs::read_dir(self.root)? {
            let item = item?;
            let file = item.file_name();
            let id = file
                .to_str()
                .ok_or_else(|| invalid("invalid audit entry"))?;
            if id == "audit.lock" {
                continue;
            }
            if id == "pending" {
                // An uncommitted write cannot authorize a mutation. An interrupted
                // outcome always leaves the committed intent under the operation ID.
                drop(open_file(&item.path(), false, false, false)?);
                fs::remove_file(item.path())?;
                continue;
            }
            count += 1;
            if count > SLOTS || !fixed_hex(id, 16) {
                return Err(invalid("audit store bound"));
            }
            let file = open_file(&item.path(), false, false, false)?;
            let mut bytes = Vec::new();
            file.take(LIMIT + 1).read_to_end(&mut bytes)?;
            if bytes.len() as u64 > LIMIT {
                return Err(invalid("audit entry too large"));
            }
            let entry: Entry = serde_json::from_slice(&bytes)?;
            if entry.operation != id
                || !entry.target.ids.iter().all(|v| fixed_hex(v, 16))
                || !fixed_hex(&entry.target.artifact, 32)
                || entry.outcome.as_ref().is_some_and(|v| {
                    !matches!(
                        v["disposition"].as_str(),
                        Some("settled" | "never_started" | "refused")
                    )
                })
            {
                return Err(invalid("audit identity"));
            }
            if entry.outcome.is_some() && time.saturating_sub(entry.time) > WINDOW {
                fs::remove_file(item.path())?;
                continue;
            }
            keep += 1;
            if id == op {
                found = Some(entry);
            }
        }
        if keep >= SLOTS && found.is_none() {
            return Err(invalid("audit full"));
        }
        Ok(found)
    }
    fn publish(&self, entry: &Entry) -> io::Result<()> {
        let bytes = serde_json::to_vec(entry)?;
        if bytes.len() as u64 > LIMIT {
            return Err(invalid("audit limit"));
        }
        let temp = self.root.join("pending");
        let mut file = open_file(&temp, false, true, true)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(temp, self.root.join(&entry.operation))?;
        platform::sync_directory(self.root)
    }
}

fn observed(ns: &Namespace, entry: &mut Entry, store: &Store<'_>) -> io::Result<Value> {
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
            publish(&dir, &record)?;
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
        ids: [ns.id.clone(), sid.into(), inc.into()],
        artifact: ns.artifact.clone(),
        reason: reason.into(),
    };
    let store = Store::open(root)?;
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
    let result = observed(ns, &mut entry, &store);
    #[cfg(test)]
    if result.is_ok() {
        crate::bootstrap::tests::interrupt("audit receipt");
    }
    entry.time = now()?;
    match result {
        Ok(value) => entry.outcome = Some(value),
        Err(e) if entry.observed == "unverified" && e.kind() != io::ErrorKind::WouldBlock => {
            entry.outcome = Some(json!({"disposition":"refused","observed_at":entry.time}));
        }
        Err(e) => return Err(e),
    }
    store.publish(&entry)?;
    entry.outcome.ok_or_else(|| invalid("missing outcome"))
}
