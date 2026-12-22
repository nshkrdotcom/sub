//! Bounded observations and maintenance. Only explicit commands mutate the namespace.
use super::*;
use serde_json::{Value, json};

pub(super) mod audit;

const ROW_LIMIT: usize = 256;
const LIST_LIMIT: usize = 1024 + MAX_RECORDS * (ROW_LIMIT + 1);

pub(super) fn execute(ns: &Namespace, args: &[String]) -> io::Result<Value> {
    let result = match args {
        [cmd] if cmd == "list" || cmd == "admission" => inventory(ns, cmd, None),
        [cmd, sid] if cmd == "inspect" && fixed_hex(sid, 16) => inventory(ns, cmd, Some(sid)),
        [cmd, inc] if cmd == "resume" && fixed_hex(inc, 16) => resume(ns, inc),
        [cmd, sid, inc, dir, op, reason] if cmd == "reclaim" => {
            audit::reclaim(ns, sid, inc, Path::new(dir), op, reason)
        }
        _ => return Err(invalid("invalid management command")),
    };
    let body = match result {
        Ok(data) => json!({"ok":data}),
        Err(e) => json!({"error":match e.kind() {
            io::ErrorKind::WouldBlock => "busy",
            io::ErrorKind::NotFound => "not_found",
            io::ErrorKind::TimedOut => "timeout",
            io::ErrorKind::PermissionDenied => "denied",
            io::ErrorKind::AlreadyExists => "conflict",
            _ => "unverifiable"
        }}),
    };
    let report = json!({"schema":1,"namespace":ns.id,"artifact":ns.artifact,"body":body});
    if serde_json::to_vec(&report)?.len() + 1 > LIST_LIMIT {
        return Err(invalid("inventory size"));
    }
    Ok(report)
}

fn resume(ns: &Namespace, expected: &str) -> io::Result<Value> {
    let _guard = ns.guard()?;
    let state = ns.read_generation(false)?;
    if !state.maintenance || state.incarnation != expected || state.retiring.is_none() {
        return Err(invalid("no matching maintenance fence"));
    }
    ns.remove_pending_generation(&ns.root.join("generation.next"))?;
    Ok(json!({"generation":ns.finish_retirement(state)?}))
}

fn inventory(ns: &Namespace, cmd: &str, filter: Option<&String>) -> io::Result<Value> {
    // Never create a lock, initialize a generation or remove a pending write.
    platform::check_namespace(&ns.root)?;
    let guard = open_file(&ns.root.join("admission.lock"), false, false, true)?;
    if !lock(&guard)? {
        return Err(busy("inventory in use"));
    }
    let state = ns.read_generation(false)?;
    let deleting = state.retiring.as_deref().unwrap_or_default();
    let mut rows = Vec::new();
    let mut capacity = Capacity::default();
    let mut pending = false;
    let mut retiring = 0;
    for entry in fs::read_dir(&ns.root)? {
        let name = entry?.file_name();
        let sid = name.to_str().ok_or_else(|| invalid("invalid identifier"))?;
        match sid {
            "generation" | "admission.lock" => continue,
            "generation.next" => {
                pending = true;
                continue;
            }
            _ if !fixed_hex(sid, 16) => return Err(invalid("unexpected inventory entry")),
            _ => {}
        }
        capacity.records += 1;
        if capacity.records > MAX_RECORDS {
            return Err(invalid("too many records"));
        }
        // Deletion can be interrupted between removing a file and its directory.
        if deleting.binary_search_by(|v| v.0.as_str().cmp(sid)).is_ok() {
            retiring += 1;
            continue;
        }
        let dir = ns.dir(sid)?;
        let record = state.record(&dir, sid)?;
        state.verify(&record.anchor)?;
        let life = open_file(&dir.join("life"), false, false, true)?;
        let vacant = lock(&life)?;
        capacity.account(&record, vacant)?;
        if cmd != "admission" && filter.is_none_or(|id| id == sid) {
            let row = json!({"session":sid,"incarnation":record.anchor.ids[2],
                "scope":record.containment,"phase":phase(record.phase),
                "locked":!vacant,"bytes":record.anchor.bytes});
            if serde_json::to_vec(&row)?.len() > ROW_LIMIT {
                return Err(invalid("row size"));
            }
            rows.push(row);
        }
    }
    if capacity.records - retiring + deleting.len() != state.records.len() {
        return Err(invalid("incomplete physical inventory"));
    }
    capacity.records = state.records.len();
    retiring = deleting.len();
    for slot in &state.survivors {
        if !capacity.survivors.contains(slot) && !capacity.vacant.contains(slot) {
            return Err(invalid("missing survivor"));
        }
    }
    if let Some(id) = filter
        && rows.is_empty()
        && (pending
            || state.retiring.is_some()
            || state.records.iter().any(|r| &r.anchor.ids[1] == id))
    {
        return Err(invalid("inspection unresolved"));
    }
    rows.sort_unstable_by(|a, b| a["session"].as_str().cmp(&b["session"].as_str()));
    Ok(
        json!({"generation":state.incarnation,"maintenance":state.maintenance,
        "pending":pending,"retiring":state.retiring.is_some(),"deleting":retiring,
        "capacity":capacity,"count":rows.len(),"rows":rows}),
    )
}

fn phase(value: Phase) -> &'static str {
    match value {
        Phase::Reserved => "reserved",
        Phase::Prepared => "prepared",
        Phase::Sealed => "sealed",
        Phase::NeverStarted => "never_started",
        Phase::Settled => "settled",
    }
}
