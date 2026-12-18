//! QC55: diagnostic fixtures only. No fault entry point exists in a product binary.
//! A diagnostic pass means the ordering/evidence was captured, not that S01/S02 passed.
use super::*;
use std::{cell::RefCell, fs, sync::Mutex};

const LIMIT: Duration = Duration::from_secs(20);
const RESERVATION: u64 = 64 * 1024 * 1024;

// Per-worker, one-shot test configuration; never an ambient process-wide switch.
thread_local! {
    static NEXT_FAULTS: RefCell<Option<Arc<Faults>>> = const { RefCell::new(None) };
}

#[derive(Default)]
pub(super) struct Faults {
    running_gate: Mutex<Option<Gate>>,
    final_gate: Mutex<Option<Gate>>,
    pub(super) fail_final: AtomicBool,
    // 1 = lose before Running; 2 = lose after durable Running, before reply.
    loss: u8,
    pub(super) lost: AtomicBool,
}
struct Gate {
    entered: SyncSender<()>,
    release: Receiver<()>,
}
fn gate() -> (Gate, Receiver<()>, SyncSender<()>) {
    let (entered, observed) = mpsc::sync_channel(1);
    let (release, token) = mpsc::sync_channel(1);
    (
        Gate {
            entered,
            release: token,
        },
        observed,
        release,
    )
}
impl Gate {
    fn hold(self) {
        self.entered.send(()).unwrap();
        self.release
            .recv_timeout(LIMIT)
            .expect("QC55 gate release missing");
    }
}
pub(super) fn take_faults() -> Option<Arc<Faults>> {
    NEXT_FAULTS.with(|next| next.borrow_mut().take())
}
fn install(faults: Arc<Faults>) {
    NEXT_FAULTS.with(|next| assert!(next.borrow_mut().replace(faults).is_none()));
}
impl Faults {
    pub(super) fn before(&self, command: &storage::Command) -> bool {
        let slot = match command {
            storage::Command::Running(_) => &self.running_gate,
            storage::Command::Final(_) => &self.final_gate,
            _ => return false,
        };
        if let Some(gate) = slot.lock().unwrap().take() {
            gate.hold();
        }
        self.loss == 1 && matches!(command, storage::Command::Running(_))
    }
    pub(super) fn after_running(&self, ok: bool) -> bool {
        if self.loss == 2 && ok {
            self.lost.store(true, Ordering::Release);
            true
        } else {
            false
        }
    }
}
fn evidence(case: &str, value: Value) {
    // Only synthetic facts; do not print the session secret or filesystem records.
    println!("QC55 {case} {value}");
}
fn direct_identity() -> Identity {
    Identity {
        namespace: hex::encode(random::<16>()),
        id: hex::encode(random::<16>()),
        incarnation: hex::encode(random::<16>()),
        secret: None,
    }
}
fn spec(capture: bool, deadline: Option<u64>) -> Value {
    let mut env = Vec::<(String, String)>::new();
    if cfg!(windows) {
        env.push(("SystemRoot".into(), std::env::var("SystemRoot").unwrap()));
    }
    json!({"executable":std::env::current_exe().unwrap(),
        "args":["--exact","s00_tests::fixture_exit","--nocapture"],
        "cwd":std::env::current_dir().unwrap(),"env":env,
        "containment":"group","stdin":"closed",
        "stdout":if capture {"capture"} else {"discard"},"stderr":"discard",
        "terminal":null,"deadline_ms":deadline,"idle_timeout_ms":null,
        "drain_timeout_ms":60000,"on_root_exit":"terminate_containment","limits":{},
        "credentials":"current","cgroup_dir":null,"overflow":"block",
        "output_bytes":1048576,"cancel_plan":[["kill",0]]})
}
#[test]
fn fixture_exit() {
    // A real native child prints less than one pipe buffer and exits zero.
    println!("qc55 native root witness");
    io::stdout().flush().unwrap();
    if std::env::var("SUB_QC55_HOLD_ROOT").as_deref() == Ok("1") {
        // Fail-safe only: the control test must force this child before it expires.
        let end = Instant::now() + Duration::from_secs(120);
        while Instant::now() < end {
            thread::park_timeout(end.saturating_duration_since(Instant::now()));
        }
        panic!("QC55 deadline control did not force the held root");
    }
}
fn send(worker: &Worker, command: storage::Command) {
    assert!(worker.send(command).is_ok(), "QC55 command not admitted");
}
fn start_frame(spec: Value) -> Frame {
    Frame::json(
        START,
        1,
        1,
        json!({"op_id":hex::encode(random::<16>()),
        "spec_digest":digest(&serde_json::to_vec(&spec).unwrap()),"spec":spec}),
    )
}
fn attach(engine: &mut Engine) -> Receiver<Frame> {
    let (reply, rx) = mpsc::sync_channel(1);
    let (events, ev) = mpsc::sync_channel(1);
    engine.attach(false, 1, reply, Arc::new(AtomicBool::new(true)), events);
    assert_eq!(rx.recv_timeout(LIMIT).unwrap()[0].kind, ATTACHED);
    ev
}
fn request(engine: &mut Engine, kind: u8, value: Value) -> Frame {
    let (tx, rx) = mpsc::sync_channel(1);
    engine.request(Frame::json(kind, 2, engine.epoch, value), tx);
    rx.recv_timeout(LIMIT)
        .expect("QC55 reply missing")
        .remove(0)
}
fn cancel(engine: &mut Engine) {
    let reply = request(
        engine,
        CANCEL,
        json!({"scope":"containment","op_id":hex::encode(random::<16>())}),
    );
    assert_eq!(reply.value().unwrap()["status"], "ok");
}
fn stop_worker(engine: &mut Engine) {
    let Some(worker) = engine.storage.worker() else {
        return;
    };
    send(worker, storage::Command::Stop);
    loop {
        match worker.events.recv_timeout(LIMIT) {
            Ok(_) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(e) => panic!("QC55 storage shutdown: {e}"),
        }
    }
}

// Test driver applies real owner methods and real worker events. Holding the
// first native pipe chunk holds its permit, preventing EOF from reaching Store.
// No arbitrary delay establishes ordering. The driver does not run Engine::run,
// so these tests measure neither the 10 ms scheduler nor production latency.
fn drive(engine: &mut Engine, pending: &mut Option<Output>, hold: bool) {
    for _ in 0..16 {
        let Some(worker) = engine.storage.worker() else {
            break;
        };
        match worker.events.try_recv() {
            Ok(event) => engine.event(event),
            Err(mpsc::TryRecvError::Empty) => break,
            Err(e) => panic!("QC55 unexpected worker loss: {e}"),
        }
    }
    if pending.is_none() {
        match engine.io_rx.try_recv() {
            Ok(IoEvent::Output(output)) => *pending = Some(output),
            Ok(_) => panic!("QC55 closed-stdin fixture generated input event"),
            Err(mpsc::TryRecvError::Empty) => {}
            Err(e) => panic!("QC55 I/O loss: {e}"),
        }
    }
    if !hold
        && let Some(output) = pending.take()
        && let Err(storage::Command::Data(output)) =
            engine.submit_output(storage::Command::Data(output))
    {
        *pending = Some(output);
    }
    engine.tick();
}
fn until(
    engine: &mut Engine,
    pending: &mut Option<Output>,
    hold: bool,
    description: &str,
    predicate: impl Fn(&Engine, &Option<Output>) -> bool,
) {
    let deadline = Instant::now() + LIMIT;
    while !predicate(engine, pending) {
        assert!(
            Instant::now() < deadline,
            "QC55 INCONCLUSIVE: {description}"
        );
        drive(engine, pending, hold);
        thread::yield_now();
    }
}
fn root_code() -> Value {
    if cfg!(windows) {
        json!(["windows_code", 0])
    } else {
        json!(["code", 0])
    }
}
fn late_case(deadline: bool) {
    let (_control, controls) = mpsc::sync_channel(1);
    let mut engine = Engine::new(direct_identity(), None, false, controls, None);
    let _events = attach(&mut engine);
    let (reply, started) = mpsc::sync_channel(1);
    engine.start_command(start_frame(spec(true, deadline.then_some(60_000))), reply);
    let mut pending = None;
    until(
        &mut engine,
        &mut pending,
        true,
        "native root, cleanup and held pipe chunk",
        |e, p| {
            e.life.root.is_some()
                && e.cleanup.is_some()
                && e.running_snapshot.is_none()
                && p.as_ref().is_some_and(|o| o.data.is_some())
        },
    );
    assert_eq!(
        started.recv_timeout(LIMIT).unwrap()[0].value().unwrap()["status"],
        "ok"
    );
    assert_eq!(engine.life.root.as_ref(), Some(&root_code()));
    assert_eq!(engine.cleanup.as_ref().unwrap()[0], "confirmed");
    assert_eq!(engine.life.phase, Phase::Running);
    assert!(!engine.output_done());
    assert!(engine.life.result.is_none());
    assert_eq!(engine.reason, "natural");
    let before = engine.snapshot();
    let case = if deadline { "A4" } else { "A3" };
    evidence(
        case,
        json!({"milestone":"root_observed_pipe_permit_held","root":before["root_exit"],
        "cleanup":before["cleanup"],"phase":before["phase"],
        "held_bytes":pending.as_ref().unwrap().data.as_ref().unwrap().len(),
        "expected_execution_cause":"natural","pid":before["pid"]}),
    );
    if deadline {
        // 00039 explicitly requires deterministic advance *after* cleanup.
        // Move only the execution clock, not the drain or cancellation clocks.
        let now = Instant::now();
        engine.started = Some(now.checked_sub(Duration::from_millis(60_001)).unwrap());
        engine.tick();
        assert!(!engine.output_done());
    } else {
        cancel(&mut engine);
        engine.tick();
    }
    let cause_after = engine.reason.clone();
    until(
        &mut engine,
        &mut pending,
        false,
        "final after explicit permit release",
        |e, _| e.life.phase == Phase::Finalized,
    );
    let final_value = engine.life.result.as_ref().unwrap();
    assert_eq!(final_value["root_exit"], root_code());
    let observed = final_value["termination_reason"].as_str().unwrap();
    let outcome = if observed == "natural" {
        "expected"
    } else if observed == if deadline { "deadline" } else { "cancelled" } {
        "known_defect_reproduced"
    } else {
        "unexpected"
    };
    evidence(
        case,
        json!({"milestone":"finalized","clock_injected":deadline,
        "cause_after_stimulus":cause_after,"expected":"natural","observed":observed,
        "outcome":outcome,"root":final_value["root_exit"],"cleanup":final_value["cleanup"],
        "output_complete":final_value["output_complete"],"final_event_seq":final_value["final_event_seq"]}),
    );
    assert_ne!(outcome, "unexpected");
    stop_worker(&mut engine);
}
// The Linux native reaper assumes one guardian owns the process's children.
// A fork in an unrelated libtest case can also inherit the lifetime lock until
// exec, even if this case models the OS boundary instead of launching a root.
// Keep each diagnostic's custody inside its own process.
fn native_case(name: &str, body: impl FnOnce()) {
    const ROLE: &str = "SUB_QC56_NATIVE_CASE";
    match std::env::var(ROLE) {
        Ok(role) => {
            assert_eq!(role, name);
            body();
            println!("QC56 NATIVE_CASE_ISOLATED {name}");
            return;
        }
        Err(std::env::VarError::NotPresent) => {}
        Err(error) => panic!("QC56 invalid native case role: {error}"),
    }

    // A private working directory also keeps unexpected fixture artifacts out
    // of the source tree. Preserve it on failure; remove only an empty directory.
    let root = std::env::temp_dir().join(format!("qc56-native-{}", hex::encode(random::<16>())));
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    }
    #[cfg(not(target_os = "linux"))]
    fs::create_dir(&root).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(ROLE, name)
        .current_dir(&root)
        .stdin(Stdio::null())
        .output()
        .expect("QC56 isolated native case launch");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let marker = format!("QC56 NATIVE_CASE_ISOLATED {name}");
    assert!(
        output.status.success()
            && stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;")
            && stdout.contains(&marker),
        "QC56 isolated case {name} failed: {}\n{stdout}\n{stderr}\nprivate scratch: {root:?}",
        output.status
    );
    // Forward evidence, not the nested libtest summary (which is not another
    // workspace test). The parent still owns the exact test's pass/fail status.
    for line in stdout.lines() {
        if let Some(index) = line.find("QC55 ") {
            println!("{}", &line[index..]);
        }
    }
    for line in stderr.lines() {
        if line.starts_with("QC55 synthetic uncertain namespace retained: ") {
            eprintln!("{line}");
        }
    }
    println!("{marker}");
    fs::remove_dir(&root).expect("QC56 native case left an unexpected scratch artifact");
}

#[test]
fn a3_late_cancel() {
    native_case("s00_tests::a3_late_cancel", || late_case(false));
}
#[test]
fn a4_deadline_during_drain() {
    native_case("s00_tests::a4_deadline_during_drain", || late_case(true));
}

// A test-only OS boundary model. It never creates or signals a real PID.
// The production tick, requests, worker and durable namespace are exercised.
struct GatedChild {
    exited: Arc<AtomicBool>,
}
impl ManagedChild for GatedChild {
    fn pid(&self) -> u32 {
        4242
    }
    fn actual(&self) -> &'static str {
        "group"
    }
    fn root_exit(&mut self) -> io::Result<Option<Value>> {
        Ok(self.exited.load(Ordering::Acquire).then(root_code))
    }
    fn signal(&mut self, _: &str, _: &str) -> io::Result<()> {
        Err(io::Error::other("qc55 injected force failure"))
    }
    fn empty(&mut self) -> io::Result<bool> {
        Ok(self.exited.load(Ordering::Acquire))
    }
    fn resize(&mut self, _: u16, _: u16) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    fn stats(&mut self) -> Value {
        json!({"source":"native","freshness":"sampled"})
    }
    fn finish(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn modeled_running(engine: &mut Engine, config: Value, child: GatedChild) {
    let parsed: Spec = serde_json::from_value(config).unwrap();
    parsed.validate().unwrap();
    send(
        engine.worker(),
        storage::Command::Prepare {
            op: hex::encode(random::<16>()),
            digest: hex::encode(random::<32>()),
            spec: Box::new(parsed.clone()),
        },
    );
    loop {
        match engine.worker().events.recv_timeout(LIMIT).unwrap() {
            storage::Event::Prepared(ok) => {
                assert!(ok);
                break;
            }
            event => engine.event(event),
        }
    }
    engine.life.step(Transition::StartAuthorized).unwrap();
    engine.life.step(Transition::LaunchObserved).unwrap();
    engine.spec = Some(parsed);
    engine.child = Some(Box::new(child));
    engine.started = Some(Instant::now());
    engine.started_wall = wall_ms();
    engine.input.closed = true;
    engine.writer_done = true;
    send(
        engine.worker(),
        storage::Command::Running(engine.snapshot()),
    );
    assert!(matches!(
        engine.worker().events.recv_timeout(LIMIT).unwrap(),
        storage::Event::Running(true)
    ));
}
#[test]
fn a4_deadline_before_root_control() {
    native_case(
        "s00_tests::a4_deadline_before_root_control",
        deadline_before_root_control,
    );
}

fn deadline_before_root_control() {
    let (_control, controls) = mpsc::sync_channel(1);
    let mut engine = Engine::new(direct_identity(), None, false, controls, None);
    let _events = attach(&mut engine);
    let mut config = spec(true, Some(60_000));
    config["env"]
        .as_array_mut()
        .unwrap()
        .push(json!(["SUB_QC55_HOLD_ROOT", "1"]));
    let (reply, started) = mpsc::sync_channel(1);
    engine.start_command(start_frame(config), reply);
    let mut pending = None;
    let mut seen = Vec::new();
    let end = Instant::now() + LIMIT;
    loop {
        assert!(
            Instant::now() < end,
            "QC55 INCONCLUSIVE: live root readiness"
        );
        drive(&mut engine, &mut pending, true);
        assert!(
            engine.life.root.is_none(),
            "held root exited before deadline stimulus"
        );
        if let Some(output) = pending.take() {
            let bytes = output.data.as_ref().expect("root EOF before readiness");
            seen.extend_from_slice(bytes);
            assert!(seen.len() <= 8192, "unexpected fixture output");
            assert!(engine.submit_output(storage::Command::Data(output)).is_ok());
            if seen
                .windows(b"qc55 native root witness".len())
                .any(|w| w == b"qc55 native root witness")
            {
                break;
            }
        }
        thread::yield_now();
    }
    until(
        &mut engine,
        &mut pending,
        false,
        "control START publication",
        |e, _| e.running_snapshot.is_none(),
    );
    assert_eq!(
        started.recv_timeout(LIMIT).unwrap()[0].value().unwrap()["status"],
        "ok"
    );
    assert!(engine.life.root.is_none());
    assert_eq!(engine.reason, "natural");
    engine.started = Some(
        Instant::now()
            .checked_sub(Duration::from_millis(60_001))
            .unwrap(),
    );
    engine.tick();
    assert_eq!(engine.reason, "deadline");
    until(
        &mut engine,
        &mut pending,
        false,
        "deadline control final",
        |e, _| e.life.phase == Phase::Finalized,
    );
    let final_value = engine.life.result.as_ref().unwrap();
    assert_eq!(final_value["termination_reason"], "deadline");
    assert_ne!(final_value["root_exit"], root_code());
    evidence(
        "A4-control",
        json!({"outcome":"expected","mode":"native_root","deadline_before_root":true,
        "observed":final_value["termination_reason"],"root":final_value["root_exit"],"cleanup":final_value["cleanup"]}),
    );
    stop_worker(&mut engine);
}
fn namespace() -> (PathBuf, Namespace, Session) {
    let root = std::env::temp_dir().join(format!("qc55-{}", hex::encode(random::<16>())));
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    }
    #[cfg(windows)]
    fs::create_dir(&root).unwrap();
    let ns = Namespace::open_with_capacity(
        &root.join("state"),
        Some(Capacity {
            bytes: RESERVATION,
            max_active: 1,
            max_records: 2,
        }),
    )
    .unwrap();
    let id = hex::encode(random::<16>());
    let session = new_session(&ns, &id).unwrap();
    (root, ns, session)
}
fn new_session(ns: &Namespace, id: &str) -> io::Result<Session> {
    let inc = hex::encode(random::<16>());
    let endpoint = sub_ipc::endpoint(&ns.root, id, &inc);
    ns.create(
        id,
        inc,
        hex::encode(random::<32>()),
        endpoint,
        wall_ms(),
        test_artifact(),
    )
}
fn charge(ns: &Namespace) -> Value {
    let report = ns
        .maintenance(wall_ms(), Instant::now() + LIMIT, true)
        .unwrap();
    assert_eq!(report["scan_complete"], true);
    assert_eq!(report["reserved_records"], 1);
    assert_eq!(report["logical_charge_bytes"], RESERVATION);
    let next = hex::encode(random::<16>());
    assert_eq!(
        new_session(ns, &next).err().unwrap().to_string(),
        "quota_exceeded"
    );
    json!({"reserved_records":report["reserved_records"],"locked_records":report["locked_records"],
        "logical_charge_bytes":report["logical_charge_bytes"],"successor_denied":true})
}
fn final_event(engine: &mut Engine) -> (bool, Value) {
    loop {
        match engine
            .worker()
            .events
            .recv_timeout(LIMIT)
            .expect("QC55 final worker event missing")
        {
            storage::Event::Final(ok, snapshot) => {
                engine.event(storage::Event::Final(ok, snapshot.clone()));
                return (ok, snapshot);
            }
            event => engine.event(event),
        }
    }
}
#[test]
fn a7_stuck_force_and_final_publication() {
    native_case(
        "s00_tests::a7_stuck_force_and_final_publication",
        stuck_force_and_final_publication,
    );
}

fn stuck_force_and_final_publication() {
    let (root, ns, session) = namespace();
    let identity = Identity::from_manifest(&session.manifest).unwrap();
    let id = identity.id.clone();
    let inc = identity.incarnation.clone();
    let (hold, entered, release) = gate();
    let faults = Arc::new(Faults {
        final_gate: Mutex::new(Some(hold)),
        ..Faults::default()
    });
    faults.fail_final.store(true, Ordering::Release);
    install(faults.clone());
    let (_control, controls) = mpsc::sync_channel(1);
    let mut engine = Engine::new(identity, Some(session), false, controls, None);
    let events = attach(&mut engine);
    let exited = Arc::new(AtomicBool::new(false));
    modeled_running(
        &mut engine,
        spec(false, None),
        GatedChild {
            exited: exited.clone(),
        },
    );
    cancel(&mut engine);
    engine.tick();
    assert!(
        engine
            .cancel_outcomes
            .iter()
            .any(|v| v["stage"] == "kill" && v["outcome"] == "failed")
    );
    // Explicit injected five-second stop horizon, not a new default.
    engine.cancel.as_mut().unwrap().started =
        Instant::now().checked_sub(Duration::from_secs(5)).unwrap();
    engine.tick();
    let pending = request(&mut engine, SNAPSHOT, json!({})).value().unwrap();
    assert!(pending["root_exit"].is_null());
    assert!(pending["final"].is_null());
    let accounted = charge(&ns);
    let (manifest, classification) = ns.inspect(&id).unwrap();
    assert_eq!(classification, "unreachable");
    evidence(
        "A7-stuck-force",
        json!({"mode":"modeled_os_boundary_real_storage","injected_horizon_ms":5000,
        "phase":pending["phase"],"cleanup":pending["cleanup"],"force":pending["pending_controls"]["outcomes"],
        "bounded_unresolved_record":!pending["cleanup"].is_null(),"outcome":if pending["cleanup"].is_null() { "bounded_unresolved_not_implemented" } else { "unresolved_observation_present_review_required" },
        "manifest_phase":manifest.phase,"revision":manifest.revision,"capacity":accounted,"session_id":id,"incarnation":inc}),
    );
    // Gate release is the only root/containment completion stimulus.
    exited.store(true, Ordering::Release);
    engine.tick();
    assert!(engine.final_pending);
    entered
        .recv_timeout(LIMIT)
        .expect("QC55 final publication gate not reached");
    let snapshot_started = Instant::now();
    let waiting = request(&mut engine, SNAPSHOT, json!({})).value().unwrap();
    let snapshot_us = snapshot_started.elapsed().as_micros() as u64;
    assert_eq!(waiting["phase"], "finalizing");
    assert!(waiting["final"].is_null());
    assert_eq!(waiting["durability_pending"], true);
    evidence(
        "A7-stalled-final",
        json!({"phase":waiting["phase"],"durability_pending":waiting["durability_pending"],
        "owner_method_snapshot_us":snapshot_us,
        "capacity":charge(&ns),"manifest_revision":ns.load(&id).unwrap().revision,"session_id":id,"incarnation":inc}),
    );
    release.send(()).unwrap();
    let (ok, first) = final_event(&mut engine);
    assert!(!ok);
    engine.final_retry = Instant::now();
    engine.tick();
    let (ok, second) = final_event(&mut engine);
    assert!(!ok);
    assert_eq!(first["final"], second["final"]);
    assert_eq!(ns.load(&id).unwrap().phase, "running");
    evidence(
        "A7-persistent-storage",
        json!({"failed_attempts":2,"terminal_facts_frozen_in_store":true,
        "capacity":charge(&ns),"metrics":engine.storage.metrics(),"session_id":id,"incarnation":inc}),
    );
    faults.fail_final.store(false, Ordering::Release);
    engine.final_retry = Instant::now();
    engine.tick();
    let (ok, final_snapshot) = final_event(&mut engine);
    assert!(ok);
    assert_eq!(first["final"], final_snapshot["final"]);
    assert_eq!(engine.life.phase, Phase::Finalized);
    let final_revision = ns.load(&id).unwrap().revision;
    let seq = engine.life.sequence;
    engine.tick();
    assert_eq!(engine.life.sequence, seq);
    assert_eq!(ns.load(&id).unwrap().revision, final_revision);
    engine.flush_event();
    let event = events.recv_timeout(LIMIT).unwrap().value().unwrap();
    assert_eq!(event["tag"], "finalized");
    assert_eq!(event["snapshot"]["final"], final_snapshot["final"]);
    assert_eq!(event["event_seq"], seq);
    assert_eq!(
        request(&mut engine, EVENT_ACK, json!({"event_seq":seq}))
            .value()
            .unwrap()["status"],
        "ok"
    );
    engine.flush_event();
    assert!(matches!(events.try_recv(), Err(mpsc::TryRecvError::Empty)));
    stop_worker(&mut engine);
    let (record, outcome) = ns.inspect(&id).unwrap();
    assert_eq!(
        outcome, "finished",
        "QC55 final inspection: phase={} revision={}",
        record.phase, record.revision
    );
    assert_eq!(record.snapshot["final"], final_snapshot["final"]);
    ns.forget(&id, &inc).unwrap();
    let settled = ns
        .maintenance(wall_ms(), Instant::now() + LIMIT, true)
        .unwrap();
    assert_eq!(settled["records"], 0);
    assert_eq!(settled["logical_charge_bytes"], 0);
    evidence(
        "A7-reconciled",
        json!({"session_id":id,"incarnation":inc,"revision":final_revision,
        "final_event_seq":final_snapshot["final"]["final_event_seq"],"one_observed_final_publication":true,"correlated_finalized_events":1,"reservation_released_after_forget":true,
        "explicit_unresolved_reconciliation_contract":"not_established","forgotten_after_verified_model_cleanup":true}),
    );
    // Only our own known, successfully settled synthetic namespace.
    fs::remove_dir_all(root).unwrap();
}
#[test]
fn a7_worker_loss_vs_full() {
    native_case("s00_tests::a7_worker_loss_vs_full", worker_loss_vs_full);
}

fn worker_loss_vs_full() {
    for loss in [1, 2] {
        let (root, ns, session) = namespace();
        let id = session.manifest.session_id.clone();
        let (hold, entered, release) = gate();
        install(Arc::new(Faults {
            running_gate: Mutex::new(Some(hold)),
            loss,
            ..Faults::default()
        }));
        let worker = Worker::new(session, false);
        let config = serde_json::from_value(spec(false, None)).unwrap();
        send(
            &worker,
            storage::Command::Prepare {
                op: hex::encode(random::<16>()),
                digest: hex::encode(random::<32>()),
                spec: Box::new(config),
            },
        );
        assert!(matches!(
            worker.events.recv_timeout(LIMIT).unwrap(),
            storage::Event::State { .. }
        ));
        assert!(matches!(
            worker.events.recv_timeout(LIMIT).unwrap(),
            storage::Event::Prepared(true)
        ));
        send(
            &worker,
            storage::Command::Running(json!({"phase":"running","fixture":"no_os_creation"})),
        );
        entered
            .recv_timeout(LIMIT)
            .expect("QC55 Running gate missing");
        for _ in 0..16 {
            send(&worker, storage::Command::Reset);
        }
        assert!(matches!(
            worker.send(storage::Command::Reset),
            Err(storage::Command::Reset)
        ));
        assert_eq!(worker.test_send_status(), "full");
        assert_eq!(ns.load(&id).unwrap().phase, "starting");
        let full = charge(&ns);
        release.send(()).unwrap();
        assert!(matches!(
            worker.events.recv_timeout(LIMIT),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
        let end = Instant::now() + LIMIT;
        while worker.test_send_status() != "disconnected" {
            assert!(Instant::now() < end, "QC55 worker receiver did not close");
            thread::yield_now();
        }
        assert!(matches!(
            worker.send(storage::Command::Reset),
            Err(storage::Command::Reset)
        ));
        let (record, classification) = ns.inspect(&id).unwrap();
        let expected = if loss == 1 { "starting" } else { "running" };
        assert_eq!(record.phase, expected);
        assert_eq!(
            classification,
            if loss == 1 { "outcome_unknown" } else { "lost" }
        );
        evidence(
            "A7-worker-loss",
            json!({"boundary":if loss==1 {"before_running_commit"} else {"after_running_commit_before_reply"},
            "same_send_error_for_full_and_disconnect":true,"positive_worker_exit_evidence":"both_channel_ends_disconnected",
            "queue_full_capacity":full,"post_loss_capacity":charge(&ns),"manifest_phase":record.phase,
            "manifest_revision":record.revision,"classification":classification,
            "outcome":"worker_send_conflates_full_and_disconnect","fixture_only_no_os_creation":true}),
        );
        // Uncertain records are deliberately retained in private scratch.
        assert!(ns.forget(&id, &record.incarnation).is_err());
        eprintln!(
            "QC55 synthetic uncertain namespace retained: {}",
            root.display()
        );
    }
}
