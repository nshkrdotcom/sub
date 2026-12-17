use serde_json::json;
use std::{
    io,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use sub_protocol::*;

struct Guardian(Child);
impl Drop for Guardian {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn transact(g: &mut Guardian, frame: Frame) -> io::Result<Frame> {
    frame.write(g.0.stdin.as_mut().expect("stdin"))?;
    loop {
        let response = Frame::read(g.0.stdout.as_mut().expect("stdout"))?;
        if response.request == frame.request {
            return Ok(response);
        }
    }
}
#[cfg(any(target_os = "linux", windows))]
#[test]
fn native_direct_start_is_fenced_and_final_is_immutable() {
    let exe = env!("CARGO_BIN_EXE_subd");
    let id = hex::encode(random::<16>());
    let ns = hex::encode(random::<16>());
    let inc = hex::encode(random::<16>());
    let pid = std::process::id();
    let identity = sub_platform::identity(pid).unwrap();
    let mut g = Guardian(
        Command::new(exe)
            .args(["direct", &ns, &id, &inc, &pid.to_string(), &identity])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let attached = transact(&mut g, Frame::json(HELLO,1,0,json!({"namespace_id":ns,"session_id":id,"incarnation":inc,"vm_identity":hex::encode(random::<32>()),"client_nonce":hex::encode(random::<32>()),"minor_range":[0,4],"takeover":false}))).unwrap();
    assert_eq!(attached.kind, ATTACHED);
    let epoch = attached.epoch;
    let spec = json!({"executable":exe,"args":["version"],"cwd":std::env::current_dir().unwrap(),"env":std::env::vars().collect::<std::collections::BTreeMap<_,_>>(),"containment":"group","stdin":"closed","stdout":"capture","stderr":"capture","terminal":null,"deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":5000,"on_root_exit":"terminate_containment","limits":{},"credentials":"current","cgroup_dir":null,"overflow":"terminate","output_bytes":1048576,"cancel_plan":[["kill",0]]});
    let start = json!({"op_id":hex::encode(random::<16>()),"spec_digest":digest(&serde_json::to_vec(&spec).unwrap()),"spec":spec});
    let r = transact(&mut g, Frame::json(START, 2, epoch, start.clone())).unwrap();
    assert_eq!(r.value().unwrap()["status"], "ok");
    let duplicate = transact(&mut g, Frame::json(START, 3, epoch, start)).unwrap();
    assert_eq!(duplicate.value().unwrap()["status"], "error");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut request = 4;
    let final_value = loop {
        let s = transact(&mut g, Frame::json(SNAPSHOT, request, epoch, json!({})))
            .unwrap()
            .value()
            .unwrap();
        request += 1;
        if s["phase"] == "finalized" {
            break s["final"].clone();
        }
        assert!(Instant::now() < deadline, "native finalization deadline");
        std::thread::yield_now();
    };
    let s = transact(&mut g, Frame::json(SNAPSHOT, request, epoch, json!({})))
        .unwrap()
        .value()
        .unwrap();
    assert_eq!(final_value, s["final"]);
    assert_eq!(final_value["output_complete"], true);
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn guardian_pushes_lifecycle_events_and_requires_exact_ack() {
    use std::sync::mpsc;
    let exe = env!("CARGO_BIN_EXE_subd");
    let id = hex::encode(random::<16>());
    let ns = hex::encode(random::<16>());
    let inc = hex::encode(random::<16>());
    let pid = std::process::id();
    let identity = sub_platform::identity(pid).unwrap();
    let mut g = Guardian(
        Command::new(exe)
            .args(["direct", &ns, &id, &inc, &pid.to_string(), &identity])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut out = g.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::sync_channel(8);
    let reader = std::thread::spawn(move || {
        while let Ok(frame) = Frame::read(&mut out) {
            if tx.send(frame).is_err() {
                break;
            }
        }
    });
    let mut input = g.0.stdin.take().unwrap();
    let receive = || {
        rx.recv_timeout(Duration::from_secs(10))
            .expect("guardian response deadline")
    };
    Frame::json(HELLO, 1, 0, json!({"namespace_id":ns,"session_id":id,"incarnation":inc,"vm_identity":hex::encode(random::<32>()),"client_nonce":hex::encode(random::<32>()),"minor_range":[0,0],"takeover":false})).write(&mut input).unwrap();
    let attached = receive();
    assert_eq!(attached.kind, ATTACHED);
    let epoch = attached.epoch;
    // No SNAPSHOT or CREDIT request precedes this notification.
    let event = receive();
    assert_eq!((event.kind, event.request, event.epoch), (EVENT, 0, epoch));
    let value = event.value().unwrap();
    assert_eq!(value["tag"], "attachment_changed");
    assert_eq!(value["snapshot"]["session_id"], id);
    let seq = value["event_seq"].as_u64().unwrap();
    assert_eq!(value["snapshot"]["event_seq"], seq);
    Frame::json(EVENT_ACK, 2, epoch, json!({"event_seq":seq + 1}))
        .write(&mut input)
        .unwrap();
    let invalid = receive();
    assert_eq!(invalid.request, 2);
    assert_eq!(invalid.value().unwrap()["status"], "error");
    Frame::json(EVENT_ACK, 3, epoch, json!({"event_seq":seq}))
        .write(&mut input)
        .unwrap();
    let ack = receive();
    assert_eq!(ack.request, 3);
    assert_eq!(ack.value().unwrap()["status"], "ok");
    // A malformed mutation must fail before it alters the prepared session.
    Frame::json(CLOSE_STDIN, 4, epoch, json!({}))
        .write(&mut input)
        .unwrap();
    let invalid = receive();
    assert_eq!(invalid.request, 4);
    assert_eq!(invalid.value().unwrap()["status"], "error");
    Frame::json(SNAPSHOT, 5, epoch, json!({}))
        .write(&mut input)
        .unwrap();
    let snapshot = receive().value().unwrap();
    assert_eq!(snapshot["phase"], "prepared");
    assert_eq!(snapshot["stdin_closed"], false);
    drop(input);
    drop(rx);
    drop(g);
    reader.join().unwrap();
}

#[cfg(windows)]
#[test]
fn forced_guardian_death_closes_the_last_job_handle() {
    use std::{
        os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
        path::PathBuf,
    };
    use windows_sys::Win32::{
        Foundation::WAIT_OBJECT_0,
        Storage::FileSystem::SYNCHRONIZE,
        System::Threading::{
            OpenProcess, PROCESS_TERMINATE, TerminateProcess, WaitForSingleObject,
        },
    };
    let exe = env!("CARGO_BIN_EXE_subd");
    let id = hex::encode(random::<16>());
    let ns = hex::encode(random::<16>());
    let inc = hex::encode(random::<16>());
    let pid = std::process::id();
    let identity = sub_platform::identity(pid).unwrap();
    let mut guardian = Guardian(
        Command::new(exe)
            .args(["direct", &ns, &id, &inc, &pid.to_string(), &identity])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let attached = transact(
        &mut guardian,
        Frame::json(
            HELLO,
            1,
            0,
            json!({"namespace_id":ns,"session_id":id,"incarnation":inc,
        "vm_identity":hex::encode(random::<32>()),"client_nonce":hex::encode(random::<32>()),
        "minor_range":[0,0],"takeover":false}),
        ),
    )
    .unwrap();
    assert_eq!(attached.kind, ATTACHED);
    // A stock Windows process that runs for about a minute on loopback, with
    // no controller-dependent input or output pipes whose closure could exit it.
    let ping = PathBuf::from(std::env::var_os("SystemRoot").expect("SystemRoot"))
        .join("System32")
        .join("PING.EXE");
    let spec = json!({"executable":ping,"args":["-n","60","127.0.0.1"],"cwd":std::env::current_dir().unwrap(),
        "env":std::env::vars().collect::<std::collections::BTreeMap<_,_>>(),
        "containment":"strong","stdin":"closed","stdout":"discard","stderr":"discard","terminal":null,
        "deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":5000,"on_root_exit":"wait_containment",
        "limits":{},"credentials":"current","cgroup_dir":null,"overflow":"terminate","output_bytes":1048576,
        "cancel_plan":[["kill",0]]});
    let start = json!({"op_id":hex::encode(random::<16>()),"spec_digest":digest(&serde_json::to_vec(&spec).unwrap()),"spec":spec});
    let started = transact(&mut guardian, Frame::json(START, 2, attached.epoch, start))
        .unwrap()
        .value()
        .unwrap();
    assert_eq!(started["status"], "ok");
    let snapshot = transact(
        &mut guardian,
        Frame::json(SNAPSHOT, 3, attached.epoch, json!({})),
    )
    .unwrap()
    .value()
    .unwrap();
    assert_eq!(snapshot["phase"], "running");
    assert_eq!(snapshot["containment_actual"], "strong");
    let workload = u32::try_from(snapshot["pid"].as_u64().unwrap()).unwrap();
    let creation = sub_platform::identity(workload).unwrap();
    let watch = sub_platform::watch_identity(workload, &creation).unwrap();
    // Keep a termination-capable handle solely for sacrificial test cleanup.
    // The original creation identity remains pinned by the watch above.
    let handle = unsafe { OpenProcess(SYNCHRONIZE | PROCESS_TERMINATE, 0, workload) };
    assert!(!handle.is_null());
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    assert!(!watch.dead().unwrap());
    // Child::kill uses TerminateProcess; no protocol cancellation, EOF or
    // ordinary guardian destructor is allowed to perform the job cleanup.
    guardian.0.kill().unwrap();
    guardian.0.wait().unwrap();
    let observed = unsafe { WaitForSingleObject(handle.as_raw_handle(), 10_000) };
    if observed != WAIT_OBJECT_0 {
        unsafe {
            TerminateProcess(handle.as_raw_handle(), 1);
            WaitForSingleObject(handle.as_raw_handle(), 5000);
        }
    }
    assert_eq!(observed, WAIT_OBJECT_0, "workload survived guardian death");
    assert!(watch.dead().unwrap());
}

// A sacrificial guardian and bridge, owned by this test harness. Every request
// has a deadline and every child is reaped even when an assertion fails.
#[cfg(any(target_os = "linux", windows))]
struct CompatibilityPeer {
    child: Child,
    input: Option<std::process::ChildStdin>,
    frames: Option<std::sync::mpsc::Receiver<Frame>>,
    reader: Option<std::thread::JoinHandle<()>>,
}
#[cfg(any(target_os = "linux", windows))]
impl CompatibilityPeer {
    fn new(args: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_subd"))
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let input = child.stdin.take();
        let mut output = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(8);
        let reader = std::thread::spawn(move || {
            while let Ok(frame) = Frame::read(&mut output) {
                if tx.send(frame).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            input,
            frames: Some(rx),
            reader: Some(reader),
        }
    }
    fn call(&mut self, f: Frame) -> Frame {
        f.write(self.input.as_mut().unwrap()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let r = self
                .frames
                .as_ref()
                .unwrap()
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("native compatibility response deadline");
            if r.request == f.request {
                return r;
            }
        }
    }
    fn await_exit(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "native peer failed: {status}");
                return;
            }
            assert!(Instant::now() < deadline, "native peer did not exit");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}
#[cfg(any(target_os = "linux", windows))]
impl Drop for CompatibilityPeer {
    fn drop(&mut self) {
        drop(self.input.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
        drop(self.frames.take());
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn build_pinned_discovery_and_maintenance_relay_preserve_unknown_storage() {
    use std::fs;
    struct Root(std::path::PathBuf);
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let root =
        Root(std::env::temp_dir().join(format!("sub-compat-{}", hex::encode(random::<16>()))));
    let dir = root.0.to_str().unwrap();
    let id = hex::encode(random::<16>());
    let mut guardian = CompatibilityPeer::new(&["guardian"]);
    let ready = guardian
        .call(Frame::json(
            HELLO,
            1,
            0,
            json!({"state_dir":dir,"session_id":id}),
        ))
        .value()
        .unwrap();
    assert_eq!(ready["status"], "ok");
    let ready = &ready["result"];
    let pin = &ready["artifact"];
    let (hash, size) = digest_reader(
        fs::File::open(env!("CARGO_BIN_EXE_subd")).unwrap(),
        64 * 1024 * 1024,
    )
    .unwrap();
    assert_eq!(pin["sha256"], hash);
    assert_eq!(pin["size"], size);
    assert_eq!(pin["wire_major"], 1);
    assert_eq!(pin["wire_minor"], 0);
    let namespace = ready["namespace_id"].as_str().unwrap();
    let inc = ready["incarnation"].as_str().unwrap();
    let path = root.0.join("sessions").join(&id).join("manifest.json");
    let original = fs::read(&path).unwrap();
    let mut record = parse_json(&original).unwrap();
    assert_eq!(record["artifact"], *pin);
    assert_eq!(record["lifetime"], "recover");
    // Synthetic future storage representation, NOT a previous release. The
    // test guardian is prepared and has accepted no START or storage effect.
    record["schema"] = json!(2);
    record["streams"] = json!({"future_index":"not a v1 stream map"});
    record["snapshot"] = json!("not a v1 snapshot");
    let unknown = serde_json::to_vec(&record).unwrap();
    fs::write(&path, &unknown).unwrap();

    let mut inspect = CompatibilityPeer::new(&["inspect"]);
    let report = inspect
        .call(Frame::json(
            HELLO,
            1,
            0,
            json!({"state_dir":dir,"read_only":true}),
        ))
        .value()
        .unwrap();
    assert_eq!(report["status"], "ok");
    let entry = &report["result"]["entries"][0];
    assert_eq!(entry["artifact"], *pin);
    assert_eq!(entry["reason"], "maintenance_only");
    assert!(entry.get("secret").is_none());
    assert_eq!(fs::read(&path).unwrap(), unknown);
    inspect.await_exit();

    let hello = json!({"namespace_id":namespace,"session_id":id,"incarnation":inc,
        "vm_identity":hex::encode(random::<32>()),"client_nonce":hex::encode(random::<32>()),
        "minor_range":[0,0],"takeover":false});
    let mut bridge = CompatibilityPeer::new(&["bridge", dir, &id, inc]);
    let c = bridge.call(Frame::json(HELLO, 1, 0, hello.clone()));
    assert_eq!(c.kind, CHALLENGE);
    let c = c.value().unwrap();
    let secret = fixed::<32>(&ready["secret"]).unwrap();
    let t = transcript(&hello, &fixed::<32>(&c["server_nonce"]).unwrap()).unwrap();
    verify(&secret, b"SP1/server", &t, &c["server_proof"]).unwrap();
    let attached = bridge.call(Frame::json(
        AUTH,
        2,
        0,
        json!({"client_proof":proof(&secret,b"SP1/client",&t),"role":"controller"}),
    ));
    assert_eq!(attached.kind, ATTACHED);
    assert_eq!(
        attached.value().unwrap()["state_summary"]["maintenance_only"],
        true
    );
    let epoch = attached.epoch;
    let denied = bridge
        .call(Frame::json(START, 3, epoch, json!({})))
        .value()
        .unwrap();
    // The actual bridge must reject before the native START validator sees it.
    assert_eq!(denied["error"]["code"], "unsupported_capability");
    let observed = bridge
        .call(Frame::json(SNAPSHOT, 4, epoch, json!({})))
        .value()
        .unwrap();
    assert_eq!(observed["phase"], "prepared");
    assert_eq!(observed["maintenance_only"], true);
    assert!(observed["pid"].is_null());
    assert_eq!(fs::read(&path).unwrap(), unknown);
    drop(bridge);
    guardian.await_exit(); // confirmed pre-START detach publishes no-start final

    // Unknown terminal storage is not itself terminal/cleanup evidence. A
    // compatible retained decoder is required; no current-decoder mutation.
    let mut terminal = parse_json(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(terminal["phase"], "finalized");
    terminal["schema"] = json!(2);
    let unknown = serde_json::to_vec(&terminal).unwrap();
    fs::write(&path, &unknown).unwrap();
    let mut bridge = CompatibilityPeer::new(&["bridge", dir, &id, inc]);
    let required = bridge
        .call(Frame::json(HELLO, 1, 0, hello))
        .value()
        .unwrap();
    assert_eq!(required["error"]["code"], "compatible_helper_required");
    assert_eq!(required["error"]["detail"]["artifact"], *pin);
    bridge.await_exit();
    let mut forget = CompatibilityPeer::new(&["forget"]);
    let required = forget
        .call(Frame::json(
            HELLO,
            1,
            0,
            json!({"state_dir":dir,"namespace_id":namespace,"session_id":id,"incarnation":inc}),
        ))
        .value()
        .unwrap();
    assert_eq!(required["error"]["code"], "compatible_helper_required");
    forget.await_exit();
    let mut maintain = CompatibilityPeer::new(&["maintenance"]);
    let diagnostics = maintain
        .call(Frame::json(
            HELLO,
            1,
            0,
            json!({"state_dir":dir,"read_only":false}),
        ))
        .value()
        .unwrap();
    assert_eq!(diagnostics["status"], "ok");
    assert_eq!(diagnostics["result"]["quarantined_records"], 1);
    assert_eq!(diagnostics["result"]["reclaimed_records"], 0);
    maintain.await_exit();
    assert_eq!(fs::read(&path).unwrap(), unknown);
}
