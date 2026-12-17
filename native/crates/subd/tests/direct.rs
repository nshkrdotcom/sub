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
