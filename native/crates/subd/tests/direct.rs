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
    let attached = transact(&mut g, Frame::json(HELLO,1,0,json!({"namespace_id":ns,"session_id":id,"incarnation":inc,"vm_identity":hex::encode(random::<32>()),"client_nonce":hex::encode(random::<32>()),"minor_range":[0,0],"takeover":false}))).unwrap();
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
