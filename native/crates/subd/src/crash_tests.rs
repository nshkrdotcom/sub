//! External process death at real native reactor/storage boundaries. This
//! module and all gate call sites are compiled only into the unit-test binary.
use super::*;
use std::{
    fs,
    io::{BufRead, BufReader, Read},
    process::Child,
};

const ROLE: &str = "SUBD_TEST_CRASH_ROLE";
const STAGE: &str = "SUBD_TEST_CRASH_STAGE";
const ROOT: &str = "SUBD_TEST_CRASH_ROOT";
const ID: &str = "SUBD_TEST_CRASH_ID";
const TEST: &str = "crash_tests::guardian_death_at_publication_barriers";
const WITNESS: &[u8] = b"sub-native-workload-executed";
const TAG: &str = "sub-crash-fixture";

pub(super) fn gate(stage: &str, pid: Option<u32>) {
    if matches!(std::env::var(ROLE).as_deref(), Ok("guardian"))
        && std::env::var(STAGE).is_ok_and(|selected| selected == stage)
    {
        println!("SUB_CRASH_GATE {stage} {}", pid.unwrap_or(0));
        io::stdout().flush().unwrap();
        // The parent owns the other end of this private gate. No timing
        // assumption: the reactor/storage worker cannot cross until released.
        let mut token = [0];
        io::stdin().read_exact(&mut token).unwrap();
        assert_eq!(token, *b"R");
    }
}

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(mut predicate: impl FnMut() -> bool, description: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !predicate() {
        assert!(Instant::now() < deadline, "{description}");
        thread::yield_now();
    }
}

fn workload() {
    let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join("executed"))
        .expect("a second execution must not overwrite the witness");
    file.write_all(WITNESS).unwrap();
    file.sync_all().unwrap();
    println!("{}", std::str::from_utf8(WITNESS).unwrap());
    io::stdout().flush().unwrap();
    if !matches!(std::env::var(STAGE).as_deref(), Ok("final_published")) {
        // Independent fail-safe, not a readiness mechanism. The test watches
        // this exact process and must see death long before this deadline.
        let deadline = Instant::now() + Duration::from_secs(120);
        while Instant::now() < deadline {
            thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
        }
        panic!("guardian crash did not terminate the workload");
    }
}

fn guardian_worker() {
    let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
    let id = std::env::var(ID).unwrap();
    let ns = Namespace::open(&root.join("state")).unwrap();
    let inc = hex::encode(random::<16>());
    let endpoint = sub_ipc::endpoint(&ns.root, &id, &inc);
    let session = ns
        .create(
            &id,
            inc,
            hex::encode(random::<32>()),
            endpoint,
            wall_ms(),
            test_artifact(),
        )
        .unwrap();
    let identity = Identity::from_manifest(&session.manifest).unwrap();
    let (control_tx, control_rx) = mpsc::sync_channel(1);
    let mut engine = Engine::new(identity, Some(session), false, control_rx, None);
    // The fixture does not use the ambient Cargo/CI environment. Passing it
    // wholesale can exceed the v1 object-key budget before START is accepted.
    let mut env = std::collections::BTreeMap::from([
        (ROLE.to_owned(), "workload".to_owned()),
        (ROOT.to_owned(), root.to_str().unwrap().to_owned()),
        (STAGE.to_owned(), std::env::var(STAGE).unwrap()),
    ]);
    if cfg!(windows) {
        env.insert("SystemRoot".into(), std::env::var("SystemRoot").unwrap());
    }
    let spec = json!({"executable":std::env::current_exe().unwrap(),
        "args":["--exact",TEST,"--nocapture"],"cwd":std::env::current_dir().unwrap(),
        "env":env.into_iter().collect::<Vec<_>>(),"containment":"group","stdin":"closed","stdout":"capture",
        "stderr":"capture","terminal":null,"deadline_ms":null,"idle_timeout_ms":null,
        "drain_timeout_ms":5000,"on_root_exit":"terminate_containment","limits":{},
        "credentials":"current","cgroup_dir":null,"overflow":"terminate",
        "output_bytes":1048576,"cancel_plan":[["kill",0]],"metadata":{"tag":TAG}});
    let request = Frame::json(
        START,
        1,
        1,
        json!({
            "op_id":hex::encode(random::<16>()),
            "spec_digest":digest(&serde_json::to_vec(&spec).unwrap()),"spec":spec
        }),
    );
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    engine.start_command(request, reply_tx);
    if engine.start.is_none() {
        let frames = reply_rx.try_recv().expect("rejected START must reply");
        panic!("crash guardian START rejected: {:?}", frames[0].value());
    }
    engine.run();
    drop((control_tx, reply_rx));
    panic!("guardian exited without reaching the selected crash gate");
}

#[test]
fn guardian_death_at_publication_barriers() {
    match std::env::var(ROLE).as_deref() {
        Ok("guardian") => return guardian_worker(),
        Ok("workload") => return workload(),
        _ => {}
    }
    for (stage, phase, outcome) in [
        ("starting_before", "prepared", "never_started"),
        ("starting_published", "starting", "outcome_unknown"),
        ("root_created", "starting", "outcome_unknown"),
        ("running_published", "running", "lost"),
        ("final_published", "finalized", "finished"),
    ] {
        let root = Scratch(
            std::env::temp_dir().join(format!("sub-crash-{}", hex::encode(random::<16>()))),
        );
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        }
        #[cfg(not(target_os = "linux"))]
        fs::create_dir(&root.0).unwrap();
        let id = hex::encode(random::<16>());
        let mut child = Process(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(ROLE, "guardian")
                .env(STAGE, stage)
                .env(ROOT, &root.0)
                .env(ID, &id)
                // Reproduce a large ambient build environment without altering
                // the parent test process or the actual workload environment.
                .envs((0..129).map(|n| (format!("SUBD_TEST_AMBIENT_{n}"), "unused")))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let out = child.0.stdout.take().unwrap();
        let (tx, rx) = mpsc::sync_channel(1);
        let reader = thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                if let Some((_, marker)) = line.split_once("SUB_CRASH_GATE ") {
                    let _ = tx.send(marker.to_owned());
                    break;
                }
                eprintln!("crash guardian: {line}");
            }
        });
        let marker = rx
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|e| panic!("crash gate {stage} not reached: {e}"));
        let (observed_stage, pid) = marker.split_once(' ').unwrap();
        assert_eq!(observed_stage, stage);
        let ns = Namespace::open_existing(&root.0.join("state")).unwrap();
        let (before, locked) = ns.inspect(&id).unwrap();
        assert_eq!(locked, "unreachable", "{stage}");
        assert_eq!(before.phase, phase, "{stage}");
        let expected_tags = if phase == "prepared" {
            std::collections::BTreeMap::new()
        } else {
            std::collections::BTreeMap::from([("tag".to_owned(), json!(TAG))])
        };
        assert_eq!(before.metadata, expected_tags, "{stage}");
        assert_eq!(
            ns.create(
                &id,
                hex::encode(random::<16>()),
                hex::encode(random::<32>()),
                before.endpoint.clone(),
                wall_ms(),
                test_artifact()
            )
            .err()
            .unwrap()
            .to_string(),
            "session_exists"
        );
        let executed = root.0.join("executed");
        let watch = if matches!(stage, "root_created" | "running_published") {
            let pid = if stage == "root_created" {
                pid.parse::<u32>().unwrap()
            } else {
                u32::try_from(before.snapshot["pid"].as_u64().unwrap()).unwrap()
            };
            let identity = sub_platform::identity(pid).unwrap();
            let watch = sub_platform::watch_identity(pid, &identity).unwrap();
            wait_for(
                || fs::read(&executed).is_ok_and(|bytes| bytes == WITNESS),
                "workload execution witness missing",
            );
            assert!(!watch.dead().unwrap());
            Some(watch)
        } else {
            assert_eq!(executed.exists(), stage == "final_published");
            None
        };
        // Kill the exact guardian child while the selected gate is held, not
        // a PID inferred from stale storage. No normal Drop/unwind can run.
        assert!(child.0.try_wait().unwrap().is_none());
        child.0.kill().unwrap();
        assert!(!child.0.wait().unwrap().success());
        reader.join().unwrap();
        if let Some(watch) = watch {
            wait_for(
                || watch.dead().unwrap(),
                "exact root survived guardian death",
            );
        }
        let (after, classification) = ns.inspect(&id).unwrap();
        assert_eq!(classification, outcome, "{stage}");
        assert_eq!(after.incarnation, before.incarnation);
        assert_eq!(after.phase, before.phase);
        assert_eq!(after.revision, before.revision);
        assert_eq!(after.snapshot, before.snapshot);
        assert_eq!(after.metadata, expected_tags, "{stage}");
        if stage == "final_published" {
            assert_eq!(
                after.snapshot["final"]["root_exit"],
                if cfg!(windows) {
                    json!(["windows_code", 0])
                } else {
                    json!(["code", 0])
                }
            );
            assert_eq!(after.snapshot["final"]["cleanup"][0], "confirmed");
            assert_eq!(after.snapshot["final"]["output_complete"], true);
            let session = ns.retained(&id).unwrap();
            let index = session.manifest.streams[&1].clone();
            let stdout = sub_spool::Channel::retained(1, session.output(), index.clone());
            let bytes = stdout.read(0, index.state.next as usize).unwrap();
            assert!(bytes.windows(WITNESS.len()).any(|b| b == WITNESS));
            drop(session);
            ns.forget(&id, &after.incarnation).unwrap();
        } else {
            assert!(after.snapshot["final"].is_null());
            assert_eq!(
                executed.exists(),
                matches!(stage, "root_created" | "running_published")
            );
            if phase == "prepared" {
                ns.forget(&id, &after.incarnation).unwrap();
            } else {
                // A dead root observation by the test harness is not a
                // durable cleanup proof for an unresolved containment.
                assert_eq!(
                    ns.forget(&id, &after.incarnation).unwrap_err().to_string(),
                    "not_finalized"
                );
                assert!(ns.load(&id).is_ok());
            }
        }
    }
}
