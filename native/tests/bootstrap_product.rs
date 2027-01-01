//! Q09 is compiled independently into each product's actual Session module,
//! for full and lean feature closures. Both products compile the same session assembly.
//! The separate reader executable supplies the child-side observations.
use super::*;
use futures_util::FutureExt;
use std::{
    future::poll_fn,
    io::Write,
    path::{Path, PathBuf},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use sub_core::{
    lifecycle::{CleanupState, Population},
    owner::Acquisition,
};
use sub_custody::bootstrap::{Delivery, Failure};
use sub_wire::spec::digest;

const INPUT: &str = "SUB_FOUNDATION_PRODUCT_BOOTSTRAP_INPUT";
macro_rules! require {
    ($condition:expr, $message:expr) => {
        if !$condition {
            return Err(io::Error::other($message));
        }
    };
}

#[derive(Default)]
struct Capture(Vec<Bytes>);
impl Sink<Bytes> for Capture {
    type Error = io::Error;
    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn start_send(mut self: Pin<&mut Self>, bytes: Bytes) -> io::Result<()> {
        if self.0.len() == 32 {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        self.0.push(bytes);
        Ok(())
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
type Peer = Attachment<futures_util::stream::Pending<io::Result<Bytes>>, Capture>;

fn text<'a>(config: &'a Value, key: &str) -> io::Result<&'a str> {
    config[key]
        .as_str()
        .ok_or_else(|| io::Error::other("closed bootstrap input"))
}
fn write(path: &Path, value: &Value) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    require!(bytes.len() <= 1_048_576, "bootstrap report bound");
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?;
    file.write_all(&bytes)?;
    file.sync_all()
}
fn input() -> io::Result<Value> {
    let path = std::env::var_os(INPUT)
        .ok_or_else(|| io::Error::other("missing pinned Q09 product input"))?;
    let bytes = std::fs::read(path)?;
    require!(bytes.len() <= 65_536, "product input bound");
    let value = sub_wire::parse_control(&bytes, 65_536, 32)?;
    let keys = value
        .as_object()
        .ok_or_else(|| io::Error::other("input object"))?;
    require!(
        keys.len() == 9
            && [
                "schema",
                "target",
                "source_identity",
                "seed",
                "fixture",
                "work",
                "output",
                "product",
                "variant"
            ]
            .iter()
            .all(|key| keys.contains_key(*key)),
        "closed product input fields"
    );
    require!(
        value["schema"] == "sub.foundation.bootstrap-product-input/1",
        "product input schema"
    );
    require!(
        value["product"] == env!("CARGO_PKG_NAME"),
        "product identity"
    );
    require!(
        value["variant"]
            == if cfg!(feature = "managed") {
                "full"
            } else {
                "lean"
            },
        "feature closure"
    );
    let fixture = value["fixture"]["path"]
        .as_str()
        .ok_or_else(|| io::Error::other("reader pin"))?;
    require!(Path::new(fixture).is_absolute(), "absolute reader");
    let bytes = std::fs::read(fixture)?;
    require!(
        value["fixture"]["bytes"] == bytes.len() && value["fixture"]["sha256"] == digest(&bytes),
        "actual reader bytes"
    );
    Ok(value)
}
fn request(owner: &Session, kind: u8, sequence: u64, value: &Value) -> io::Result<Frame> {
    Frame::decode(Frame::encode_context(
        kind,
        sequence,
        owner.epoch,
        owner.subject(),
        &serde_json::to_vec(value).map_err(io::Error::other)?,
        &[1; 48],
    )?)
}
fn spec(config: &Value, path: &Path, payload: Option<&[u8]>, mode: &str) -> io::Result<Value> {
    let mut environment = Vec::new();
    if let Ok(root) = std::env::var("SystemRoot") {
        environment.push(("SystemRoot", root));
    }
    let args = if payload.is_none() {
        vec!["absent".to_owned(), path.to_string_lossy().into_owned()]
    } else {
        vec![
            "read".to_owned(),
            path.to_string_lossy().into_owned(),
            format!("{}.ready", path.display()),
        ]
    };
    let executable = if mode == "create-failure" {
        Path::new(text(config, "work")?)
            .join("absent-executable")
            .to_string_lossy()
            .into_owned()
    } else {
        config["fixture"]["path"]
            .as_str()
            .ok_or_else(|| io::Error::other("fixture path"))?
            .to_owned()
    };
    Ok(
        json!({"executable":executable,"args":args,"cwd":text(config,"work")?,"env":environment,
        "containment":if cfg!(windows) {"strong"} else {"root"}, "stdin":"closed","stdout":"discard","stderr":"discard",
        "bootstrap":payload.map(|bytes| json!({"bytes_hex":bytes.iter().map(|byte|format!("{byte:02x}")).collect::<String>()})),
        "deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":1000,"required_capabilities":[],
        "overflow":"block","output_bytes":0,"retention_ms":60_000,"cancel_plan":[["kill",0]]}),
    )
}
fn start(owner: &Session, value: &Value, operation: &str, sequence: u64) -> io::Result<Frame> {
    request(
        owner,
        START,
        sequence,
        &json!({"op_id":operation,"spec_digest":digest(&serde_json::to_vec(value)?),"spec":value}),
    )
}
async fn flush(peer: &mut Peer, sequence: u64) -> io::Result<Frame> {
    loop {
        if let Some(index) = peer.out.0.iter().position(|packet| {
            Frame::decode(packet.clone()).is_ok_and(|frame| frame.request == sequence)
        }) {
            return Frame::decode(peer.out.0.remove(index));
        }
        poll_fn(|cx| peer.tx.poll(cx, &mut peer.out)).await?;
    }
}
async fn settle(owner: &mut Session, peer: &mut Peer) -> io::Result<Value> {
    let mut receipt = None;
    while owner.final_result.is_none() || receipt.is_none() {
        step(owner, Some(&mut *peer))
            .await
            .map_err(io::Error::from)?;
        for bytes in peer.out.0.drain(..) {
            let frame = Frame::decode(bytes)?;
            if frame.request == 2 {
                require!(receipt.is_none(), "second START receipt");
                receipt = Some(frame.value()?.clone());
            }
        }
    }
    receipt.ok_or_else(|| io::Error::other("missing original START receipt"))
}

async fn history(
    config: &Value,
    label: &str,
    payload: Option<Vec<u8>>,
    mode: &str,
) -> io::Result<Value> {
    let path = Path::new(text(config, "work")?).join(format!("{label}.payload"));
    let mut owner = Session::new(
        ["11".repeat(16), "22".repeat(16), "33".repeat(16)],
        crate::startup::capabilities,
    )?;
    let mut peer = owner.attach(1, futures_util::stream::pending(), Capture::default(), 1)?;
    let value = spec(config, &path, payload.as_deref(), mode)?;
    let original = start(&owner, &value, &"44".repeat(16), 2)?;
    let admitted = dispatch(&mut owner, &mut peer, &original)
        .map_err(io::Error::from)?
        .ok_or_else(|| io::Error::other("original START not admitted"))?;
    require!(owner.register(admitted), "one original admission");
    let original_end = tokio::time::Instant::now()
        + Duration::from_secs(if mode == "expiry" || mode == "late-vm-check" {
            2
        } else {
            10
        });
    owner.acquisition_at = Some(original_end);
    let mut control_thread = None;
    let result = std::panic::AssertUnwindSafe(async {
        let acquisition = if mode == "late-vm-check" {
            let (entered,entry) = std::sync::mpsc::sync_channel(1);
            let (release,released) = std::sync::mpsc::sync_channel(1);
            control_thread = Some(std::thread::spawn(move || -> io::Result<()> {
                entry.recv_timeout(Duration::from_secs(5)).map_err(io::Error::other)?;
                let timer = tokio::runtime::Builder::new_current_thread().enable_time().build()?;
                timer.block_on(async { tokio::time::sleep_until(original_end).await });
                release.send(()).map_err(io::Error::other)
            }));
            owner.acquire_with(prepare_interaction,move || {
                entered.send(()).map_err(io::Error::other)?;
                released.recv_timeout(Duration::from_secs(5)).map_err(io::Error::other)
            }).await
        } else { owner.acquire().await };
        if mode == "late-vm-check" {
            require!(acquisition.as_ref().is_err_and(|error|error.kind() == io::ErrorKind::TimedOut) &&
                owner.policy.acquisition() == Acquisition::Refused, "late original VM check entered the launch permit");
            require!(owner.root().is_none() && owner.bootstrap.is_none() && !path.exists(), "late original check created a workload");
            return Ok(json!({"label":label,"original_end_rechecked_after_entered_vm_check":true,
                "pre_create_refusal":true,"creates":0,"original_controller_joined":true}));
        }
        if mode == "create-failure" {
            require!(acquisition.is_err() && owner.policy.acquisition() == Acquisition::NoExecution, "OS create refusal evidence");
            require!(owner.root().is_none() && owner.bootstrap.is_none() && owner.bootstrap_info.is_none(), "no original resource escaped failed create");
            require!(!path.exists(), "failed create executed child");
            return Ok(json!({"label":label,"no_execution":true,"bootstrap_disposed_before_return":true,"creates":0}));
        }
        acquisition?;
        let pid = owner.root().ok_or_else(|| io::Error::other("Root not committed"))?.pid()?;
        let original_root = owner.root().unwrap() as *const sub_custody::Root;
        require!(owner.pid == Some(pid) && owner.policy.acquisition() == Acquisition::Acquired, "original Root evidence");
        #[cfg(feature = "managed")]
        require!(owner.engine.is_none() && owner.data.is_none(), "bootstrap allocated managed resources");
        let mut gate = None;
        if payload.is_some() {
            let writer = owner.bootstrap.as_mut().ok_or_else(|| io::Error::other("writer not committed beside Root"))?;
            require!(writer.written() == 0 && writer.outcome() == Delivery::Pending, "payload written before Root commit");
            let held = writer.hold_delivery()?;
            require!(poll_fn(|cx| Poll::Ready(writer.poll(cx).is_pending())).await && held.entered(), "original delivery barrier not entered");
            gate = Some(held);
        }
        publish_start(&owner, &mut peer, &original)?;
        if payload.is_some() {
            require!(peer.pending_start.is_some(), "START was published before bootstrap disposition");
            require!(peer.pending_start.as_ref().unwrap().payload() == b"{}", "pending correlation retained secret-bearing START");
            let ping = request(&owner, PING, 3, &json!({"probe":"protected-before-bootstrap-release"}))?;
            require!(dispatch(&mut owner, &mut peer, &ping).map_err(io::Error::from)?.is_none(), "PING attempted acquisition");
            let pong = flush(&mut peer, 3).await?;
            require!(pong.kind == PONG && pong.value()? == ping.value()?, "protected PONG correlation");
            require!(peer.pending_start.is_some() && owner.bootstrap_pending(), "control response substituted for START");
            require!(owner.bootstrap.as_ref().unwrap().written() == 0 && !gate.as_ref().unwrap().released(), "writer released before protected progress");
        }
        let before = owner.snapshot();
        require!(before["interaction"]["resources"].as_object().is_some_and(|resources|
            resources.values().all(|count| count.as_u64() == Some(0))), "custody bootstrap has managed resource charge");
        if mode == "cancel" {
            let stop = request(&owner, CANCEL, 4, &json!({"scope":"containment"}))?;
            require!(dispatch(&mut owner, &mut peer, &stop).map_err(io::Error::from)?.is_none(), "stop created root");
            let accepted = flush(&mut peer, 4).await?;
            require!(accepted.value()?["status"] == "ok" && !gate.as_ref().unwrap().released(), "stop receipt did not precede barrier release");
            require!(owner.root().unwrap().pid()? == pid, "accepted cancellation changed original Root");
        } else if mode == "expiry" {
            require!(tokio::time::Instant::now() < original_end, "original end expired before held history entered");
            tokio::time::sleep_until(original_end).await;
            tokio::time::timeout(Duration::from_secs(5),async {
                while owner.failure.is_none() {
                    step(&mut owner,Some(&mut peer)).await.map_err(io::Error::from)?;
                }
                Ok::<(),io::Error>(())
            }).await??;
            require!(owner.bootstrap.as_ref().unwrap().outcome() == Delivery::Failed(Failure::Deadline), "original end was refreshed");
            require!(owner.failure == Some(("bootstrap_failed", "acquired")), "product owner did not classify original deadline");
        }
        if let Some(gate) = &gate { gate.release(); }
        let receipt = tokio::time::timeout(Duration::from_secs(12), settle(&mut owner, &mut peer)).await??;
        require!(owner.pid == Some(pid) && owner.status.is_some(), "original root wait not observed");
        require!(owner.cleanup_state() == CleanupState::Confirmed && owner.root().unwrap().population()? == Population::Empty,
            "original scope cleanup not observed");
        if let Some(writer) = &mut owner.bootstrap { tokio::time::timeout(Duration::from_secs(5), poll_fn(|cx| writer.poll_retired(cx))).await??; }
        let success = mode == "valid";
        require!(owner.status.unwrap().success() == success, "original reader exit disposition");
        if success {
            require!(receipt["status"] == "ok", "successful START receipt");
            let expected = payload.as_deref().unwrap_or(b"no-bootstrap");
            require!(std::fs::read(&path)? == expected, "public native record differs from exact opaque bytes");
        } else {
            require!(receipt["error"]["code"] == "bootstrap_failed" && receipt["error"]["detail"]["outcome"] == "acquired", "post-create failure relabeled pre-effect");
            require!(!path.exists(), "cancelled delivery published application payload");
        }
        let after = owner.snapshot();
        if let Some(payload) = &payload {
            require!(after["bootstrap"]["bytes"] == payload.len() && after["bootstrap"]["sha256"] == digest(payload), "metadata not derived from actual bytes");
            let encoded = payload.iter().map(|byte|format!("{byte:02x}")).collect::<String>();
            if encoded.len() >= 8 {
                require!(!serde_json::to_string(&after)?.contains(&encoded) && !serde_json::to_string(&receipt)?.contains(&encoded), "bootstrap secret in product observations");
            }
        }
        let duplicate = start(&owner, &value, &"44".repeat(16), 5)?;
        require!(dispatch(&mut owner, &mut peer, &duplicate).map_err(io::Error::from)?.is_none(), "duplicate START permitted another create");
        let cached = flush(&mut peer, 5).await?;
        require!(cached.value()?["status"] == receipt["status"] && owner.pid == Some(pid) &&
            std::ptr::eq(owner.root().unwrap(),original_root), "duplicate did not retain original disposition");
        let inventory = if success { Some(serde_json::from_slice::<Value>(&std::fs::read(format!("{}.inheritance.json", path.display()))?)?) } else { None };
        if let Some(inventory) = &inventory { require!(inventory["exact"] == true, "inherited object inventory failed"); }
        Ok(json!({"label":label,"original_pid":pid,"root_committed_before_first_write":true,
            "protected_control_before_release":payload.is_some(),"original_end_preserved":mode == "expiry",
            "original_wait":true,"original_scope_empty":true,"original_writer_retired":true,
            "same_operation_no_second_create":true,"start_receipt":receipt,"snapshot":after,"inheritance":inventory}))
    }).catch_unwind().await.unwrap_or_else(|_|Err(io::Error::other("original product assertion panicked")));
    if result.is_err() && (owner.root().is_some() || owner.bootstrap.is_some()) {
        let cleanup =
            std::panic::AssertUnwindSafe(finish_owner(&mut owner, Termination::SpawnError))
                .catch_unwind()
                .await;
        if cleanup.is_err() {
            std::future::pending::<()>().await;
        }
        if owner.bootstrap.is_some()
            || owner.root().is_some_and(|root| {
                owner.status.is_none()
                    || owner.cleanup_state() != CleanupState::Confirmed
                    || !matches!(root.population(), Ok(Population::Empty))
            })
        {
            let _ = write(
                &Path::new(text(config, "work")?).join(format!("{label}.unresolved.json")),
                &json!({"original_pid":owner.pid,"state":"original_scope_unresolved"}),
            );
            std::future::pending::<()>().await;
        }
    }
    // Failure cleanup starts before joining the timing fixture; an unexpected
    // acquired Root cannot remain live merely because its controller is late.
    let controller = control_thread
        .map(|thread| {
            thread
                .join()
                .map_err(|_| io::Error::other("original deadline controller panicked"))
        })
        .transpose()
        .and_then(|outcome| outcome.transpose());
    let _ = controller?;
    result
}

async fn grammar(config: &Value) -> io::Result<Vec<Value>> {
    let path = Path::new(text(config, "work")?).join("malformed-must-not-exist");
    let base = spec(config, &path, Some(&[0, 255]), "valid")?;
    let mut cases = Vec::new();
    for (label, bootstrap) in [
        ("uppercase", json!({"bytes_hex":"FF"})),
        ("odd", json!({"bytes_hex":"0"})),
        ("nonhex", json!({"bytes_hex":"zz"})),
        ("unknown", json!({"bytes_hex":"00","extra":true})),
    ] {
        let mut value = base.clone();
        value["bootstrap"] = bootstrap;
        cases.push((label, serde_json::to_string(&value)?));
    }
    let raw = serde_json::to_string(&base)?;
    cases.push((
        "duplicate",
        raw.replacen("\"bytes_hex\":", "\"bytes_hex\":\"00\",\"bytes_hex\":", 1),
    ));
    let mut large = base.clone();
    large["bootstrap"] = json!({"bytes_hex":"00".repeat(4097)});
    cases.push(("oversized", serde_json::to_string(&large)?));
    let mut aggregate = base.clone();
    aggregate["env"] = json!([["LARGE", "x".repeat(245_504)]]);
    cases.push(("aggregate", serde_json::to_string(&aggregate)?));
    for (label, name) in [
        ("reserved_fd", "SUB_BOOTSTRAP_FD"),
        ("reserved_handle", "SUB_BOOTSTRAP_HANDLE"),
        (
            "windows_alias",
            if cfg!(windows) {
                "Sub_Bootstrap_Handle"
            } else {
                "SUB_BOOTSTRAP_HANDLE"
            },
        ),
    ] {
        let mut value = base.clone();
        value["env"] = json!([[name, "7"]]);
        cases.push((label, serde_json::to_string(&value)?));
    }
    let mut rows = Vec::new();
    for (label, raw) in cases {
        let mut owner = Session::new(
            ["11".repeat(16), "22".repeat(16), "33".repeat(16)],
            crate::startup::capabilities,
        )?;
        let mut peer = owner.attach(1, futures_util::stream::pending(), Capture::default(), 1)?;
        let envelope = format!(
            "{{\"op_id\":\"{}\",\"spec_digest\":\"{}\",\"spec\":{raw}}}",
            "44".repeat(16),
            digest(raw.as_bytes())
        );
        match Frame::encode_context(
            START,
            2,
            owner.epoch,
            owner.subject(),
            envelope.as_bytes(),
            &[1; 48],
        )
        .and_then(Frame::decode)
        {
            Err(_) => {}
            Ok(frame) => {
                require!(
                    dispatch(&mut owner, &mut peer, &frame)
                        .map_err(io::Error::from)?
                        .is_none(),
                    "malformed START reached admission"
                );
                let reply = flush(&mut peer, 2).await?;
                require!(
                    reply.value()?["error"]["code"] == "invalid_spec",
                    "malformed START not typed invalid_spec"
                );
            }
        }
        require!(
            owner.root().is_none() && owner.bootstrap.is_none() && owner.admitted_spec.is_none(),
            "malformed intent allocated custody"
        );
        require!(!path.exists(), "malformed intent executed reader");
        rows.push(json!({"case":label,"pre_create_refusal":true,"creates":0,
            "case_insensitive_alias_on_native_windows":label == "windows_alias" && cfg!(windows)}));
    }
    Ok(rows)
}

#[test]
#[ignore = "Q09 supplies independently built/signed native reader and actual target input"]
fn product_histories() -> io::Result<()> {
    let config = input()?;
    let work = PathBuf::from(text(&config, "work")?);
    require!(work.is_absolute(), "absolute fresh product workspace");
    std::fs::create_dir(&work)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut cases = Vec::new();
    for (label, bytes) in [
        ("null", None),
        ("empty", Some(vec![])),
        ("opaque", Some(vec![0, 255, 0, 128])),
        ("maximum", Some(vec![0x5b; 4096])),
    ] {
        cases.push(runtime.block_on(history(&config, label, bytes, "valid"))?);
    }
    for mode in ["cancel", "expiry", "late-vm-check", "create-failure"] {
        cases.push(runtime.block_on(history(&config, mode, Some(vec![0x57; 4096]), mode))?);
    }
    let grammar = runtime.block_on(grammar(&config))?;
    write(
        Path::new(text(&config, "output")?),
        &json!({"schema":"sub.foundation.bootstrap-product/1",
        "owner_pid":std::process::id(),"target":config["target"],"source_identity":config["source_identity"],
        "seed":config["seed"],"fixture":config["fixture"],"product":config["product"],"variant":config["variant"],
        "cases":cases,"grammar":grammar,"cleanup":"complete"}),
    )
}
