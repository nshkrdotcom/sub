//! Canonical Q09 owner. Every report follows independent child observations,
//! original Root wait and original bootstrap writer/callback retirement.
use super::*;
use crate::{CommandInput, PreparedChildIo, PreparedLaunch};
use futures_util::FutureExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    future::poll_fn,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Barrier},
};
#[path = "../../../examples/support/child.rs"]
mod child;
#[path = "../../../examples/support/marker.rs"]
mod marker;
const INPUT: &str = "SUB_FOUNDATION_BOOTSTRAP_INPUT";
macro_rules! require {
    ($condition:expr, $message:expr) => {
        if !$condition {
            return Err(error($message));
        }
    };
}

fn error(message: &str) -> io::Error {
    io::Error::other(message)
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn input() -> io::Result<Value> {
    let path =
        PathBuf::from(std::env::var_os(INPUT).ok_or_else(|| error("missing pinned Q09 input"))?);
    let bytes = std::fs::read(path)?;
    if bytes.len() > 65_536 {
        return Err(error("Q09 input bound"));
    }
    let value: Value = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    let object = value.as_object().ok_or_else(|| error("Q09 input object"))?;
    assert_eq!(object.len(), 7);
    for key in [
        "schema",
        "target",
        "source_identity",
        "seed",
        "fixture",
        "work",
        "output",
    ] {
        assert!(object.contains_key(key));
    }
    assert_eq!(value["schema"], "sub.foundation.bootstrap-input/1");
    let fixture = Path::new(
        value["fixture"]["path"]
            .as_str()
            .ok_or_else(|| error("fixture path"))?,
    );
    assert!(fixture.is_absolute());
    let bytes = std::fs::read(fixture)?;
    assert_eq!(value["fixture"]["bytes"], bytes.len());
    assert_eq!(value["fixture"]["sha256"], hash(&bytes));
    Ok(value)
}
fn runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}
fn write_json(path: &Path, value: &Value) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    assert!(bytes.len() <= 1_048_576);
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?;
    file.write_all(&bytes)?;
    file.sync_all()
}

// `record` overrides belong only to this test module and inject malformed wire
// bytes after preparation. Production prepare() still refuses >4096 payloads.
async fn original_case(
    config: &Value,
    label: &str,
    payload: Vec<u8>,
    record: Option<Vec<u8>>,
    mode: &str,
    launch_barrier: Option<Arc<Barrier>>,
) -> io::Result<Value> {
    let work = Path::new(config["work"].as_str().ok_or_else(|| error("work"))?);
    let fixture = config["fixture"]["path"]
        .as_str()
        .ok_or_else(|| error("fixture"))?;
    let report = work.join(format!("{label}.payload"));
    let ready = work.join(format!("{label}.ready"));
    let gate = work.join(format!("{label}.gate"));
    let end = Instant::now() + Duration::from_secs(if mode == "unread-expiry" { 5 } else { 15 });
    let PreparedBootstrap { child, mut writer } = prepare(&payload, end).await?;
    #[cfg(target_os = "linux")]
    let inherited = {
        let raw = child.descriptor();
        assert!(raw >= 3);
        let flags = unsafe { libc::fcntl(raw, libc::F_GETFD) };
        assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
        raw as u64
    };
    #[cfg(windows)]
    let inherited = {
        use std::os::windows::io::AsRawHandle;
        let raw = child.0.as_raw_handle();
        let mut flags = 0;
        assert_ne!(
            unsafe { windows_sys::Win32::Foundation::GetHandleInformation(raw, &mut flags) },
            0
        );
        assert_eq!(
            flags & windows_sys::Win32::Foundation::HANDLE_FLAG_INHERIT,
            0
        );
        raw as usize as u64
    };
    if let Some(record) = &record {
        writer.record = record.clone();
    }
    let record_size = writer.record.len();
    let first_prefix = writer.record[..2].to_vec();
    let mut environment = BTreeMap::new();
    if let Ok(value) = std::env::var("SystemRoot") {
        environment.insert("SystemRoot".into(), value);
    }
    let reader_mode = if mode == "close" {
        "close"
    } else if mode == "mid-close" {
        "mid-close"
    } else if mode == "partial" || mode == "unread-expiry" {
        "gated"
    } else {
        "descendant"
    };
    let mut args = vec![
        reader_mode.to_owned(),
        report.to_string_lossy().into_owned(),
    ];
    if mode != "close" {
        args.push(ready.to_string_lossy().into_owned());
    }
    if mode == "partial" || mode == "unread-expiry" {
        args.push(gate.to_string_lossy().into_owned());
    }
    let mut io = PreparedChildIo::null()?;
    io.bootstrap = Some(child);
    let prepared = PreparedLaunch::new(
        CommandInput {
            executable: fixture,
            args: &args,
            cwd: work.to_str().ok_or_else(|| error("cwd"))?,
            env: &environment,
            group: false,
        },
        io,
    )?;
    if let Some(barrier) = launch_barrier {
        barrier.wait();
    }
    let mut root = prepared.launch()?;
    let pid = root.pid().unwrap_or(0);
    let outcome = std::panic::AssertUnwindSafe(async {
        require!(pid > 0, "original process identity missing");
        let mut pending_held = false;
        if mode == "close" {
            require!(tokio::time::timeout_at(end, root.wait()).await??.success(), "early-close reader exit");
            require!(std::fs::read(&report)? == b"reader-closed", "early-close receipt");
        } else {
            marker::wait(&ready, 5, Duration::from_secs(5))?;
            require!(std::fs::read(&ready)? == b"ready", "original reader admission marker");
            require!(root.try_wait()?.is_none(), "independent reader was not held before delivery");
        }
        if mode == "cancel" {
            writer.cancel();
        } else if mode == "partial" || mode == "unread-expiry" {
            #[cfg(target_os = "linux")]
            {
                use std::os::fd::AsRawFd;
                let fd = writer.endpoint.as_ref().ok_or_else(|| error("missing original writer"))?.as_raw_fd();
                require!(unsafe { libc::fcntl(fd, libc::F_SETPIPE_SZ, 4096) } >= 4096, "partial pipe capacity");
                writer.acquired(Instant::now());
                require!(poll_fn(|cx| Poll::Ready(writer.poll(cx).is_pending())).await, "original write pending");
                require!(writer.written() > 0 && writer.written() < writer.record.len(), "actual partial original prefix");
                pending_held = true;
                if mode == "unread-expiry" {
                    tokio::time::sleep_until(end).await;
                    require!(poll_fn(|cx| writer.poll(cx)).await == Delivery::Failed(Failure::Deadline), "original unread writer deadline");
                } else { writer.cancel(); }
            }
            #[cfg(windows)]
            {
                let barrier = writer.endpoint.as_mut().ok_or_else(|| error("missing original writer"))?.hold_write_completion()?;
                writer.acquired(Instant::now());
                require!(poll_fn(|cx| Poll::Ready(writer.poll(cx).is_pending())).await, "original write pending");
                barrier.entered(Duration::from_secs(5))?;
                if mode == "unread-expiry" {
                    tokio::time::sleep_until(end).await;
                    require!(poll_fn(|cx| writer.poll(cx)).await == Delivery::Failed(Failure::Deadline), "original held callback deadline");
                } else { writer.cancel(); }
                require!(poll_fn(|cx| Poll::Ready(writer.poll_retired(cx).is_pending())).await, "original callback still held");
                pending_held = true;
                barrier.release();
                require!(!barrier.failed(), "original callback barrier failed");
            }
        } else {
            #[cfg(target_os = "linux")]
            if mode == "mid-close" {
                use std::os::fd::AsRawFd;
                let fd = writer.endpoint.as_ref().ok_or_else(|| error("missing original writer"))?.as_raw_fd();
                require!(unsafe { libc::fcntl(fd, libc::F_SETPIPE_SZ, 4096) } >= 4096, "mid-record pipe capacity");
            }
            writer.acquired(Instant::now());
            let delivered = tokio::time::timeout_at(end, poll_fn(|cx| writer.poll(cx))).await?;
            if mode == "close" {
                require!(matches!(delivered, Delivery::Failed(Failure::Closed | Failure::Io)), "closed reader was not diagnosed");
            } else if mode == "malformed" || mode == "mid-close" {
                require!(matches!(delivered, Delivery::Complete | Delivery::Failed(Failure::Closed | Failure::Io)), "malformed original delivery");
                #[cfg(target_os = "linux")]
                if mode == "mid-close" {
                    require!(writer.written() > 0 && writer.written() < record_size, "mid-record close lost original written prefix");
                    require!(matches!(delivered, Delivery::Failed(Failure::Closed | Failure::Io)), "partial record was reported complete");
                }
            } else {
                require!(delivered == Delivery::Complete, "valid bootstrap delivery failed");
            }
        }
        let original_delivery = writer.outcome();
        let written = writer.written();
        // Cleanup observation has its own bounded test budget; this does not
        // refresh the original delivery end or change its frozen disposition.
        let cleanup_end = if mode == "unread-expiry" { Instant::now()+Duration::from_secs(5) } else { end };
        tokio::time::timeout_at(cleanup_end, poll_fn(|cx| writer.poll_retired(cx))).await??;
        require!(!writer.retiring(), "original writer did not physically retire");
        if mode == "partial" || mode == "unread-expiry" { std::fs::write(&gate, b"release")?; }
        let status = tokio::time::timeout_at(cleanup_end, root.wait()).await??;
        let expected_success = mode == "valid" || mode == "close" || mode == "mid-close" ||
            (cfg!(windows) && (mode == "partial" || mode == "unread-expiry"));
        require!(status.success() == expected_success, "unexpected original reader status");
        if mode == "valid" || (cfg!(windows) && (mode == "partial" || mode == "unread-expiry")) {
            require!(std::fs::read(&report)? == payload, "independent reader bytes differ");
        } else if mode == "mid-close" {
            require!(std::fs::read(&report)? == first_prefix, "child did not close after the exact original prefix");
        } else if mode != "close" {
            require!(!report.exists(), "malformed/cancelled record published an application payload");
        }
        require!(root.population()? == sub_core::lifecycle::Population::Empty, "original scope still populated");
        require!(writer.outcome() == original_delivery, "late completion revised delivery");
        require!(writer.written() == written, "late completion revised logical prefix");
        let inventory: Value = serde_json::from_slice(&std::fs::read(format!("{}.inheritance.json", report.display()))?).map_err(io::Error::other)?;
        require!(inventory["schema"] == "sub.fixture.inheritance/1" && inventory["exact"] == true &&
            inventory["enumeration_resource_closed"] == true, "exact inherited object enumeration");
        require!(inventory["environment_after_locator_removal"].get(FD_ENV).is_none() &&
            inventory["environment_after_locator_removal"].get(HANDLE_ENV).is_none(), "reader locator escaped bootstrap reader");
        Ok::<_, io::Error>(json!({"label":label, "mode":mode, "original_pid":pid,
            "inherited_parent_locator":inherited, "record_bytes":payload.len(), "payload_sha256":hash(&payload),
            "written_prefix":written, "delivery":format!("{original_delivery:?}"),
            "pending_operation_held":pending_held, "closed_mid_record_prefix":if mode == "mid-close" { 2 } else { 0 }, "root_exit":status.code(),
            "independent_descendant_locator_absent":mode != "close", "inheritance":inventory,
            "original_root_wait":true, "original_writer_retired":true, "original_scope_empty":true}))
    }).catch_unwind().await.unwrap_or_else(|_|Err(error("original factory assertion panicked")));
    if let Err(ref failure) = outcome {
        writer.cancel();
        let _ = root.terminate();
        let waited = tokio::time::timeout(Duration::from_secs(5), root.wait()).await;
        let disposed = tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| writer.poll_retired(cx)),
        )
        .await;
        if !matches!(waited, Ok(Ok(_)))
            || !matches!(disposed, Ok(Ok(())))
            || !matches!(
                root.population(),
                Ok(sub_core::lifecycle::Population::Empty)
            )
        {
            let _ = write_json(
                &work.join(format!("{label}.unresolved.json")),
                &json!({
                "original_pid":pid, "failure":failure.to_string(), "state":"original_cleanup_unresolved"}),
            );
            // Keep the exact Root and callback storage. The outer command's
            // original timeout reports failure and fences admission; it cannot
            // turn this pending original scope into a new case or success.
            std::future::pending::<()>().await;
        }
    }
    outcome
}

#[test]
#[ignore = "source-owned Q09 supplies actual separately built/signed reader and closed input"]
fn bootstrap_histories() -> io::Result<()> {
    let config = input()?;
    let work = Path::new(config["work"].as_str().ok_or_else(|| error("work"))?);
    std::fs::create_dir(work)?;
    let mut rows = Vec::new();
    for length in [0, 1, MAX_PAYLOAD] {
        rows.push(runtime()?.block_on(original_case(
            &config,
            &format!("valid-{length}"),
            vec![0x31; length],
            None,
            "valid",
            None,
        ))?);
    }
    let barrier = Arc::new(Barrier::new(4));
    let concurrent: io::Result<Vec<Value>> = std::thread::scope(|scope| {
        let mut joins = Vec::new();
        for ordinal in 0..4 {
            let config = &config;
            let barrier = barrier.clone();
            joins.push(scope.spawn(move || {
                runtime()?.block_on(original_case(
                    config,
                    &format!("concurrent-{ordinal}"),
                    vec![0x41 + ordinal; MAX_PAYLOAD],
                    None,
                    "valid",
                    Some(barrier),
                ))
            }));
        }
        joins
            .into_iter()
            .map(|join| {
                join.join()
                    .map_err(|_| error("original bootstrap creator panicked"))?
            })
            .collect()
    });
    rows.extend(concurrent?);
    for (label, bytes) in [
        (
            "oversize",
            [4097_u32.to_be_bytes().as_slice(), &[0; 4097]].concat(),
        ),
        ("truncated", vec![0, 0, 0, 4, 1, 2]),
        ("trailing", vec![0, 0, 0, 1, 1, 2]),
    ] {
        rows.push(runtime()?.block_on(original_case(
            &config,
            label,
            vec![1],
            Some(bytes),
            "malformed",
            None,
        ))?);
    }
    rows.push(runtime()?.block_on(original_case(
        &config,
        "early-close",
        vec![0x33; MAX_PAYLOAD],
        None,
        "close",
        None,
    ))?);
    rows.push(runtime()?.block_on(original_case(
        &config,
        "close-midrecord",
        vec![0x36; MAX_PAYLOAD],
        None,
        "mid-close",
        None,
    ))?);
    rows.push(runtime()?.block_on(original_case(
        &config,
        "cancel-before-write",
        vec![0x34; MAX_PAYLOAD],
        None,
        "cancel",
        None,
    ))?);
    rows.push(runtime()?.block_on(original_case(
        &config,
        "original-pending-operation",
        vec![0x35; MAX_PAYLOAD],
        None,
        "partial",
        None,
    ))?);
    rows.push(runtime()?.block_on(original_case(
        &config,
        "original-deadline-held-reader",
        vec![0x37; MAX_PAYLOAD],
        None,
        "unread-expiry",
        None,
    ))?);
    let mut closed = Vec::new();
    for mask in 0..8 {
        let output = child::run(
            std::process::Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "bootstrap::foundation::closed_standard_launch",
                    "--ignored",
                    "--nocapture",
                ])
                .env("SUB_FOUNDATION_CLOSED_MASK", mask.to_string()),
            Duration::from_secs(25),
        )?;
        assert!(
            output.status.success(),
            "closed-stdio mask {mask}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value =
            serde_json::from_slice(&std::fs::read(work.join(format!("closed-{mask}.json")))?)
                .map_err(io::Error::other)?;
        assert_eq!(report["mask"], mask);
        closed.push(report);
    }
    let refused = runtime()?
        .block_on(prepare(
            &vec![0; MAX_PAYLOAD + 1],
            Instant::now() + Duration::from_secs(1),
        ))
        .is_err();
    assert!(refused);
    let report = json!({"schema":"sub.foundation.bootstrap-native/1", "owner_pid":std::process::id(), "target":config["target"],
        "source_identity":config["source_identity"], "seed":config["seed"], "fixture":config["fixture"],
        "cases":rows, "closed_stdio":closed, "oversize_refused_before_prepare":refused,
        "concurrent_original_creators_joined":4, "cleanup":"complete"});
    write_json(
        Path::new(config["output"].as_str().ok_or_else(|| error("output"))?),
        &report,
    )
}

#[test]
#[ignore = "invoked only by the Q09 owner in an isolated original native process"]
fn closed_standard_launch() -> io::Result<()> {
    let config = input()?;
    let mask = std::env::var("SUB_FOUNDATION_CLOSED_MASK")
        .map_err(io::Error::other)?
        .parse::<u8>()
        .map_err(io::Error::other)?;
    assert!(mask < 8);
    let runtime = runtime()?;
    #[cfg(target_os = "linux")]
    for descriptor in 0..3 {
        if mask & (1 << descriptor) != 0 {
            unsafe {
                libc::close(descriptor);
            }
        }
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::{
            Foundation::{CloseHandle, INVALID_HANDLE_VALUE},
            System::Console::{
                GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, SetStdHandle,
            },
        };
        for (index, kind) in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE]
            .into_iter()
            .enumerate()
        {
            if mask & (1 << index) != 0 {
                // Isolated child process only: never mutate the test runner's
                // standard handles or any sibling creator's global state.
                let original = unsafe { GetStdHandle(kind) };
                assert_ne!(unsafe { SetStdHandle(kind, std::ptr::null_mut()) }, 0);
                if !original.is_null() && original != INVALID_HANDLE_VALUE {
                    unsafe {
                        CloseHandle(original);
                    }
                }
            }
        }
    }
    let original = runtime.block_on(original_case(
        &config,
        &format!("closed-{mask}"),
        vec![0x60 + mask; MAX_PAYLOAD],
        None,
        "valid",
        None,
    ))?;
    let work = Path::new(config["work"].as_str().ok_or_else(|| error("work"))?);
    write_json(
        &work.join(format!("closed-{mask}.json")),
        &json!({"mask":mask, "original":original}),
    )
}
