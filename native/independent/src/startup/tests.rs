//! Shared owner and reactor tests, including authenticated local takeover
//! through the native listener. Workload entry points exist only in test builds.
#[path = "../../../examples/support/workload.rs"]
mod workload;
use super::*;
use crate::bootstrap::DEFAULT_SCOPE;
use futures_util::stream::{self, Pending};
use std::future::poll_fn;
use std::{
    future::Future,
    io::{Read, Write},
    pin::Pin,
    task::Context,
};
use std::{future::pending, task::Poll};
use sub_core::input::Operation;
use sub_core::lifecycle::Grace;
use sub_core::owner::Stop;
use sub_guardian::control::packet;
use sub_guardian::workload::Next;
use sub_guardian::workload::apply_next;
use sub_wire::digest;
use sub_wire::interaction as streams;
use tokio::time::timeout;
use tokio::{
    io::{AsyncWriteExt, duplex},
    runtime::Builder,
};

const START_OP: &str = "11111111111111111111111111111111";
const WRITE_OP: &str = "22222222222222222222222222222222";
const INPUT: &[u8] = b"\0\xff\xc3\xa9\r\n";

fn ids() -> [String; 3] {
    ["aa".repeat(16), "bb".repeat(16), "cc".repeat(16)]
}
fn run(test: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async { timeout(Duration::from_secs(20), test).await? })
}

// Only test code can enter this finite child workload. The normal test suite
// never sets this flag in its own process. The owner launches this exact test
// executable under its actual native custody and with actual binary pipes.
#[test]
fn attachment_workload_fixture() -> io::Result<()> {
    match std::env::var("SUB_ATTACHMENT_FIXTURE").as_deref() {
        Ok("echo") => {
            let mut received = [0; 6];
            io::stdin().read_exact(&mut received)?;
            assert_eq!(&received, INPUT);
            io::stdout().write_all(&received)?;
            io::stdout().flush()?;
            io::stderr().write_all(&received)?;
            io::stderr().flush()?;
            // Wait for half-close; no second root or replacement pipe can
            // reproduce this protocol without another START.
            assert_eq!(io::stdin().read(&mut [0])?, 0);
            std::process::exit(42);
        }
        Ok("hold") => workload::await_termination(12),
        _ => {}
    }
    Ok(())
}

fn spec(mode: &str, deadline: Option<u64>) -> io::Result<Value> {
    let mut env = vec![("SUB_ATTACHMENT_FIXTURE".to_string(), mode.to_string())];
    // Preserve only the OS loader's usual Windows root, not caller secrets.
    if let Ok(root) = std::env::var("SystemRoot") {
        env.push(("SystemRoot".into(), root));
    }
    Ok(json!({
        "executable":std::env::current_exe()?,
        "args":["--exact","startup::tests::attachment_workload_fixture","--nocapture"],
        "cwd":std::env::current_dir()?, "env":env,
        "containment":DEFAULT_SCOPE,"stdin":"pipe","stdout":"capture","stderr":"capture",
        "bootstrap":null,"deadline_ms":deadline,"idle_timeout_ms":null,"drain_timeout_ms":3000,
        "required_capabilities":[],"overflow":"block","output_bytes":65536,
        "detach_policy":"retain","lease_ms":null,"retention_ms":60000,"cancel_plan":[["kill",0]]
    }))
}
fn control(kind: u8, req: u64, epoch: u64, value: Value) -> io::Result<Frame> {
    Frame::decode(packet(kind, req, epoch, test_subject(kind), value)?)
}
fn start(req: u64, epoch: u64, spec: &Value, op: &str) -> io::Result<Frame> {
    start_for(test_subject(START), req, epoch, spec, op)
}
fn start_for(subject: Subject, req: u64, epoch: u64, spec: &Value, op: &str) -> io::Result<Frame> {
    let value = json!({"op_id":op,"spec_digest":digest(&serde_json::to_vec(spec).map_err(io::Error::other)?),"spec":spec});
    Frame::decode(packet(START, req, epoch, subject, value)?)
}
fn write(req: u64, epoch: u64, op: u8, offset: u64, data: &[u8]) -> io::Result<Frame> {
    let mut p = vec![op; 16];
    p.extend_from_slice(&offset.to_be_bytes());
    p.extend_from_slice(data);
    Frame::decode(encode(WRITE, req, epoch, &p)?)
}
fn credit(req: u64, epoch: u64, ch: u8, from: u64, n: u32) -> io::Result<Frame> {
    let mut p = vec![ch];
    p.extend_from_slice(&from.to_be_bytes());
    p.extend_from_slice(&n.to_be_bytes());
    Frame::decode(encode(CREDIT, req, epoch, &p)?)
}
fn ack(req: u64, epoch: u64, ch: u8, through: u64) -> io::Result<Frame> {
    let mut p = vec![ch];
    p.extend_from_slice(&through.to_be_bytes());
    Frame::decode(encode(ACK, req, epoch, &p)?)
}
fn cancel(kind: u8, req: u64, epoch: u64) -> io::Result<Frame> {
    control(kind, req, epoch, json!({"scope":"containment"}))
}

#[derive(Clone, Copy, Default)]
enum SinkMode {
    #[default]
    Ready,
    Stall,
    FailSend,
    FailFlush,
}
#[derive(Default)]
struct TestSink {
    mode: SinkMode,
    flight: Option<Bytes>,
    flushed: Vec<Bytes>,
}
impl Sink<Bytes> for TestSink {
    type Error = io::Error;
    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn start_send(mut self: Pin<&mut Self>, bytes: Bytes) -> io::Result<()> {
        if matches!(self.mode, SinkMode::FailSend) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        assert!(self.flight.replace(bytes).is_none());
        Ok(())
    }
    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.mode {
            SinkMode::Stall => Poll::Pending,
            SinkMode::FailFlush => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            _ => {
                if let Some(bytes) = self.flight.take() {
                    self.flushed.push(bytes);
                }
                Poll::Ready(Ok(()))
            }
        }
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}
type TestAttachment = Attachment<Pending<io::Result<Bytes>>, TestSink>;
fn attach(owner: &mut Owner) -> io::Result<TestAttachment> {
    owner.attach(stream::pending(), TestSink::default(), 1)
}
async fn detached(owner: &mut Owner) -> io::Result<()> {
    assert!(matches!(
        step::<Pending<io::Result<Bytes>>, TestSink>(owner, None).await?,
        Step::Progress
    ));
    Ok(())
}
async fn receive(owner: &mut Owner, a: &mut TestAttachment, req: u64) -> io::Result<Vec<Frame>> {
    let mut frames = Vec::new();
    loop {
        assert!(matches!(step(owner, Some(&mut *a)).await?, Step::Progress));
        for p in a.out.flushed.drain(..) {
            let f = Frame::decode(p)?;
            assert_eq!(f.epoch, a.epoch);
            let done = f.request == req;
            frames.push(f);
            if done {
                return Ok(frames);
            }
        }
    }
}
async fn command(owner: &mut Owner, a: &mut TestAttachment, f: &Frame) -> io::Result<Vec<Frame>> {
    assert!(dispatch(owner, a, f).await?.is_none());
    receive(owner, a, f.request).await
}
// The authenticated carrier calls this same data reducer. Settle only
// when a frame really flushes through the data outbox.
async fn data(owner: &mut Owner, f: &Frame) -> io::Result<[Frame; 1]> {
    assert_eq!(f.subject, owner.subject().data(1)?);
    assert_eq!(f.epoch, owner.epoch);
    let (bytes, ticket) = crate::session::data_reply(owner, f)?;
    let mut tx = sub_wire::outbox::Outbox::data();
    tx.push(bytes, ticket)?;
    let mut sink = TestSink::default();
    if let Some(sent) = poll_fn(|cx| tx.poll(cx, &mut sink)).await? {
        owner.pipes_mut().unwrap().settle(sent)?;
    }
    Ok([Frame::decode(sink.flushed.pop().unwrap())?])
}
fn result(frames: &[Frame]) -> &Value {
    let v = frames.last().unwrap().value().unwrap();
    assert_eq!(v["status"], "ok");
    &v["result"]
}
fn error(frames: &[Frame], code: &str) {
    let v = frames.last().unwrap().value().unwrap();
    assert_eq!(v["status"], "error");
    assert_eq!(v["error"]["code"], code);
}
fn output(frames: &[Frame], channel: u8, from: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    for f in frames.iter().filter(|f| f.kind == OUTPUT) {
        assert_eq!(f.payload()[0], channel);
        assert_eq!(
            u64::from_be_bytes(f.payload()[1..9].try_into().unwrap()),
            from + bytes.len() as u64
        );
        bytes.extend_from_slice(&f.payload()[9..]);
    }
    bytes
}

#[test]
fn attachment_lookahead_and_owner_epoch_fence() -> io::Result<()> {
    run(async {
        let mut owner = Owner::new(ids(), "local")?;
        let ping = control(PING, 11, 1, json!({}))?;
        let stop = cancel(CANCEL, 12, 1)?;
        let mut old = owner.attach(
            stream::iter([Ok(ping.into_packet()), Ok(stop.into_packet())]),
            TestSink::default(),
            10,
        )?;
        assert!(attach(&mut owner).is_err()); // owner cannot issue two writers
        assert!(old.queued(&owner).await?.is_none());
        assert_eq!(old.last, 10); // lookahead does not consume a held request
        assert!(old.queued(&owner).await?.is_none()); // only one held frame
        let Step::Command(held) = step(&mut owner, Some(&mut old)).await? else {
            panic!("held request lost")
        };
        assert_eq!(held.request, 11);
        assert!(dispatch(&mut owner, &mut old, &held).await?.is_none());
        assert!(dispatch(&mut owner, &mut old, &held).await.is_err());
        assert_eq!(old.queued(&owner).await?.unwrap().request, 12);
        assert_eq!(old.last, 12); // lookahead cancellation consumed once
        old.held = Some(control(PING, 13, 1, json!({}))?);
        owner.work.retire_attachment(owner.work.epoch);
        assert!(old.queued(&owner).await.is_err());
        assert!(
            dispatch(&mut owner, &mut old, &cancel(CANCEL, 14, 1)?)
                .await
                .is_err()
        );
        let mut new = owner.attach(
            stream::iter([Ok(cancel(KILL, 20, 1)?.into_packet())]),
            TestSink::default(),
            1,
        )?;
        assert_eq!(new.epoch, 2);
        assert!(new.queued(&owner).await.is_err()); // old queued kill, higher request
        assert_eq!(new.last, 1);
        assert!(step(&mut owner, Some(&mut old)).await.is_err());
        assert!(old.held.is_some()); // never dispatched old lookahead
        assert!(
            dispatch(&mut owner, &mut old, &cancel(KILL, 21, 2)?)
                .await
                .is_err()
        );
        assert!(
            dispatch(
                &mut owner,
                &mut new,
                &start(99, 1, &spec("echo", None)?, START_OP)?
            )
            .await
            .is_err()
        );
        for epoch in [0, 3] {
            assert!(
                dispatch(&mut owner, &mut new, &cancel(CANCEL, 99, epoch)?)
                    .await
                    .is_err()
            );
        }
        assert!(!owner.policy.sealed() && owner.failure.is_none());
        let p = control(PING, 2, 2, json!({"test":true}))?;
        assert!(dispatch(&mut owner, &mut new, &p).await?.is_none());
        assert!(dispatch(&mut owner, &mut new, &p).await.is_err());
        assert!(
            dispatch(&mut owner, &mut new, &control(PING, 1, 2, json!({}))?)
                .await
                .is_err()
        );
        owner.work.retire_attachment(owner.work.epoch);
        Ok(())
    })
}

#[test]
fn attachment_retires_real_outbox_failure_paths() -> io::Result<()> {
    run(async {
        let (mut owner, [_input, mut stdout, mut stderr]) = pipe_fixture_owner().await?;
        stdout.write_all(b"abcdef")?;
        stderr.write_all(b"XYZ")?;
        while owner.pipes().unwrap().retained() < 9 {
            detached(&mut owner).await?;
        }
        use sub_wire::outbox::Outbox;
        let first = quiet_attach(&mut owner)?;
        let frames = data(&mut owner, &credit(2, first.epoch, 1, 0, 4)?).await?;
        assert_eq!(output(&frames, 1, 0), b"abcd");
        data(&mut owner, &ack(3, first.epoch, 1, 2)?).await?;
        assert!(owner.retire_attachment(first.epoch));
        for case in 0..6 {
            let mut old = quiet_attach(&mut owner)?;
            let f = credit(2, old.epoch, 1, 2, 4)?;
            let (response, ticket) = crate::session::data_reply(&mut owner, &f)?;
            let mut tx = Outbox::data();
            let mut sink = TestSink::default();
            if case == 0 {
                while tx.push(Bytes::from_static(b"x"), None).is_ok() {}
                assert!(tx.push(response, ticket).is_err());
            } else {
                tx.push(response, ticket)?;
                sink.mode = match case {
                    2 => SinkMode::FailSend,
                    3 => SinkMode::Stall,
                    4 => SinkMode::FailFlush,
                    _ => SinkMode::Ready,
                };
                match case {
                    1 => {} // enqueued, never submitted
                    2 | 4 => assert!(poll_fn(|cx| tx.poll(cx, &mut sink)).await.is_err()),
                    3 => {
                        let retained = owner.pipes().unwrap().retained();
                        assert!(
                            tx.poll(
                                &mut Context::from_waker(std::task::Waker::noop()),
                                &mut sink
                            )
                            .is_pending()
                        );
                        assert!(sink.flight.is_some());
                        stderr.write_all(b"!")?;
                        while owner.pipes().unwrap().retained() == retained {
                            assert!(matches!(
                                step(&mut owner, Some(&mut old)).await?,
                                Step::Progress
                            ));
                        }
                    }
                    _ => {
                        let flushed = poll_fn(|cx| tx.poll(cx, &mut sink)).await?.unwrap();
                        owner.pipes_mut().unwrap().settle(flushed)?;
                    }
                }
            }
            let facts = streams::summaries(&owner.pipes().unwrap().facts());
            assert!(owner.retire_attachment(old.epoch));
            drop(tx);
            assert_eq!(streams::summaries(&owner.pipes().unwrap().facts()), facts);
            let new = quiet_attach(&mut owner)?;
            error(
                &data(&mut owner, &ack(2, new.epoch, 1, 4)?).await?,
                "invalid_spec",
            );
            let frames = data(&mut owner, &credit(3, new.epoch, 1, 2, 4)?).await?;
            assert_eq!(output(&frames, 1, 2), b"cdef");
            let frames = data(&mut owner, &credit(4, new.epoch, 2, 0, 3)?).await?;
            assert_eq!(output(&frames, 2, 0), b"XYZ");
            assert!(owner.retire_attachment(new.epoch));
        }
        crate::session::finish_owner(&mut owner.work, Termination::Cancelled).await;
        Ok(())
    })
}

// A test-only bootstrap substitutes authorization, but performs the
// production start seal and actual acquisition. No VM witness is invented.
async fn acquire(owner: &mut Owner, a: &mut TestAttachment, spec: &Value) -> io::Result<()> {
    let f = start_for(owner.subject(), 2, a.epoch, spec, START_OP)?;
    assert!(dispatch(owner, a, &f).await?.is_some());
    let admitted = owner.admitted_spec.as_ref().unwrap();
    assert!(admitted.required_capabilities.is_empty());
    assert!(scopes().contains(&admitted.containment.as_str()));
    owner.acquire().await?;
    a.tx.push(start_reply(owner, &f)?, None)?;
    let r = receive(owner, a, 2).await?;
    assert_eq!(result(&r)["phase"], "running");
    Ok(())
}

#[test]
fn attachment_unattached_write_lifecycle_and_replay() -> io::Result<()> {
    run(async {
        let mut owner = Owner::new(ids(), "local")?;
        let spec = spec("echo", None)?;
        let mut old = attach(&mut owner)?;
        acquire(&mut owner, &mut old, &spec).await?;
        let pid = owner.pid.unwrap();
        let f = write(3, old.epoch, 0x22, 0, INPUT)?;
        let _lost = crate::session::data_reply(&mut owner, &f)?;
        let pipes = owner.pipes().unwrap();
        assert_eq!(pipes.input_status(), (6, 0, false));
        assert_eq!(
            streams::receipt(
                pipes
                    .status(Operation(
                        u128::from_str_radix(WRITE_OP, 16).unwrap().to_be_bytes()
                    ))
                    .unwrap()
            )["state"],
            "accepted"
        );
        let seq = owner.policy.sequence();
        owner.work.retire_attachment(owner.work.epoch); // abandon the acceptance reply before polling the write
        drop(old);
        while {
            let p = owner.pipes().unwrap();
            p.input_status().1 != 6 || streams::summaries(&p.facts())["stderr"]["next"] != "6"
        } {
            detached(&mut owner).await?;
        }
        assert!(owner.policy.sequence() > seq);
        assert_eq!(owner.pid, Some(pid));
        assert!(owner.status.is_none());
        let mut a = attach(&mut owner)?;
        assert_eq!(a.epoch, 2);
        let facts = owner.snapshot();
        let stale = [
            start(99, 1, &spec, START_OP)?,
            write(99, 1, 0x33, 6, b"bad")?,
            control(CLOSE_STDIN, 99, 1, json!({}))?,
            credit(99, 1, 1, 0, 1)?,
            ack(99, 1, 1, 1)?,
            control(
                EVENT_ACK,
                99,
                1,
                json!({"event_seq":owner.policy.sequence()}),
            )?,
            cancel(CANCEL, 99, 1)?,
            cancel(KILL, 99, 1)?,
            control(OP_STATUS, 99, 1, json!({"op_id":WRITE_OP}))?,
        ];
        for f in stale {
            assert!(dispatch(&mut owner, &mut a, &f).await.is_err());
            assert_eq!(a.last, 1);
            assert_eq!(owner.snapshot(), facts);
        }
        assert!(matches!(
            step(&mut owner, Some(&mut a)).await?,
            Step::Progress
        ));
        let event = Frame::decode(a.out.flushed.pop().expect("fresh snapshot event"))?;
        assert_eq!(event.kind, EVENT);
        assert_eq!(event.epoch, 2);
        assert_eq!(event.value()?["snapshot"]["attachment_epoch"], "2");
        let pending = a.event_pending.expect("current event pending");
        let stale_ack = control(EVENT_ACK, 99, 1, json!({"event_seq":pending}))?;
        assert!(dispatch(&mut owner, &mut a, &stale_ack).await.is_err());
        assert_eq!(a.event_pending, Some(pending));
        let f = control(OP_STATUS, 2, 2, json!({"op_id":WRITE_OP}))?;
        let known = result(&data(&mut owner, &f).await?).clone();
        assert_eq!(known["state"], "written");
        assert_eq!(known["written_bytes"], 6);
        let f = write(3, 2, 0x22, 0, INPUT)?;
        assert_eq!(result(&data(&mut owner, &f).await?), &known);
        error(
            &data(&mut owner, &write(4, 2, 0x22, 0, b"bad")?).await?,
            "invalid_spec",
        );
        error(
            &data(&mut owner, &write(5, 2, 0x33, 0, INPUT)?).await?,
            "operation_expired",
        );
        let again = command(&mut owner, &mut a, &start(2, 2, &spec, START_OP)?).await?;
        assert_eq!(result(&again)["pid"], pid);
        assert_eq!(result(&again)["attachment_epoch"], "2");
        error(
            &command(&mut owner, &mut a, &start(3, 2, &spec, &"55".repeat(16))?).await?,
            "session_exists",
        );
        assert_eq!(owner.pipes().unwrap().input_status(), (6, 6, false));
        let frames = command(&mut owner, &mut a, &control(SNAPSHOT, 4, 2, json!({}))?).await?;
        assert_eq!(frames.last().unwrap().kind, SNAPSHOT_REPLY);
        assert_eq!(frames.last().unwrap().value()?["attachment_epoch"], "2");
        let frames = command(
            &mut owner,
            &mut a,
            &control(PING, 5, 2, json!({"ok":true}))?,
        )
        .await?;
        assert_eq!(frames.last().unwrap().kind, PONG);
        assert_eq!(frames.last().unwrap().value()?["ok"], true);
        let frames = data(&mut owner, &credit(10, 2, 2, 0, 6)?).await?;
        assert_eq!(output(&frames, 2, 0).as_slice(), INPUT);
        // This ACK would be valid in the current epoch; the stale epoch must
        // be rejected even though the cursor is eligible for acknowledgment.
        assert!(
            dispatch(&mut owner, &mut a, &ack(99, 1, 2, 6)?)
                .await
                .is_err()
        );
        assert_eq!(
            streams::summaries(&owner.pipes().unwrap().facts())["stderr"]["ack"],
            "0"
        );
        let close = control(CLOSE_STDIN, 11, 2, json!({}))?;
        let _lost = crate::session::data_reply(&mut owner, &close)?;
        owner.work.retire_attachment(owner.work.epoch);
        drop(a);
        while owner.final_result.is_none() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.status.unwrap().code(), Some(42));
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        assert_eq!(owner.pid, Some(pid));
        let final_facts = owner.final_result.clone().unwrap();
        assert_eq!(final_facts["termination_reason"], "natural");
        assert_eq!(final_facts["output_complete"], true);
        let a = attach(&mut owner)?;
        assert_eq!(a.epoch, 3);
        // Old flushed stderr has not been ACKed; it must replay.
        error(&data(&mut owner, &ack(2, 3, 2, 6)?).await?, "invalid_spec");
        let frames = data(&mut owner, &credit(3, 3, 2, 0, 6)?).await?;
        assert_eq!(output(&frames, 2, 0).as_slice(), INPUT);
        assert_eq!(
            result(&data(&mut owner, &ack(4, 3, 2, 6)?).await?)["ack"],
            "6"
        );
        let frames = data(&mut owner, &credit(5, 3, 1, 0, 65536)?).await?;
        let out = output(&frames, 1, 0);
        // libtest emits its own header on stdout; fixture's raw bytes are
        // the suffix. stderr has no harness prefix and was checked exactly.
        assert!(out.ends_with(INPUT));
        assert_eq!(
            result(&data(&mut owner, &ack(6, 3, 1, out.len() as u64)?).await?)["ack"],
            out.len().to_string()
        );
        assert_eq!(owner.pipes().unwrap().retained(), 0);
        assert_eq!(owner.final_result.as_ref(), Some(&final_facts));
        Ok(())
    })
}

#[test]
#[ignore = "real-time Independent deadline and retention qualification"]
fn attachment_unattached_deadline_cleans_real_root() -> io::Result<()> {
    run(async {
        let mut owner = Owner::new(ids(), "local")?;
        let mut a = attach(&mut owner)?;
        let before_start = Instant::now();
        acquire(&mut owner, &mut a, &spec("hold", Some(3000))?).await?;
        assert!(owner.policy.reason().is_none() && owner.status.is_none());
        assert!(owner.deadline.is_some_and(|at| at > before_start));
        owner.work.retire_attachment(owner.work.epoch);
        drop(a);
        while owner.final_result.is_none() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.policy.reason(), Some(Termination::Deadline));
        assert!(owner.status.is_some());
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        assert_eq!(
            owner.final_result.as_ref().unwrap()["termination_reason"],
            "deadline"
        );
        Ok(())
    })
}

#[test]
fn attachment_fragmented_input_survives_pipe_progress_but_not_retirement() -> io::Result<()> {
    run(async {
        let (mut owner, [_input, mut stdout, _stderr]) = pipe_fixture_owner().await?;
        let (mut peer, input) = duplex(256);
        let mut a = owner.attach(sub_wire::packets(input), TestSink::default(), 1)?;
        a.event_pending = Some(0);
        let bytes = control(PING, 2, 1, json!({"marker":"split"}))?.into_packet();
        peer.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
        peer.write_all(&bytes[..5]).await?;
        stdout.write_all(b"a")?;
        assert!(matches!(
            step(&mut owner, Some(&mut a)).await?,
            Step::Progress
        ));
        assert_eq!(owner.pipes().unwrap().retained(), 1);
        peer.write_all(&bytes[5..]).await?;
        let Step::Command(f) = step(&mut owner, Some(&mut a)).await? else {
            panic!("partial frame lost")
        };
        assert_eq!(f.value()?["marker"], "split");
        assert!(dispatch(&mut owner, &mut a, &f).await?.is_none());
        // Flush its response before priming the next partial frame.
        assert!(matches!(
            step(&mut owner, Some(&mut a)).await?,
            Step::Progress
        ));
        assert_eq!(Frame::decode(a.out.flushed.pop().unwrap())?.kind, PONG);
        stdout.write_all(b"b")?;
        assert!(matches!(
            step(&mut owner, Some(&mut a)).await?,
            Step::Progress
        ));
        peer.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
        peer.write_all(&bytes[..5]).await?;
        stdout.write_all(b"c")?;
        assert!(matches!(
            step(&mut owner, Some(&mut a)).await?,
            Step::Progress
        ));
        assert_eq!(owner.pipes().unwrap().retained(), 3);
        owner.work.retire_attachment(owner.work.epoch);
        drop(a);
        let (mut fresh, input) = duplex(256);
        let mut a = owner.attach(sub_wire::packets(input), TestSink::default(), 1)?;
        a.event_pending = Some(0);
        let packet = control(PING, 2, 2, json!({"marker":"fresh"}))?.into_packet();
        fresh
            .write_all(&(packet.len() as u32).to_be_bytes())
            .await?;
        fresh.write_all(&packet).await?;
        let Step::Command(f) = step(&mut owner, Some(&mut a)).await? else {
            panic!("replacement parser not fresh")
        };
        assert_eq!(f.epoch, 2);
        assert_eq!(f.value()?["marker"], "fresh");
        crate::session::finish_owner(&mut owner.work, Termination::Cancelled).await;
        Ok(())
    })
}

// These fixtures are native tests of the production reservation and owner
// transitions. There is no test authentication bypass in the executable.
use crate::bootstrap::tests::{Fixture as BootstrapFixture, isolated_namespace};

fn independent_fixture(value: &Value, claim_ms: u64) -> io::Result<BootstrapFixture> {
    BootstrapFixture::new(
        START_OP,
        &digest(&serde_json::to_vec(value).map_err(io::Error::other)?),
        claim_ms,
    )
}

#[test]
#[ignore = "real-time Independent deadline and retention qualification"]
fn independent_claim_deadline_and_negative_retention() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let value = spec("hold", Some(3000))?;
        let f = independent_fixture(&value, 100)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let original = owner.reservation.as_mut().unwrap().expire_claim_for_test();
        // Simulated authenticated command admission after the absolute claim
        // deadline, before the timer is selected, cannot acquire a workload.
        let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
        assert!(!owner.register(intent.clone()).await?);
        assert!(owner.acquired.is_none());
        assert_eq!(owner.failure, Some(("spawn_failed", "claim_expired")));
        let expiry = owner.expires;
        assert_eq!(expiry, Some(original + NEGATIVE_TTL));
        while owner.settlement.is_some() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.expires, expiry);
        f.assert_state("never_started", true)?;
        assert!(!owner.register(intent).await?);
        assert!(owner.acquire().await.is_err());
        assert!(matches!(
            step::<Pending<io::Result<Bytes>>, TestSink>(&mut owner, None).await?,
            Step::Expired
        ));
        drop(owner);
        f.assert_state("never_started", false)?;
        Ok(())
    })
}

#[test]
#[ignore = "real-time Independent deadline and retention qualification"]
fn acquisition_evidence_seal_and_failed_start_accounting() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let value = spec("hold", Some(3000))?;
        let f = independent_fixture(&value, 30_000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let at = owner.claim_at();
        let wrong = verified_start(&start(2, 1, &value, WRITE_OP)?)?;
        assert!(owner.register(wrong).await.is_err());
        assert_eq!(owner.claim_at(), at);
        f.assert_state("prepared", true)?;
        let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
        assert!(owner.register(intent).await?);
        assert!(owner.claim_at().is_none());
        f.assert_state("sealed", true)?;
        // Inject failure at the exact known pre-effect branch. This is
        // not a claim to have forced OS allocator or pipe failure.
        let guard = f.hold_admission()?;
        assert_eq!(owner.policy.acquisition(), Acquisition::Admitted);
        owner.independent_acquisition_failed()?;
        // Observe the guard conflict before releasing the guard. Scheduling the
        // blocking publication alone does not prove that it saw contention.
        owner.publication().await?;
        assert!(owner.settlement.is_some());
        assert!(owner.acquired.is_none());
        let expiry = owner.expires;
        assert!(expiry.is_some());
        assert!(owner.acquire().await.is_err());
        drop(guard);
        f.assert_state("sealed", true)?;
        while owner.settlement.is_some() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.expires, expiry);
        f.assert_state("never_started", true)?;
        assert!(owner.acquire().await.is_err());
        drop(owner);
        f.assert_state("never_started", false)?;

        // A dropped acquisition future is not a pre-effect witness. Entering
        // the real acquisition guard then retiring without a returned result
        // must bar any second attempt and keep the sealed charge.
        let f = independent_fixture(&value, 30_000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
        assert!(owner.register(intent).await?);
        assert!(owner.policy.begin_acquisition());
        assert!(owner.acquire().await.is_err());
        owner.abort();
        f.assert_state("sealed", true)?;
        drop(owner);
        f.assert_state("sealed", false)?;

        // A missing executable is a positive platform refusal.
        let mut missing = value;
        let temporary = independent_fixture(&missing, 30_000)?;
        missing["executable"] = json!(temporary.missing_executable());
        let f = independent_fixture(&missing, 30_000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let intent = verified_start(&start(2, 1, &missing, START_OP)?)?;
        assert!(owner.register(intent.clone()).await?);
        owner.acquire().await?;
        assert!(owner.failure.is_some());
        assert!(owner.acquired.is_none());
        assert!(!owner.register(intent).await?);
        assert_eq!(owner.policy.acquisition(), Acquisition::NoExecution);
        owner.abort();
        owner.publication().await?;
        f.assert_state("never_started", true)?;
        assert!(matches!(
            step::<Pending<io::Result<Bytes>>, TestSink>(&mut owner, None).await?,
            Step::Expired
        ));
        drop(owner);
        f.assert_state("never_started", false)?;
        Ok(())
    })
}

#[test]
fn acquisition_evidence_failure_after_acquisition_settles_real_root() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let mut value = spec("hold", Some(5000))?;
        value["retention_ms"] = json!(1000);
        let f = independent_fixture(&value, 30_000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
        assert!(owner.register(intent.clone()).await?);
        f.assert_state("sealed", true)?;
        owner.acquire().await?;
        let pid = owner.pid.unwrap();
        assert!(!owner.register(intent).await?);
        assert!(owner.acquire().await.is_err());
        // Inject a publication failure after a real native root was acquired.
        // The ordinary shared cleanup/progress path must settle that root.
        assert_eq!(owner.policy.acquisition(), Acquisition::Acquired);
        owner.independent_acquisition_failed()?;
        while owner.final_result.is_none() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.pid, Some(pid));
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        let final_result = owner.final_result.as_ref().unwrap();
        assert_eq!(final_result["id"], f.anchor.ids[1]);
        assert_eq!(final_result["incarnation"], f.anchor.ids[2]);
        assert_eq!(final_result["termination_reason"], "spawn_error");
        let expiry = owner.expires;
        while owner.settlement.is_some() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.expires, expiry);
        f.assert_state("settled", true)?;
        drop(owner);
        f.assert_state("settled", false)?;
        Ok(())
    })
}

#[test]
fn acquisition_evidence_admission_and_post_seal_expiry() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let value = spec("hold", Some(3000))?;
        let f = independent_fixture(&value, 30_000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let mut a = attach(&mut owner)?;
        let mut different = value.clone();
        different["env"][0][1] = json!("echo");
        // A new spec with a valid digest still conflicts with the admitted
        // raw intent. It must not seal or launch.
        let wrong = start_for(owner.subject(), 2, a.epoch, &different, START_OP)?;
        error(&command(&mut owner, &mut a, &wrong).await?, "invalid_spec");
        f.assert_state("prepared", true)?;
        let fresh = start_for(owner.subject(), 3, a.epoch, &value, START_OP)?;
        assert!(dispatch(&mut owner, &mut a, &fresh).await?.is_some());
        assert_eq!(
            owner.admitted_spec.as_ref().unwrap().env["SUB_ATTACHMENT_FIXTURE"],
            "hold"
        );
        owner.retire_attachment(a.epoch);
        drop(a);
        // Loss before the acquisition future is entered: positively no effect.
        owner.acquisition_at = Some(Instant::now());
        detached(&mut owner).await?;
        let expiry = owner.expires;
        while owner.settlement.is_some() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.expires, expiry);
        f.assert_state("never_started", true)?;
        assert!(owner.acquire().await.is_err());
        drop(owner);
        f.assert_state("never_started", false)?;

        let f = independent_fixture(&value, 30_000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
        assert!(owner.register(intent).await?);
        let prepared = std::cell::Cell::new(false);
        {
            // Poll the actual acquisition future through real pipe setup,
            // inject a pending point before native launch, then drop it.
            let mut acquire = pin!(owner.acquire_with(async |spec: &Spec| {
                let _resources = prepare_interaction(spec).await?;
                prepared.set(true);
                pending().await
            }));
            poll_fn(|cx| match acquire.as_mut().poll(cx) {
                Poll::Ready(_) => panic!("acquisition unexpectedly returned"),
                Poll::Pending if prepared.get() => Poll::Ready(()),
                Poll::Pending => Poll::Pending,
            })
            .await;
        }
        assert!(prepared.get());
        assert!(owner.acquired.is_none());
        owner.acquisition_at = Some(Instant::now());
        detached(&mut owner).await?;
        f.assert_state("sealed", true)?;
        assert_eq!(owner.policy.acquisition(), Acquisition::Uncertain);
        assert!(owner.failure.is_some());
        assert!(owner.acquire().await.is_err());
        drop(owner);
        f.assert_state("sealed", false)?;
        Ok(())
    })
}

#[test]
fn independent_late_retirement_and_error_origin() -> io::Result<()> {
    run(async {
        let (mut owner, [_input, mut stdout, _stderr]) = pipe_fixture_owner().await?;
        stdout.write_all(b"abcdef")?;
        while owner.pipes().unwrap().retained() < 6 {
            detached(&mut owner).await?;
        }
        let mut old = quiet_attach(&mut owner)?;
        assert!(owner.retire_attachment(old.epoch));
        let mut new = quiet_attach(&mut owner)?;
        let f = credit(2, new.epoch, 1, 0, 6)?;
        let (response, ticket) = crate::session::data_reply(&mut owner, &f)?;
        // Old close and a stale command cannot revoke a new pending delivery.
        assert!(!owner.retire_attachment(old.epoch));
        assert!(matches!(
            apply_next(&mut owner, Some(&mut old), Next::Sent(Ok(None))),
            Err(DriveError::Peer(_))
        ));
        assert!(matches!(
            dispatch(&mut owner, &mut old, &cancel(CANCEL, 9, new.epoch)?).await,
            Err(DriveError::Peer(_))
        ));
        let reply = Frame::decode(response)?;
        assert_eq!(output(&[reply], 1, 0), b"abcdef");
        owner.pipes_mut().unwrap().settle(ticket.unwrap())?;
        let f = ack(3, new.epoch, 1, 6)?;
        assert_eq!(result(&data(&mut owner, &f).await?)["ack"], "6");
        // The actual sink error path and a native-error injection at the same
        // observation boundary carry the same ErrorKind, different origin.
        new.out.mode = SinkMode::FailSend;
        assert!(
            dispatch(&mut owner, &mut new, &control(PING, 2, 2, json!({}))?)
                .await?
                .is_none()
        );
        assert!(
            matches!(step(&mut owner, Some(&mut new)).await, Err(DriveError::Peer(e)) if e.kind() == io::ErrorKind::BrokenPipe)
        );
        assert!(
            matches!(crate::session::apply_interaction(&mut owner, Err(io::ErrorKind::BrokenPipe.into())), Err(DriveError::Owner(e)) if e.kind() == io::ErrorKind::BrokenPipe)
        );
        crate::session::finish_owner(&mut owner.work, Termination::Cancelled).await;
        Ok(())
    })
}

#[test]
#[ignore = "real-time Independent deadline and retention qualification"]
fn independent_busy_start_and_negative_settlement() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let value = spec("hold", Some(3000))?;
        let f = independent_fixture(&value, 3000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let at = owner.claim_at().unwrap();
        let mut a = attach(&mut owner)?;
        let guard = f.hold_admission()?;
        let frame = start_for(owner.subject(), 2, a.epoch, &value, START_OP)?;
        let frames = command(&mut owner, &mut a, &frame).await?;
        error(&frames, "busy");
        let receipt = frames.last().unwrap().value()?;
        assert_eq!(receipt["error"]["retry"], "safe");
        assert_eq!(
            receipt["error"]["detail"]["reason"],
            "admission_busy_unaccepted"
        );
        assert_eq!(owner.claim_at(), Some(at));
        assert!(!owner.policy.sealed());
        assert!(
            owner.admitted_spec.is_none() && owner.intent.is_none() && owner.acquired.is_none()
        );
        owner.retire_attachment(a.epoch);
        drop(a);
        // The guard is held before admission and across the original claim
        // deadline. No timing race with its release is needed.
        detached(&mut owner).await?;
        assert_eq!(owner.failure, Some(("spawn_failed", "claim_expired")));
        assert!(owner.settlement.is_some());
        assert_eq!(owner.expires, Some(at + NEGATIVE_TTL));
        let mut a = attach(&mut owner)?;
        let duplicate = start_for(owner.subject(), 2, a.epoch, &value, START_OP)?;
        let frames = command(&mut owner, &mut a, &duplicate).await?;
        // A new epoch has read-only recovery of the START outcome.
        error(&frames, "stale_attachment");
        assert_eq!(owner.failure, Some(("spawn_failed", "claim_expired")));
        assert!(owner.acquired.is_none() && owner.admitted_spec.is_none());
        owner.retire_attachment(a.epoch);
        drop(a);
        drop(guard);
        while owner.settlement.is_some() {
            detached(&mut owner).await?;
        }
        f.assert_state("never_started", true)?;
        assert_eq!(owner.expires, Some(at + NEGATIVE_TTL));
        drop(owner);
        f.assert_state("never_started", false)?;
        Ok(())
    })
}

#[test]
fn independent_final_retained_while_settlement_pending() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let mut value = spec("hold", Some(5000))?;
        value["retention_ms"] = json!(3000);
        let f = independent_fixture(&value, 30_000)?;
        let mut owner = Owner::independent(f.reserve_and_claim()?)?;
        let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
        assert!(owner.register(intent).await?);
        owner.acquire().await?;
        let guard = f.hold_admission()?;
        owner.stop(Termination::Cancelled);
        while owner.final_result.is_none() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        assert!(owner.settlement.is_some());
        let frozen = owner.final_result.clone();
        let expiry = owner.expires;
        // Freeze the real lifetime guard in the publication worker. A
        // snapshot must still flush, but the operator barrier must wait.
        owner.publication().await?;
        let mut reservation = owner.reservation.take().unwrap();
        let (release, gate) = std::sync::mpsc::channel();
        owner.publishing = Some(tokio::task::spawn_blocking(move || {
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
            let result = reservation.settled();
            (reservation, result)
        }));
        let mut a = attach(&mut owner)?;
        let request = Frame::decode(packet(SNAPSHOT, 2, a.epoch, owner.subject(), json!({}))?)?;
        let frames = command(&mut owner, &mut a, &request).await?;
        assert_eq!(
            frames.last().unwrap().value()?["final"],
            *frozen.as_ref().unwrap()
        );
        assert_eq!(owner.expires, expiry);
        let barrier = Frame::decode(packet(
            PING,
            3,
            a.epoch,
            owner.subject(),
            json!({"await_settlement":true}),
        )?)?;
        assert!(dispatch(&mut owner, &mut a, &barrier).await?.is_none());
        assert!(owner.settlement_reply.is_some());
        drop(guard);
        release.send(()).unwrap();
        let reply = receive(&mut owner, &mut a, 3).await?;
        assert_eq!(reply.last().unwrap().kind, PONG);
        assert!(owner.settlement.is_none());
        owner.retire_attachment(a.epoch);
        drop(a);
        assert_eq!(owner.final_result, frozen);
        assert_eq!(owner.expires, expiry);
        f.assert_state("settled", true)?;
        drop(owner);
        f.assert_state("settled", false)?;
        Ok(())
    })
}

#[test]
#[ignore = "real-time Independent deadline and retention qualification"]
fn independent_authenticated_adverse_peers() -> io::Result<()> {
    isolated_namespace!();
    for wave in 0..2 {
        run(async {
            // Saturate the control writer independently of managed application I/O.
            let mut value = spec("hold", Some(10_000))?;
            value["stdin"] = json!("closed");
            value["stdout"] = json!("discard");
            value["stderr"] = json!("discard");
            value["output_bytes"] = json!(0);
            value["retention_ms"] = json!(2000);
            let mut f = independent_fixture(&value, 5000)?;
            f.anchor.bytes = 0;
            let mut reservation = f.reserve_and_claim()?;
            eprintln!("adverse peer wave {wave}: binding private listener");
            let (mut listener, authority) = reservation.listen()?;
            let endpoint = f.endpoint()?;
            let anchor = f.anchor.clone();
            let mut owner = Owner::independent(reservation)?;
            let (probe, pending) = std::sync::mpsc::channel();
            #[cfg(target_os = "linux")]
            {
                listener.send_buffer = Some(1024);
            }
            owner.flush_probe = Some((LAST_PING, probe));
            let client = tokio::task::spawn_blocking(move || {
                adverse_peer_trial(&endpoint, &anchor, &value, wave, pending)
            });
            let (served, client) = futures_util::future::join(
                independent(&mut owner, &mut listener, &authority),
                client,
            )
            .await;
            listener.begin_retirement();
            finish_owner(&mut owner, Termination::SpawnError).await;
            listener.retire().await?;
            drop(listener);
            if let Err(error) = &served {
                eprintln!("adverse peer wave {wave}: owner error: {error:?}");
            }
            let (pid, frozen) = client.map_err(io::Error::other)??;
            served?;
            let stall = owner
                .fenced_flush
                .expect("takeover must fence a pending outbound flush");
            eprintln!("adverse peer wave {wave}: fenced outbound flush pending for {stall:?}");
            assert!(stall >= Duration::from_millis(50));
            assert_eq!(owner.pid, Some(pid));
            assert_eq!(owner.final_result, Some(frozen));
            assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
            assert!(owner.settlement.is_none());
            assert!(owner.reservation.as_ref().unwrap().retire_credentials()?);
            drop(owner);
            f.assert_state("settled", false)?;
            Ok(())
        })?;
    }
    Ok(())
}

// Each bounded reply occupies ~4 KiB. Fill the actual 64 KiB named pipe
// or the deliberately small Unix socket, leaving at most two pending replies.
const LAST_PING: u64 = if cfg!(windows) { 22 } else { 7 };

fn adverse_peer_trial(
    endpoint: &str,
    anchor: &crate::bootstrap::Anchor,
    value: &Value,
    wave: usize,
    pending: std::sync::mpsc::Receiver<()>,
) -> io::Result<(u32, Value)> {
    use crate::local::tests::RawPeer;
    let subject = Subject::control([&anchor.ids[0], &anchor.ids[1], &anchor.ids[2]])?;
    let control = |kind, req, epoch, body| Frame::decode(packet(kind, req, epoch, subject, body)?);
    let cancel = |kind, req, epoch| control(kind, req, epoch, json!({"scope":"containment"}));
    let key = [2; 32];
    eprintln!("adverse peer wave {wave}: opening and authenticating original peer");
    let mut active = RawPeer::open(endpoint)?;
    active.attach(anchor, &key, false, 1)?;
    eprintln!("adverse peer wave {wave}: starting workload");
    let started = active.call(start_for(subject, 3, 1, value, START_OP)?, REPLY)?;
    let receipt = started.value()?;
    assert_eq!(receipt["status"], "ok", "{receipt}");
    let original = &receipt["result"];
    let pid = u32::try_from(original["pid"].as_u64().unwrap()).map_err(io::Error::other)?;
    let identity = vm_identity(pid)?;
    let live = |state: &Value| {
        assert_eq!(state["namespace_id"], anchor.ids[0]);
        assert_eq!(state["session_id"], anchor.ids[1]);
        assert_eq!(state["incarnation"], anchor.ids[2]);
        assert_eq!(state["pid"], pid);
        assert_eq!(state["startup_operation"], START_OP);
        assert_eq!(state["phase"], "running");
        assert_eq!(state["control_request"], "none");
        assert!(state["root_exit"].is_null());
        assert_eq!(vm_identity(pid).unwrap(), identity);
    };
    live(original);
    active.consume_event(1)?;

    // Refused identities and proofs cannot replace a live attachment.
    eprintln!("adverse peer wave {wave}: refusing wrong identity");
    RawPeer::open(endpoint)?.wrong_identity(anchor)?;
    eprintln!("adverse peer wave {wave}: refusing wrong proof");
    let mut rejected = RawPeer::open(endpoint)?;
    let proof = rejected.challenge(anchor, &key, 1)?;
    let wrong = if proof.starts_with('0') { "1" } else { "0" };
    rejected.prove(&format!("{wrong}{}", &proof[1..]))?;
    rejected.expect_closed(false)?;
    drop(rejected);

    // A valid candidate occupies a real handshake instance but has no
    // takeover permission. The original writer still receives its reply.
    eprintln!("adverse peer wave {wave}: authenticating without takeover");
    let mut candidate = RawPeer::open(endpoint)?;
    let proof = candidate.challenge(anchor, &key, 0)?;
    #[cfg(windows)]
    {
        eprintln!("adverse peer wave {wave}: occupying third pipe instance");
        let waiting = RawPeer::open(endpoint)?;
        match RawPeer::try_open(endpoint) {
            Err(error) => assert_eq!(error.raw_os_error(), Some(231)),
            Ok(_) => panic!("fourth pipe connection admitted"),
        }
        drop(waiting);
    }
    eprintln!("adverse peer wave {wave}: checking original peer while candidate waits");
    let ping = json!({"witness":"original writer"});
    let pong = active.call(control(PING, 4, 1, ping.clone())?, PONG)?;
    assert_eq!(pong.value()?, &ping);
    eprintln!("adverse peer wave {wave}: refusing authenticated non-takeover");
    candidate.prove(&proof)?;
    candidate.expect_closed(false)?;
    drop(candidate);
    let state = active.call(control(SNAPSHOT, 5, 1, json!({}))?, SNAPSHOT_REPLY)?;
    live(state.value()?);

    let payload = json!({"data":"x".repeat(3900)});
    for sequence in 6..=LAST_PING {
        active.send(control(PING, sequence, 1, payload.clone())?)?;
    }
    // Demand a real challenge on a competing connection while the writer
    // is stalled. Withhold proof and observe the authority's auth deadline.
    pending
        .recv_timeout(Duration::from_secs(5))
        .map_err(io::Error::other)?;
    let expected = control(PONG, 6, 1, payload)?.into_packet();
    let initial = active.unread_pong(&expected)?;
    let unread = std::time::Instant::now();
    let mut silent = RawPeer::open(endpoint)?;
    silent.challenge(anchor, &key, 1)?;
    silent.expect_closed(false)?;
    drop(silent);
    let last = active.unread_pong(&expected)?;
    let unread_ms = unread.elapsed().as_millis();
    assert!(unread_ms >= 150);
    active.send_partial(cancel(CANCEL, LAST_PING + 1, 1)?)?;

    eprintln!("adverse peer wave {wave}: taking over with unread old reply");
    let mut replacement = RawPeer::open(endpoint)?;
    let attached = replacement.attach(anchor, &key, true, 2)?;
    live(&attached.value()?["state_summary"]);
    active.expect_closed(true)?;
    drop(active);
    replacement.consume_event(2)?;
    // A fully formed old-epoch cancellation on the new connection is not
    // authorized either. No mutation may survive either rejected request.
    eprintln!("adverse peer wave {wave}: rejecting stale epoch");
    replacement.send(cancel(CANCEL, 3, 1)?)?;
    replacement.expect_closed(false)?;
    drop(replacement);
    eprintln!("adverse peer wave {wave}: recovering original root at epoch 3");
    let mut recovered = RawPeer::open(endpoint)?;
    let attached = recovered.attach(anchor, &key, true, 3)?;
    live(&attached.value()?["state_summary"]);

    eprintln!("adverse peer wave {wave}: authorizing cancel and observing final");
    let accepted = recovered.call(cancel(CANCEL, 3, 3)?, REPLY)?;
    assert_eq!(accepted.value()?["status"], "ok");
    assert_eq!(accepted.value()?["result"]["control_request"], "cancel");
    let mut req = 4;
    let until = std::time::Instant::now() + Duration::from_secs(5);
    let frozen = loop {
        let state = recovered.call(control(SNAPSHOT, req, 3, json!({}))?, SNAPSHOT_REPLY)?;
        req += 1;
        let snap = state.value()?;
        assert_eq!(snap["pid"], pid);
        if !snap["final"].is_null() {
            assert_eq!(snap["cleanup"], json!(["confirmed", DEFAULT_SCOPE]));
            assert_eq!(snap["final"]["termination_reason"], "cancelled");
            break snap["final"].clone();
        }
        assert!(
            std::time::Instant::now() < until,
            "cleanup observation timed out"
        );
        recovered.change(req, 3)?;
        req += 1;
    };
    let repeated = recovered.call(cancel(CANCEL, req, 3)?, REPLY)?;
    assert_eq!(repeated.value()?["status"], "ok");
    assert_eq!(repeated.value()?["result"]["final"], frozen);
    eprintln!(
        "adverse peer wave {wave}: root={pid}, unread_ms={unread_ms}, peek_bytes={initial}/{last}, epochs=1/2/3"
    );
    Ok((pid, frozen))
}

#[test]
#[ignore = "real-time Independent deadline and retention qualification"]
fn independent_final_expiry_preserves_unsettled_debt() -> io::Result<()> {
    isolated_namespace!();
    for wave in 0..2 {
        run(async {
            let mut value = spec("hold", Some(5000))?;
            value["retention_ms"] = json!(1000);
            let f = independent_fixture(&value, 30_000)?;
            let mut reservation = f.reserve_and_claim()?;
            eprintln!("settlement expiry wave {wave}: binding private listener");
            let (mut listener, _) = reservation.listen()?;
            let mut owner = Owner::independent(reservation)?;
            let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
            assert!(owner.register(intent).await?);
            owner.acquire().await?;
            eprintln!("settlement expiry wave {wave}: holding admission across cleanup");
            let guard = f.hold_admission()?;
            owner.stop(Termination::Cancelled);
            while owner.final_result.is_none() {
                detached(&mut owner).await?;
            }
            assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
            assert!(owner.settlement.is_some());
            let frozen = owner.final_result.clone();
            let expiry = owner.expires.unwrap();
            eprintln!("settlement expiry wave {wave}: waiting for retention expiry");
            loop {
                match step::<Pending<io::Result<Bytes>>, TestSink>(&mut owner, None).await? {
                    Step::Expired => break,
                    Step::Progress => {}
                    _ => panic!("unexpected detached owner step"),
                }
            }
            assert!(Instant::now() >= expiry);
            assert_eq!(owner.expires, Some(expiry));
            assert_eq!(owner.final_result, frozen);
            assert!(owner.settlement.is_some());
            listener.begin_retirement();
            finish_owner(&mut owner, Termination::SpawnError).await;
            listener.retire().await?;
            drop(listener);
            owner.publication().await?;
            assert!(!owner.reservation.as_ref().unwrap().retire_credentials()?);
            drop(owner);
            drop(guard);
            eprintln!("settlement expiry wave {wave}: checking retired owner debt");
            f.assert_expired_debt()?;
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn state_request_close_lost_reply_preserves_pending_write() -> io::Result<()> {
    run(async {
        let mut owner = Owner::new(ids(), "local")?;
        let mut a = attach(&mut owner)?;
        acquire(&mut owner, &mut a, &spec("echo", None)?).await?;
        let pid = owner.pid;
        // Accept without polling the pipe, then lose the acceptance replies.
        crate::session::data_reply(&mut owner, &write(1, 1, 0x22, 0, INPUT)?)?;
        let seq = owner.policy.sequence();
        assert!(control(CLOSE_STDIN, 2, 1, json!({"op_id":WRITE_OP})).is_err());
        assert!(!owner.pipes().unwrap().close_requested());
        assert_eq!(owner.policy.sequence(), seq);
        crate::session::data_reply(&mut owner, &control(CLOSE_STDIN, 3, 1, json!({}))?)?;
        assert_eq!(owner.snapshot()["stdin_close_requested"], true);
        assert_eq!(owner.snapshot()["stdin_closed"], false);
        assert_eq!(owner.pipes().unwrap().input_status(), (6, 0, false));
        let seq = owner.policy.sequence();
        crate::session::data_reply(&mut owner, &control(CLOSE_STDIN, 4, 1, json!({}))?)?;
        assert_eq!(owner.policy.sequence(), seq);
        owner.retire_attachment(1); // acceptance replies never delivered
        drop(a);
        while owner.final_result.is_none() {
            detached(&mut owner).await?;
        }
        let final_facts = owner.final_result.clone();
        assert_eq!(owner.pid, pid);
        assert_eq!(owner.status.unwrap().code(), Some(42));
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        let a = attach(&mut owner)?;
        assert_eq!(a.epoch, 2);
        let snap = owner.snapshot();
        assert_eq!(snap["stdin_close_requested"], true);
        assert_eq!(snap["stdin_closed"], true);
        assert_eq!(snap["control_request"], "none");
        let receipt = data(
            &mut owner,
            &control(OP_STATUS, 2, 2, json!({"op_id":WRITE_OP}))?,
        )
        .await?;
        assert_eq!(result(&receipt)["state"], "written");
        assert_eq!(result(&receipt)["written_bytes"], 6);
        let receipt = data(&mut owner, &control(CLOSE_STDIN, 3, 2, json!({}))?).await?;
        assert_eq!(result(&receipt)["stdin_close_requested"], true);
        assert_eq!(result(&receipt)["stdin_closed"], true);
        assert_eq!(owner.final_result, final_facts);
        Ok(())
    })
}

#[test]
fn state_request_cancel_lost_reply_force_is_monotonic() -> io::Result<()> {
    run(async {
        let mut owner = Owner::new(ids(), "local")?;
        let mut a = attach(&mut owner)?;
        acquire(&mut owner, &mut a, &spec("hold", None)?).await?;
        let pid = owner.pid;
        let initial = owner.snapshot();
        let bad = control(
            CANCEL,
            3,
            1,
            json!({"op_id":START_OP,"scope":"containment"}),
        )?;
        error(&command(&mut owner, &mut a, &bad).await?, "invalid_spec");
        assert_eq!(owner.snapshot()["control_request"], "none");
        assert_eq!(owner.pid, pid);
        assert!(owner.status.is_none());
        // Deterministic in-progress grace on both platforms. The actual
        // staged signals/force are separately exercised by startup.exs.
        let mut grace = Grace::new(
            vec![("interrupt".into(), 6000), ("kill".into(), 0)],
            owner.origin.now(),
            CLEANUP_LIMIT,
        );
        grace.defer(owner.origin.now(), 3000);
        let original_at = grace.at();
        owner.grace = Some(grace);
        assert_eq!(
            owner.policy.stop(Termination::Cancelled, true),
            Stop::StartGrace
        );
        assert!(
            dispatch(&mut owner, &mut a, &cancel(CANCEL, 4, 1)?)
                .await?
                .is_none()
        );
        assert_eq!(owner.snapshot()["control_request"], "cancel");
        assert_eq!(owner.grace.as_ref().unwrap().at(), original_at);
        owner.retire_attachment(1);
        drop(a);
        let mut a = attach(&mut owner)?;
        assert_eq!(a.epoch, 2);
        let seq = owner.policy.sequence();
        assert!(
            dispatch(&mut owner, &mut a, &cancel(CANCEL, 2, 2)?)
                .await?
                .is_none()
        );
        assert_eq!(owner.policy.sequence(), seq);
        assert_eq!(owner.grace.as_ref().unwrap().at(), original_at);
        assert!(
            dispatch(&mut owner, &mut a, &cancel(KILL, 3, 2)?)
                .await?
                .is_none()
        );
        assert_eq!(owner.snapshot()["control_request"], "kill");
        assert!(owner.grace.is_none());
        assert!(owner.cleanup.is_some());
        let seq = owner.policy.sequence();
        assert!(
            dispatch(&mut owner, &mut a, &cancel(CANCEL, 4, 2)?)
                .await?
                .is_none()
        );
        assert!(
            dispatch(&mut owner, &mut a, &cancel(KILL, 5, 2)?)
                .await?
                .is_none()
        );
        assert_eq!(owner.policy.sequence(), seq);
        assert_eq!(owner.snapshot()["control_request"], "kill");
        owner.retire_attachment(2);
        drop(a);
        while owner.final_result.is_none() {
            detached(&mut owner).await?;
        }
        assert_eq!(owner.pid, pid);
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        assert_eq!(initial["pid"], owner.snapshot()["pid"]);
        Ok(())
    })
}

#[test]
fn independent_admission_requires_available_scope_and_matching_predicates() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        for scope in ["root", "group", "strong"] {
            for requirement in [None, Some(true), Some(false)] {
                let mut value = spec("hold", Some(3000))?;
                value["containment"] = json!(scope);
                if let Some(want) = requirement {
                    value["required_capabilities"] = json!([["pipe_binary", want]]);
                }
                let f = independent_fixture(&value, 30_000)?;
                let owner = Owner::independent(f.reserve_and_claim()?)?;
                let intent = verified_start(&start(2, 1, &value, START_OP)?)?;
                assert_eq!(
                    owner.admits(&intent),
                    requirement != Some(false) && scopes().contains(&scope),
                    "scope={scope}, pipe_binary={requirement:?}"
                );
            }
        }
        Ok(())
    })
}

#[test]
fn independent_transport_follows_the_reserved_principal() -> io::Result<()> {
    let local = Owner::new(ids(), "local")?.snapshot();
    let remote = Owner::new(ids(), "controller")?.snapshot();
    let cap = &remote["capabilities"];
    assert_eq!(local["capabilities"]["mode"], "local_independent");
    assert_eq!(cap["mode"], "remote_independent");
    assert_eq!(cap["transport"], "agent_tls");
    assert_eq!(cap["control_transport"], "agent_tls");
    assert_eq!(
        cap["data_transport"],
        if cfg!(feature = "managed") {
            "agent_tls"
        } else {
            "none"
        }
    );
    Ok(())
}

#[test]
fn independent_layout_and_deadline_are_bound_before_acquisition() -> io::Result<()> {
    let mut v = spec("hold", None)?;
    let policy = |v: &Value| -> io::Result<bool> {
        let start = Start::parse(&start(1, 1, v, START_OP)?)?;
        Ok(independent_policy(&start.spec, capabilities()))
    };
    assert!(policy(&v)?);
    v["deadline_ms"] = json!(86_400_001);
    assert!(policy(&v).is_err());
    v["deadline_ms"] = Value::Null;
    let mut merged = spec("hold", Some(3000))?;
    merged["stderr"] = json!("merge");
    assert!(policy(&merged)?);
    merged["terminal"] = json!({"revision":1,"rows":24,"cols":80});
    assert!(!policy(&merged)?);
    v["stdout"] = json!("discard");
    v["overflow"] = json!("drop_oldest");
    assert!(policy(&v)?);
    v["output_bytes"] = json!(0);
    assert!(policy(&v).is_err());
    v["stderr"] = json!("discard");
    v["overflow"] = json!("block");
    assert!(policy(&v)?);
    v.as_object_mut().unwrap().remove("deadline_ms");
    assert!(policy(&v).is_err());
    Ok(())
}

#[test]
fn repeated_operator_stop_settles_an_unstarted_owner() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let f = independent_fixture(&spec("hold", Some(3000))?, 30_000)?;
        let mut reservation = f.reserve_and_claim()?;
        let (mut listener, authority) = reservation.listen()?;
        let endpoint = f.endpoint()?;
        let mut owner = Owner::independent(reservation)?;
        let operator = async {
            // First stop must cancel. The second takes over a negative
            // receipt with no root exit event left to wait for.
            for _ in 0..2 {
                let auth = crate::local::Authority::new(f.anchor.clone(), [2; 32]);
                crate::local::stop_owner(&endpoint, auth).await?;
            }
            f.assert_state("never_started", true)
        };
        match select(
            pin!(independent(&mut owner, &mut listener, &authority)),
            pin!(operator),
        )
        .await
        {
            Either::Left((result, _)) => panic!("owner expired before settlement: {result:?}"),
            Either::Right((result, _)) => result?,
        }
        assert!(owner.pid.is_none());
        assert_eq!(owner.epoch, 2);
        Ok(())
    })
}

#[test]
fn operator_interrupted_after_live_stop_preserves_intent_and_retention() -> io::Result<()> {
    isolated_namespace!();
    run(async {
        let mut value = spec("hold", None)?;
        value["stdout"] = json!("discard");
        value["stderr"] = json!("discard");
        value["output_bytes"] = json!(0);
        let mut f = independent_fixture(&value, 30_000)?;
        f.anchor.bytes = 0;
        let mut reservation = f.reserve_and_claim()?;
        let (mut listener, authority) = reservation.listen()?;
        let mut owner = Owner::independent(reservation)?;
        let mut first = attach(&mut owner)?;
        acquire(&mut owner, &mut first, &value).await?;
        assert!(owner.deadline.is_none());
        owner.retire_attachment(first.epoch);
        drop(first);
        let before_stop = Instant::now();
        let operator = tokio::task::spawn_blocking(move || {
            f.interrupt_live_stop()?;
            Ok::<_, io::Error>(f)
        });
        let f = match select(
            pin!(independent(&mut owner, &mut listener, &authority)),
            operator,
        )
        .await
        {
            Either::Left((result, _)) => panic!("retention ended before audit: {result:?}"),
            Either::Right((result, _)) => result.map_err(io::Error::other)??,
        };
        assert_eq!(owner.policy.reason(), Some(Termination::Cancelled));
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        assert!(owner.expires.is_some_and(|at| at > before_stop));
        listener.retire().await?;
        drop(listener);
        drop(owner);
        f.assert_vacant_record()
    })
}

fn encode(kind: u8, request: u64, epoch: u64, payload: &[u8]) -> std::io::Result<bytes::Bytes> {
    Frame::encode_context(kind, request, epoch, test_subject(kind), payload, &[1; 48])
}

// Carrier tests still own a real acquired root. The duplicate child ends are
// deliberate causal stimuli and are retained only for this test's lifetime.
async fn pipe_fixture_owner() -> io::Result<(Owner, [std::fs::File; 3])> {
    let mut owner = Owner::new(ids(), "local")?;
    let value = spec("hold", Some(20_000))?;
    assert!(
        owner
            .work
            .register(verified_start(&start(2, 1, &value, START_OP)?)?)
    );
    let mut endpoints = None;
    owner
        .acquire_with(async |spec: &Spec| {
            let mut prepared = prepare_interaction(spec).await?;
            // The test controls the pipe bytes. Keep libtest's own banner out of them.
            let null = if cfg!(windows) { "NUL" } else { "/dev/null" };
            endpoints = Some(std::mem::replace(
                &mut prepared.child,
                [
                    std::fs::File::open(null)?,
                    std::fs::File::options().write(true).open(null)?,
                    std::fs::File::options().write(true).open(null)?,
                ],
            ));
            Ok(prepared)
        })
        .await?;
    Ok((owner, endpoints.unwrap()))
}
fn quiet_attach(owner: &mut Owner) -> io::Result<TestAttachment> {
    let mut attachment = attach(owner)?;
    attachment.event_pending = Some(0);
    Ok(attachment)
}

fn test_subject(kind: u8) -> sub_wire::Subject {
    let subject = sub_wire::Subject::control([
        "aa".repeat(16).as_str(),
        "bb".repeat(16).as_str(),
        "cc".repeat(16).as_str(),
    ])
    .unwrap();
    if matches!(
        kind,
        sub_wire::WRITE
            | sub_wire::OP_STATUS
            | sub_wire::CLOSE_STDIN
            | sub_wire::CREDIT
            | sub_wire::OUTPUT
            | sub_wire::ACK
            | sub_wire::GAP
            | sub_wire::STREAM_END
    ) {
        subject.data(1).unwrap()
    } else {
        subject
    }
}
