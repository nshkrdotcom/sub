//! One authenticated request owns one private guardian process. Only the
//! guardian issues challenges and decides expiry. No catalog or reattachment.
use super::*;
use std::process::Stdio;
use sub_core::{
    owner::Termination,
    retention::{Channel, MAX_CREDIT},
};
use sub_guardian::workload::{Workload, finish_owner, step};
use tokio::process::Command;

const RENEW: Duration = Duration::from_secs(1);

fn accept(
    expected: &[u8; 32],
    actual: Option<[u8; 32]>,
    now: Instant,
    end: Instant,
) -> io::Result<()> {
    if now >= end || actual.as_ref() != Some(expected) {
        return Err(denied());
    }
    Ok(())
}

#[test]
fn expiry_and_stale_echo_cannot_renew() {
    let end = Instant::now() + IO;
    let before = end - RENEW;
    assert!(accept(&[1; 32], Some([1; 32]), before, end).is_ok());
    for echo in [None, Some([2; 32])] {
        assert!(accept(&[1; 32], echo, before, end).is_err());
    }
    assert!(accept(&[1; 32], Some([1; 32]), end, end).is_err());
}

impl Agent {
    pub(super) async fn direct(
        self: &Arc<Self>,
        mut tls: Tls,
        access: &Access,
        b: Value,
        mut reply: Value,
        deadline: Instant,
    ) -> io::Result<()> {
        let _slot = self.relay.try_acquire().map_err(|_| denied())?;
        let _bytes = self
            .bytes
            .try_acquire_many(4 * LIMIT as u32)
            .map_err(|_| denied())?;
        keys(&b, "host_id namespace_id profile_id profile_sha256 args")?;
        let ns = id(&b["namespace_id"])?;
        if b["host_id"] != self.host.host_id
            || !access.rights.iter().any(|r| r == "direct")
            || !access.namespaces.iter().any(|n| n == ns)
            || access.principal.is_empty()
            || (!self.host.namespaces.is_empty()
                && !self
                    .host
                    .namespaces
                    .get(ns)
                    .is_some_and(|i| !i.retired && i.principal == access.principal))
        {
            return Err(denied());
        }
        let spec = self
            .profile_async(access, &b)
            .await?
            .direct_spec(&b["args"])?;
        let start = serde_json::to_vec(
            &json!({"op_id":reply["call_id"],"spec_digest":hash(&serde_json::to_vec(&spec)?),"spec":spec}),
        )?;
        if start.len() > LIMIT || Instant::now() >= deadline {
            return Err(denied());
        }
        let mut child = Command::new(env::current_exe()?)
            .arg("--direct-owner")
            .arg(ns)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut tx = child.stdin.take().ok_or_else(invalid)?;
        let mut rx = child.stdout.take().ok_or_else(invalid)?;
        let result = async {
            timeout_at(deadline, async {
                tx.write_u32(start.len() as u32).await?;
                tx.write_all(&start).await?;
                reply["status"] = json!("ok");
                reply["body"] = json!({"host_id":self.host.host_id,"namespace_id":ns});
                send(&mut tls, &reply).await
            })
            .await??;
            loop {
                let n = timeout(IO + RENEW, rx.read_u32()).await?? as usize;
                if n == 0 || n > LIMIT {
                    return Err(invalid());
                }
                let mut packet = vec![0; n];
                timeout(IO, async {
                    rx.read_exact(&mut packet).await?;
                    tls.write_u32(n as u32).await?;
                    tls.write_all(&packet).await?;
                    tls.flush().await
                })
                .await??;
                if n != 32 {
                    return Ok(());
                }
                timeout(IO, async {
                    if tls.read_u32().await? != 32 {
                        return Err(denied());
                    }
                    let mut echo = [0; 32];
                    tls.read_exact(&mut echo).await?;
                    tx.write_all(&echo).await
                })
                .await??;
            }
        }
        .await;
        drop(tx);
        drop(rx);
        child.wait().await?;
        result
    }
}

fn emit(data: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut out = io::stdout().lock();
    out.write_all(&(data.len() as u32).to_be_bytes())?;
    out.write_all(data)?;
    out.flush()
}

pub(super) fn owner() -> io::Result<()> {
    use std::io::Read;
    let mut len = [0; 4];
    io::stdin().read_exact(&mut len)?;
    let n = u32::from_be_bytes(len) as usize;
    if n > LIMIT {
        return Err(invalid());
    }
    let mut input = vec![0; n];
    io::stdin().read_exact(&mut input)?;
    let start: spec::Start = serde_json::from_slice(&input)?;
    start.spec.validate()?;
    let mut owner = Workload::new(
        [
            env::args().nth(2).ok_or_else(invalid)?,
            start.op_id.as_str().to_owned(),
            hex::encode(&sub_custody::random()?[..16]),
        ],
        sub_native::startup::capabilities,
    )?;
    if !owner.register(start) || !owner.select_direct_profile() {
        return Err(invalid());
    }
    // Anonymous child stdio is synchronous on Windows. A single bounded
    // reader observes gateway death even while workload I/O is idle.
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    std::thread::spawn(move || {
        let mut echo = [0; 32];
        while io::stdin().read_exact(&mut echo).is_ok() {
            if tx.blocking_send(echo).is_err() {
                break;
            }
        }
    });
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let (ready, admitted) = tokio::sync::oneshot::channel();
            let mut ready = Some(ready);
            let renew = async {
                loop {
                    let challenge = sub_custody::random()?;
                    let end = Instant::now() + IO;
                    emit(&challenge)?;
                    accept(
                        &challenge,
                        timeout_at(end, rx.recv()).await?,
                        Instant::now(),
                        end,
                    )?;
                    if let Some(signal) = ready.take() {
                        signal.send(end).map_err(|_| invalid())?;
                    }
                    match timeout(RENEW, rx.recv()).await {
                        Ok(_) => return Err::<Value, _>(denied()),
                        Err(_) => continue,
                    }
                }
            };
            let outcome = match select(
                pin!(renew),
                pin!(async {
                    owner.acquisition_at = Some(admitted.await.map_err(|_| invalid())?);
                    execute(&mut owner).await
                }),
            )
            .await
            {
                Either::Left((r, _)) | Either::Right((r, _)) => r,
            };
            finish_owner(&mut owner, Termination::Cancelled).await;
            emit(&serde_json::to_vec(&outcome?)?)
        })
}

async fn execute(owner: &mut Workload) -> io::Result<Value> {
    owner.acquire().await?;
    while owner.final_result.is_none() {
        step::<
            futures_util::stream::Pending<io::Result<Bytes>>,
            Box<dyn futures_util::Sink<Bytes, Error = io::Error> + Unpin + Send>,
        >(owner, None)
        .await
        .map_err(io::Error::from)?;
    }
    let mut result = owner.final_result.clone().ok_or_else(invalid)?;
    let pipes = owner.pipes_mut().ok_or_else(invalid)?;
    for (channel, name) in [(Channel::Stdout, "stdout"), (Channel::Stderr, "stderr")] {
        let mut data = Vec::new();
        let end = pipes.summary(channel).map_err(|_| invalid())?.retained_end;
        while (data.len() as u64) < end {
            let part = pipes
                .prepare_delivery(channel, data.len() as u64, MAX_CREDIT)
                .map_err(|_| invalid())?
                .ok_or_else(invalid)?;
            if part.bytes.is_empty() {
                return Err(invalid());
            }
            data.extend_from_slice(part.bytes);
            let ticket = part.ticket;
            pipes.settle(ticket)?;
        }
        result[name] = json!(STANDARD.encode(data));
    }
    Ok(result)
}
