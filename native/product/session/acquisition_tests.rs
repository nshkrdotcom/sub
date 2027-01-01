use super::*;
use serde_json::json;
use std::{cell::Cell, io, time::Duration};
use sub_core::{
    lifecycle::CleanupState,
    owner::{Acquisition, Termination},
};
use sub_guardian::workload::{self as custody, Next};
use sub_wire::spec::Start;

#[test]
fn custody_child() -> io::Result<()> {
    match std::env::var("SUB_CUSTODY_CHILD").as_deref() {
        Ok("closed") => assert_eq!(io::Read::read(&mut io::stdin(), &mut [0])?, 0),
        Ok("hold") => loop {
            std::thread::park();
        },
        _ => {}
    }
    Ok(())
}

fn owner(mode: &str, managed: bool) -> io::Result<Session> {
    let mut owner = Session::new(["01".repeat(16), "02".repeat(16), "03".repeat(16)], || {
        json!({})
    })?;
    let mut env = vec![("SUB_CUSTODY_CHILD".to_owned(), mode.to_owned())];
    if let Ok(root) = std::env::var("SystemRoot") {
        env.push(("SystemRoot".into(), root));
    }
    let start: Start = serde_json::from_value(json!({
        "op_id":"04".repeat(16), "spec_digest":"05".repeat(32),
        "spec": {"executable":std::env::current_exe()?,
            "args":["--exact","session::acquisition_tests::custody_child","--nocapture"],
            "cwd":std::env::current_dir()?,"env":env,
            "containment":if cfg!(windows) {"strong"} else {"root"},
            "stdin":"closed","stdout":if managed {"capture"} else {"discard"},"stderr":"discard",
            "bootstrap":null,"deadline_ms":null,"idle_timeout_ms":null,"drain_timeout_ms":1000,
            "required_capabilities":[],"overflow":"block","output_bytes":if managed {4096} else {0},
            "retention_ms":1000,"cancel_plan":[["kill",0]]}
    }))?;
    assert!(owner.register(start));
    Ok(owner)
}

fn run(test: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(Duration::from_secs(10), test).await? })
}

#[test]
fn disabled_custody_waits_and_stops_without_stream_debt() -> io::Result<()> {
    run(async {
        for mode in ["closed", "hold"] {
            let mut owner = owner(mode, false)?;
            owner.acquire().await?;
            assert!(owner.interaction().is_none());
            assert!(!owner.interaction_facts.selected);
            assert_eq!(owner.interaction_facts.retained_bytes, 0);
            if mode == "hold" {
                owner.stop(Termination::Cancelled);
            }
            let mut attachment = owner.attach(
                1,
                futures_util::stream::pending(),
                sub_wire::writer(tokio::io::sink()),
                1,
            )?;
            while owner.final_result.is_none() {
                step(&mut owner, Some(&mut attachment))
                    .await
                    .map_err(io::Error::from)?;
            }
            assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
            assert_eq!(
                owner.final_result.as_ref().unwrap()["stream_summaries"],
                json!({})
            );
            assert_eq!(
                owner.final_result.as_ref().unwrap()["output_complete"],
                true
            );
            if mode == "closed" {
                assert!(owner.status.unwrap().success());
            }
        }
        Ok(())
    })
}

#[test]
fn post_preparation_refusal_never_enters_the_launch_permit() -> io::Result<()> {
    run(async {
        let mut owner = owner("hold", false)?;
        let prepared = Cell::new(false);
        let result = owner
            .acquire_with(
                async |spec: &sub_wire::spec::Spec| {
                    let result = prepare_interaction(spec).await?;
                    prepared.set(true);
                    Ok(result)
                },
                || {
                    assert!(prepared.get());
                    Err(io::ErrorKind::Interrupted.into())
                },
            )
            .await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(owner.policy.acquisition(), Acquisition::Refused);
        assert!(owner.acquired.is_none());
        Ok(())
    })
}

#[test]
fn execution_budget_expires_during_pending_preparation() -> io::Result<()> {
    run(async {
        let mut owner = owner("hold", false)?;
        owner.admitted_spec.as_mut().unwrap().deadline_ms = Some(100);
        let entered = Cell::new(false);
        let launch_checked = Cell::new(false);
        let result = owner
            .acquire_with(
                async |_| {
                    entered.set(true);
                    std::future::pending().await
                },
                || {
                    launch_checked.set(true);
                    Ok(())
                },
            )
            .await;
        assert!(entered.get());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(!launch_checked.get());
        assert_eq!(owner.policy.acquisition(), Acquisition::Refused);
        assert!(owner.acquired.is_none());
        assert!(owner.deadline.is_none());
        Ok(())
    })
}

#[test]
fn fatal_managed_loss_preserves_incomplete_evidence_and_exact_custody() -> io::Result<()> {
    run(async {
        let mut owner = owner("hold", true)?;
        owner.acquire().await?;
        let original = owner.pid;
        finish_owner(&mut owner, Termination::SpoolFailure).await;
        assert_eq!(owner.pid, original);
        assert!(owner.interaction().is_none());
        assert!(owner.interaction_facts.failed);
        assert!(!owner.interaction_facts.output_complete);
        assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
        assert!(owner.status.is_some());
        owner.finalize();
        assert_eq!(
            owner.final_result.as_ref().unwrap()["output_complete"],
            false
        );
        Ok(())
    })
}

#[test]
fn refusal_no_execution_and_post_create_failure_keep_distinct_custody() -> io::Result<()> {
    run(async {
        let mut refused = owner("hold", false)?;
        assert!(
            refused
                .acquire_with(
                    async |_| Err(io::ErrorKind::PermissionDenied.into()),
                    || panic!("preparation failed before permit")
                )
                .await
                .is_err()
        );
        assert_eq!(refused.policy.acquisition(), Acquisition::Refused);
        assert!(refused.acquired.is_none());

        let mut absent = owner("hold", false)?;
        absent.admitted_spec.as_mut().unwrap().executable = std::env::current_exe()?
            .join("not-an-executable")
            .to_string_lossy()
            .into_owned();
        assert!(absent.acquire().await.is_err());
        assert_eq!(absent.policy.acquisition(), Acquisition::NoExecution);
        assert!(absent.acquired.is_none());

        let mut acquired = owner("hold", false)?;
        acquired.fail_pid = true;
        assert!(acquired.acquire().await.is_err());
        assert_eq!(acquired.policy.acquisition(), Acquisition::Acquired);
        let original = acquired.root().unwrap().pid()?;
        assert!(original > 0 && acquired.pid.is_none());
        finish_owner(&mut acquired, Termination::SpawnError).await;
        assert_eq!(acquired.cleanup_state(), CleanupState::Confirmed);
        assert!(acquired.status.is_some());
        Ok(())
    })
}

#[test]
fn natural_exit_and_managed_fault_preserve_the_first_execution_decision() -> io::Result<()> {
    run(async {
        for natural_first in [true, false] {
            let mut owner = owner(if natural_first { "closed" } else { "hold" }, true)?;
            owner.acquire().await?;
            let mut attachment = owner.attach(
                1,
                futures_util::stream::pending::<io::Result<bytes::Bytes>>(),
                sub_wire::writer(tokio::io::sink()),
                1,
            )?;
            if natural_first {
                let status = owner.root_mut().unwrap().wait().await?;
                custody::apply_next(
                    &mut owner.custody,
                    Some(&mut attachment),
                    Next::Root(Ok(status)),
                )
                .map_err(io::Error::from)?;
                owner.synchronize()?;
            }
            owner.interaction_mut().unwrap().withdraw()?;
            apply_interaction(&mut owner, Ok(sub_interaction::Progress::Failed))
                .map_err(io::Error::from)?;
            // A diagnosed managed stream failure alone never requests custody
            // termination. Explicit fixture cleanup is a separate decision.
            assert!(owner.policy.reason().is_none());
            if !natural_first {
                assert_eq!(owner.root().unwrap().pid()?, owner.pid.unwrap());
            }
            finish_owner(&mut owner, Termination::SpoolFailure).await;
            owner.finalize();
            assert_eq!(owner.cleanup_state(), CleanupState::Confirmed);
            assert_eq!(
                owner.policy.reason(),
                if natural_first {
                    None
                } else {
                    Some(Termination::SpoolFailure)
                }
            );
            assert_eq!(
                owner.final_result.as_ref().unwrap()["output_complete"],
                false
            );
        }
        Ok(())
    })
}
