// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

//! End-to-end integration tests for `OrchestrationContext::wait_on_any` (Part p3c, rules H43-H46).

use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{Provider, ProviderAdmin};
use duroxide::runtime::{self, RuntimeOptions, registry::ActivityRegistry};
use duroxide::{
    ActivityContext, AppErrorKind, Client, DurableHandle, DurableHandleAnyWait, DurableHandleClaim, DurableHandleError,
    Either2, ErrorDetails, EventKind, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn fast_options() -> RuntimeOptions {
    RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        ..Default::default()
    }
}

fn completed_output(status: OrchestrationStatus) -> String {
    match status {
        OrchestrationStatus::Completed { output, .. } => output,
        other => panic!("expected Completed, got {other:?}"),
    }
}

fn foreign_handle(id: &str) -> DurableHandle {
    serde_json::from_str(&format!(r#"{{"id":"{id}"}}"#)).expect("valid handle json")
}

fn assert_send<T: Send>() {}

/// Rule H43: wait_on_any snapshots mixed child + activity handle ids in input order at call time.
/// Mutating or clearing the caller's Vec afterwards cannot change the wait.
#[tokio::test]
async fn any_snapshots_mixed_ids() {
    assert_send::<DurableHandleAnyWait>();
    assert_send::<DurableHandleClaim>();

    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder()
        .register("FastAct", |_ctx: ActivityContext, inp: String| async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            Ok(format!("act:{inp}"))
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("SlowChild", |ctx: OrchestrationContext, inp: String| async move {
            ctx.schedule_timer(Duration::from_millis(200)).await;
            Ok(format!("child:{inp}"))
        })
        .register("SnapshotOwner", |ctx: OrchestrationContext, _| async move {
            let h_child = ctx.schedule_sub_orchestration("SlowChild", "c1").detach_handle()?;
            let h_act = ctx.schedule_activity("FastAct", "a1").detach_handle()?;

            let mut list = vec![h_child.clone(), h_act.clone()];
            let wait = ctx.wait_on_any(&list);
            // Mutate and clear caller's slice/Vec before polling the wait!
            list.reverse();
            list.clear();

            let (idx, claim) = wait.await?;
            assert_eq!(idx, 1, "snapshot order must remain [child, act] so act is index 1");
            assert_eq!(claim.handle(), &h_act);
            let first = claim.take()?;

            let (idx2, claim2) = ctx.wait_on_any(&[h_child]).await?;
            assert_eq!(idx2, 0);
            let second = claim2.take()?;

            Ok(format!("{first}|{second}"))
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("any-h43", "SnapshotOwner", "")
        .await
        .unwrap();
    let st = client
        .wait_for_orchestration("any-h43", Duration::from_secs(10))
        .await
        .unwrap();
    rt.shutdown(None).await;

    assert_eq!(completed_output(st), "act:a1|child:c1");
}

/// Rule H44: empty slice -> Empty; whole list revalidated at each poll before selection so any
/// missing, foreign, released, or consumed handle returns Unknown even after a ready handle.
#[tokio::test]
async fn any_revalidates_before_selection() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder()
        .register("Fast", |_ctx: ActivityContext, inp: String| async move { Ok(inp) })
        .register("Slow", |_ctx: ActivityContext, _: String| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok("late".to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("SlowChild", |ctx: OrchestrationContext, _: String| async move {
            ctx.schedule_timer(Duration::from_secs(30)).await;
            Ok("child".to_string())
        })
        .register("ValidateOwner", |ctx: OrchestrationContext, _| async move {
            // 1. Empty slice -> Empty.
            assert_eq!(ctx.wait_on_any(&[]).await.err(), Some(DurableHandleError::Empty));

            // 2. Ready handle at index 0 + foreign/absent handle at index 1 -> Unknown, and ready stays live!
            let ready = ctx.schedule_activity("Fast", "still-here").detach_handle()?;
            // Ensure `ready` settles before polling wait_on_any.
            let _ = ctx.wait_on(&ready).await?; // drop claim -> stays settled!
            let foreign = foreign_handle("other::act::h5f3a61c2d4e5b7a8_1_1");
            assert_eq!(
                ctx.wait_on_any(&[ready.clone(), foreign]).await.err(),
                Some(DurableHandleError::Unknown)
            );

            // 3. Ready at index 0 + explicitly released at index 1 -> Unknown.
            let rel = ctx.schedule_activity("Slow", "r").detach_handle()?;
            ctx.release_handle(&rel)?;
            assert_eq!(
                ctx.wait_on_any(&[ready.clone(), rel]).await.err(),
                Some(DurableHandleError::Unknown)
            );

            // 4. Ready at index 0 + already-consumed handle at index 1 -> Unknown.
            let taken = ctx.schedule_activity("Fast", "consumed").detach_handle()?;
            let _ = ctx.wait_on(&taken).await?.take()?;
            assert_eq!(
                ctx.wait_on_any(&[ready.clone(), taken]).await.err(),
                Some(DurableHandleError::Unknown)
            );

            // 5. Ready handle was NOT consumed by any of the invalid list checks above!
            let (idx, claim) = ctx.wait_on_any(std::slice::from_ref(&ready)).await?;
            assert_eq!(idx, 0);
            let val = claim.take()?;
            assert_eq!(val, "still-here");

            // 6. Sibling release invalidates a pending wait_on_any on the next poll.
            let c1 = ctx.schedule_sub_orchestration("SlowChild", "1").detach_handle()?;
            let a1 = ctx.schedule_activity("Slow", "2").detach_handle()?;
            let waiter = ctx.wait_on_any(&[c1.clone(), a1.clone()]);
            let releaser = async {
                ctx.schedule_timer(Duration::from_millis(30)).await;
                ctx.release_handle(&a1)
            };
            let (wait_res, rel_res) = ctx.join2(waiter, releaser).await;
            assert_eq!(rel_res, Ok(()));
            assert_eq!(wait_res.err(), Some(DurableHandleError::Unknown));

            ctx.release_handle(&c1)?;
            Ok("h44-ok".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("any-h44", "ValidateOwner", "")
        .await
        .unwrap();
    let st = client
        .wait_for_orchestration("any-h44", Duration::from_secs(10))
        .await
        .unwrap();
    rt.shutdown(None).await;

    assert_eq!(completed_output(st), "h44-ok");
}

/// Rule H45: lowest ready index wins on ties, reversed lists flip winner, duplicates use first
/// position, failures and cancellations qualify, and replay chooses the exact same winner.
#[tokio::test]
async fn any_replays_first_ready_poll() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder()
        .register("OkAct", |_ctx: ActivityContext, inp: String| async move { Ok(inp) })
        .register("FailAct", |_ctx: ActivityContext, inp: String| async move {
            Err(format!("boom:{inp}"))
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("CancelChild", |ctx: OrchestrationContext, _: String| async move {
            ctx.schedule_timer(Duration::from_secs(30)).await;
            Ok("never".to_string())
        })
        .register("TieOwner", |ctx: OrchestrationContext, _| async move {
            let h_ok = ctx.schedule_activity("OkAct", "good").detach_handle()?;
            let h_fail = ctx.schedule_activity("FailAct", "bad").detach_handle()?;
            let h_cancel = ctx.schedule_sub_orchestration("CancelChild", "c").detach_handle()?;
            ctx.cancel_handle(&h_cancel, "stop-it")?;

            // Wait until all three have settled (dropping claims keeps all three settled).
            let _ = ctx.wait_on(&h_ok).await?;
            let _ = ctx.wait_on(&h_fail).await?;
            let _ = ctx.wait_on(&h_cancel).await?;

            // Tie 1: [h_fail, h_ok] -> index 0 (h_fail).
            let (i1, c1) = ctx.wait_on_any(&[h_fail.clone(), h_ok.clone()]).await?;
            assert_eq!(i1, 0);
            assert_eq!(c1.handle(), &h_fail);
            drop(c1);

            // Tie 2 (reversed): [h_ok, h_fail] -> index 0 (h_ok).
            let (i2, c2) = ctx.wait_on_any(&[h_ok.clone(), h_fail.clone()]).await?;
            assert_eq!(i2, 0);
            assert_eq!(c2.handle(), &h_ok);
            drop(c2);

            // Duplicates: [h_cancel, h_ok, h_cancel] -> index 0 (first occurrence of h_cancel).
            let (i3, c3) = ctx
                .wait_on_any(&[h_cancel.clone(), h_ok.clone(), h_cancel.clone()])
                .await?;
            assert_eq!(i3, 0);
            assert_eq!(c3.handle(), &h_cancel);

            // Force a later turn so everything above replays!
            ctx.schedule_timer(Duration::from_millis(20)).await;

            // Take all three outcomes (cancelled, failed, ok).
            let r_cancel = c3.take();
            assert!(matches!(
                r_cancel,
                Err(DurableHandleError::Failed(ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { .. },
                    ..
                }))
            ));
            let (_, cf) = ctx.wait_on_any(&[h_fail.clone(), h_ok.clone()]).await?;
            let r_fail = cf.take();
            assert!(matches!(r_fail, Err(DurableHandleError::Failed(_))));
            let (_, co) = ctx.wait_on_any(std::slice::from_ref(&h_ok)).await?;
            let r_ok = co.take()?;

            Ok(format!("h45-ok:{r_ok}"))
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client.start_orchestration("any-h45", "TieOwner", "").await.unwrap();
    let st = client
        .wait_for_orchestration("any-h45", Duration::from_secs(10))
        .await
        .unwrap();
    rt.shutdown(None).await;

    assert_eq!(completed_output(st), "h45-ok:good");
}

/// Rule H46 + Design Scenario 1: wait_on_any loses a race to timer/queue without writing a wait
/// event or cancelling work; dropped claim keeps result; taking one handle before rollover and
/// the second handle after rollover schedules neither operation twice.
#[tokio::test]
async fn any_loses_race_then_takes_once() {
    #[derive(Serialize, Deserialize)]
    enum State {
        Start,
        Resume {
            pending: Vec<DurableHandle>,
            taken: Vec<String>,
        },
    }

    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let report_starts = Arc::new(AtomicUsize::new(0));
    let report_starts_c = report_starts.clone();

    let activities = ActivityRegistry::builder()
        .register("Report", move |_ctx: ActivityContext, job: String| {
            let starts = report_starts_c.clone();
            async move {
                starts.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(260)).await;
                Ok(format!("report:{job}"))
            }
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Export", |ctx: OrchestrationContext, job: String| async move {
            ctx.schedule_timer(Duration::from_millis(120)).await;
            Ok(format!("export:{job}"))
        })
        .register("MixedSupervisor", |ctx: OrchestrationContext, raw: String| async move {
            let state: State = serde_json::from_str(&raw).unwrap();
            let (mut pending, mut taken) = match state {
                State::Start => {
                    let h_report = ctx.schedule_activity("Report", "42").detach_handle()?;
                    let h_export = ctx.schedule_sub_orchestration("Export", "42").detach_handle()?;
                    (vec![h_report, h_export], Vec::new())
                }
                State::Resume { pending, taken } => (pending, taken),
            };

            // First race wait_on_any against a short 30ms timer so wait_on_any loses and drops.
            let lost = ctx
                .select2(ctx.wait_on_any(&pending), ctx.schedule_timer(Duration::from_millis(30)))
                .await;
            match lost {
                Either2::First(res) => {
                    let (idx, claim) = res?;
                    // Drop the claim once on purpose to prove H46 keeps the result, then re-wait!
                    drop(claim);
                    let (idx2, claim2) = ctx.wait_on_any(&pending).await?;
                    assert_eq!(idx2, idx);
                    taken.push(claim2.take()?);
                    pending.remove(idx2);
                }
                Either2::Second(()) => {
                    // Wait lost to timer: nothing cancelled; now wait for whichever finishes first.
                    let (idx, claim) = ctx.wait_on_any(&pending).await?;
                    taken.push(claim.take()?);
                    pending.remove(idx);
                }
            }

            if pending.is_empty() {
                Ok(taken.join("|"))
            } else {
                ctx.continue_as_new(serde_json::to_string(&State::Resume { pending, taken }).unwrap())
                    .await
            }
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration(
            "any-h46",
            "MixedSupervisor",
            serde_json::to_string(&State::Start).unwrap(),
        )
        .await
        .unwrap();
    let st = client
        .wait_for_orchestration("any-h46", Duration::from_secs(10))
        .await
        .unwrap();
    rt.shutdown(None).await;

    assert_eq!(completed_output(st), "export:42|report:42");
    assert_eq!(report_starts.load(Ordering::SeqCst), 1, "Report scheduled once");

    // Verify E1 and E2 ran across rollover, Export was scheduled once, and no wait/cancel events exist.
    let execs = store.list_executions("any-h46").await.unwrap();
    assert_eq!(execs, vec![1, 2]);
    let h1 = store.read_with_execution("any-h46", 1).await.unwrap();
    let h2 = store.read_with_execution("any-h46", 2).await.unwrap();
    let total_export_schedules = h1
        .iter()
        .chain(h2.iter())
        .filter(|e| matches!(e.kind, EventKind::SubOrchestrationScheduled { ref name, .. } if name == "Export"))
        .count();
    assert_eq!(total_export_schedules, 1, "Export scheduled once across rollover");
    assert!(
        !h1.iter()
            .any(|e| matches!(e.kind, EventKind::ActivityCancelRequested { .. })),
        "dropped wait_on_any and rollover must write no ActivityCancelRequested"
    );

    // Also verify wait_on_any losing a race against a queue dequeue writes no wait event and keeps work live.
    let q_store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let q_acts = ActivityRegistry::builder()
        .register("SlowAct", |_ctx: ActivityContext, inp: String| async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(format!("slow:{inp}"))
        })
        .build();
    let q_orchs = OrchestrationRegistry::builder()
        .register("QueueRace", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("SlowAct", "q1").detach_handle()?;
            let winner = ctx
                .select2(ctx.wait_on_any(std::slice::from_ref(&h)), ctx.dequeue_event("cmd"))
                .await;
            let cmd = match winner {
                Either2::Second(data) => data,
                Either2::First(_) => panic!("expected queue command to win first"),
            };
            // Dropped wait_on_any changed nothing; fresh wait still collects the activity result.
            let (idx, claim) = ctx.wait_on_any(&[h]).await?;
            assert_eq!(idx, 0);
            let out = claim.take()?;
            Ok(format!("{cmd}|{out}"))
        })
        .build();
    let q_rt = runtime::Runtime::start_with_options(q_store.clone(), q_acts, q_orchs, fast_options()).await;
    let q_client = Client::new(q_store.clone());
    q_client
        .start_orchestration("any-h46-q", "QueueRace", "")
        .await
        .unwrap();
    q_client.enqueue_event("any-h46-q", "cmd", "ping").await.unwrap();
    let q_st = q_client
        .wait_for_orchestration("any-h46-q", Duration::from_secs(10))
        .await
        .unwrap();
    q_rt.shutdown(None).await;
    assert_eq!(completed_output(q_st), "ping|slow:q1");

    // Also verify wait_on_any in a pre-0.4.0 execution returns Unsupported (H31/H44).
    let mut old_start = duroxide::Event::with_event_id(
        1,
        "any-old-030",
        duroxide::INITIAL_EXECUTION_ID,
        None,
        EventKind::OrchestrationStarted {
            name: "OldAny".to_string(),
            version: "1.0.0".to_string(),
            input: String::new(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status: None,
            carried_handles: None,
            owned_activities_unsupported: None,
        },
    );
    old_start.duroxide_version = "0.3.0".to_string();
    let mut engine = duroxide::runtime::replay_engine::ReplayEngine::new(
        "any-old-030".to_string(),
        duroxide::INITIAL_EXECUTION_ID,
        vec![old_start],
    );
    let old_handler = Arc::new(duroxide::runtime::FnOrchestration(
        |ctx: OrchestrationContext, _inp: String| async move {
            let empty_err = ctx.wait_on_any(&[]).await.err();
            assert_eq!(empty_err, Some(DurableHandleError::Unsupported));
            let f = foreign_handle("any-old-030::act::h5f3a61c2d4e5b7a8_1_1");
            let list_err = ctx.wait_on_any(std::slice::from_ref(&f)).await.err();
            assert_eq!(list_err, Some(DurableHandleError::Unsupported));
            Ok("old-any-unsupported".to_string())
        },
    ));
    let old_res = engine.execute_orchestration(
        old_handler,
        String::new(),
        "OldAny".to_string(),
        "1.0.0".to_string(),
        "w1",
    );
    assert!(
        matches!(old_res, duroxide::runtime::replay_engine::TurnResult::Completed(ref s) if s == "old-any-unsupported"),
        "got {old_res:?}"
    );
}
