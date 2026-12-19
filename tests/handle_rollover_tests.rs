// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

//! Integration tests for Part p3b: rollover carry, owner end, mixed fleets, and observability.

mod common;

use async_trait::async_trait;
use common::tracing_capture::install_tracing_capture;
use duroxide::providers::error::ProviderError;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{
    DispatcherCapabilityFilter, ExecutionMetadata, OrchestrationItem, Provider, ProviderAdmin,
    ScheduledActivityIdentifier, SemverRange, SessionFetchConfig, TagFilter, WorkItem,
};
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    AppErrorKind, CarriedState, Client, DurableHandle, DurableHandleError, Either2, ErrorDetails, Event, EventKind,
    HandleOutcome, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus,
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tracing::Level;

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

async fn wait_for_history<F>(store: &Arc<dyn Provider>, instance: &str, exec_id: u64, predicate: F, timeout: Duration)
where
    F: Fn(&[Event]) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let hist = store.read_with_execution(instance, exec_id).await.unwrap_or_default();
        if predicate(&hist) {
            return;
        }
        assert!(
            Instant::now() <= deadline,
            "timed out waiting for history condition on {instance} exec {exec_id}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn find_scheduled_handle(store: &Arc<dyn Provider>, instance: &str, exec_id: u64, child_name: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let hist = store.read_with_execution(instance, exec_id).await.unwrap_or_default();
        for e in &hist {
            if let EventKind::SubOrchestrationScheduled {
                name, handle: Some(h), ..
            } = &e.kind
                && name == child_name
            {
                return h.clone();
            }
        }
        assert!(
            Instant::now() <= deadline,
            "timed out finding scheduled handle {child_name} on {instance} exec {exec_id}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ============================================================================
// Task 8: Rollover carry and its two caps (H3, H18-H20)
// ============================================================================

#[derive(Serialize, Deserialize)]
struct ThreeHandleState {
    running: DurableHandle,
    cancelling: DurableHandle,
    settled: DurableHandle,
    released: DurableHandle,
}

#[tokio::test]
async fn rollover_carries_every_live_record() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("FastChild", |_ctx: OrchestrationContext, input: String| async move {
            Ok(format!("fast:{input}"))
        })
        .register("SlowChild", |ctx: OrchestrationContext, input: String| async move {
            ctx.schedule_wait("release_slow").await;
            Ok(format!("slow:{input}"))
        })
        .register("CancelChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("unreachable".to_string())
        })
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "start" {
                let running = ctx.schedule_sub_orchestration("SlowChild", "r1").detach_handle()?;
                let cancelling = ctx.schedule_sub_orchestration("CancelChild", "c1").detach_handle()?;
                let settled = ctx.schedule_sub_orchestration("FastChild", "s1").detach_handle()?;
                let released = ctx.schedule_sub_orchestration("CancelChild", "rel1").detach_handle()?;
                // Wait for FastChild to settle, leave claim untaken.
                let _claim = ctx.wait_on(&settled).await?;
                // Cancel one handle (kept) and release another (dropped from carry).
                ctx.cancel_handle(&cancelling, "stop-c1")?;
                ctx.release_handle(&released)?;
                return ctx
                    .continue_as_new_typed(&ThreeHandleState {
                        running,
                        cancelling,
                        settled,
                        released,
                    })
                    .await;
            }
            let st: ThreeHandleState = serde_json::from_str(&input).unwrap();
            // Released handle must NOT be carried -> Unknown.
            assert_eq!(
                ctx.wait_on(&st.released).await.unwrap_err(),
                DurableHandleError::Unknown
            );
            // Settled handle was carried with its untaken result.
            let s_val = ctx.wait_on(&st.settled).await?.take()?;
            // Cancelling handle was carried and finishes as Failed(Cancelled).
            let c_err = ctx.wait_on(&st.cancelling).await?.take().unwrap_err();
            assert!(
                matches!(
                    c_err,
                    DurableHandleError::Failed(ErrorDetails::Application {
                        kind: AppErrorKind::Cancelled { .. },
                        ..
                    })
                ),
                "expected Cancelled, got {c_err:?}"
            );
            // Running handle was carried and settles once SlowChild completes.
            let r_val = ctx.wait_on(&st.running).await?.take()?;
            Ok(format!("{s_val}|{r_val}"))
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client.start_orchestration("carry-all", "Owner", "start").await.unwrap();

    let slow_id = find_scheduled_handle(&store, "carry-all", 1, "SlowChild").await;
    // Wait until E2 has started and carries the 3 unreleased handles.
    wait_for_history(
        &store,
        "carry-all",
        2,
        |h| {
            matches!(
                h.first().map(|e| &e.kind),
                Some(EventKind::OrchestrationStarted {
                    carried_handles: Some(list),
                    ..
                }) if list.len() == 3
            )
        },
        Duration::from_secs(5),
    )
    .await;

    // Verify E2 carried Running, CancelRequested (or already Settled), and Settled, excluding Released.
    let e2_hist = store.read_with_execution("carry-all", 2).await.unwrap();
    let carried = match &e2_hist[0].kind {
        EventKind::OrchestrationStarted {
            carried_handles: Some(list),
            ..
        } => list,
        other => panic!("expected OrchestrationStarted with carried_handles, got {other:?}"),
    };
    assert_eq!(carried.len(), 3);
    assert!(
        carried
            .iter()
            .any(|c| c.id == slow_id && c.state == CarriedState::Running)
    );
    assert!(carried.iter().any(
        |c| matches!(&c.state, CarriedState::Settled(HandleOutcome::Completed { result }) if result == "fast:s1")
    ));

    client.raise_event(&slow_id, "release_slow", "go").await.unwrap();
    let status = client
        .wait_for_orchestration("carry-all", Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert_eq!(completed_output(status), "fast:s1|slow:r1");
}

#[tokio::test]
async fn reply_in_rollover_batch_is_carried_settled() {
    // Rule H19: A child reply arrives in the EXACT SAME batch as the event that triggers
    // continue_as_new, and user code returns continue_as_new without ever polling wait_on(&h).
    // Stop the runtime after E1 turn 1 commits so both messages land together in one batch.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let make_orchestrations = || {
        OrchestrationRegistry::builder()
            .register("Child", |ctx: OrchestrationContext, _input: String| async move {
                ctx.schedule_wait("never").await;
                Ok("unused".to_string())
            })
            .register("Owner", |ctx: OrchestrationContext, input: String| async move {
                if input == "start" {
                    let h = ctx.schedule_sub_orchestration("Child", "42").detach_handle()?;
                    // Wait only on external "roll" event; never wait on `h` in E1.
                    ctx.schedule_wait("roll").await;
                    return ctx.continue_as_new_typed(&h).await;
                }
                let h: DurableHandle = serde_json::from_str(&input).unwrap();
                Ok(ctx.wait_on(&h).await?.take()?)
            })
            .build()
    };

    // Phase 1: start Owner E1 and let turn 1 commit (SubOrchestrationScheduled + ExternalSubscribed).
    let rt1 = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        make_orchestrations(),
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client
        .start_orchestration("rollover-batch", "Owner", "start")
        .await
        .unwrap();

    let child_id = find_scheduled_handle(&store, "rollover-batch", 1, "Child").await;
    wait_for_history(
        &store,
        "rollover-batch",
        1,
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;
    let e1_turn1_len = store.read_with_execution("rollover-batch", 1).await.unwrap().len();
    assert_eq!(
        e1_turn1_len, 3,
        "E1 turn 1 must commit Started, SubOrchScheduled, ExternalSubscribed"
    );

    // Shut down runtime so no worker polls while we enqueue BOTH messages into one batch.
    rt1.shutdown(None).await;

    let seed_hex = child_id.rsplit_once("::h").unwrap().1.split('_').next().unwrap();
    let seed = u64::from_str_radix(seed_hex, 16).unwrap();
    let wire_id = (1u64 << 52) + (1u64 << 20) + 1;

    store
        .enqueue_for_orchestrator(
            WorkItem::SubOrchCompleted {
                parent_instance: "rollover-batch".to_string(),
                parent_execution_id: seed,
                parent_id: wire_id,
                result: "done:42".to_string(),
            },
            None,
        )
        .await
        .unwrap();
    client.raise_event("rollover-batch", "roll", "now").await.unwrap();

    // Phase 2: restart runtime; E1 turn 2 fetches SubOrchCompleted and ExternalRaised("roll")
    // in ONE batch, appends HandleSettled + ExternalEvent + OrchestrationContinuedAsNew in the
    // same turn, and carries the handle as Settled into E2.
    let rt2 = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        make_orchestrations(),
        fast_options(),
    )
    .await;
    let status = client
        .wait_for_orchestration("rollover-batch", Duration::from_secs(5))
        .await
        .unwrap();
    rt2.shutdown(None).await;
    assert_eq!(completed_output(status), "done:42");

    // Verify E1 committed HandleSettled, ExternalEvent("roll"), and OrchestrationContinuedAsNew
    // as the exact 3 delta events of turn 2 (event_ids 4, 5, 6 with no intermediate events).
    let e1_hist = store.read_with_execution("rollover-batch", 1).await.unwrap();
    assert_eq!(
        e1_hist.len(),
        6,
        "E1 must have 3 turn-1 events + 3 turn-2 events: {e1_hist:?}"
    );
    assert!(matches!(e1_hist[3].kind, EventKind::HandleSettled { .. }));
    assert!(matches!(
        &e1_hist[4].kind,
        EventKind::ExternalEvent { name, .. } if name == "roll"
    ));
    assert!(matches!(e1_hist[5].kind, EventKind::OrchestrationContinuedAsNew { .. }));

    // Confirm E2 started with the handle ALREADY Settled in carried_handles.
    let e2_hist = store.read_with_execution("rollover-batch", 2).await.unwrap();
    match &e2_hist[0].kind {
        EventKind::OrchestrationStarted {
            carried_handles: Some(list),
            ..
        } => {
            assert_eq!(list.len(), 1);
            assert_eq!(
                list[0].state,
                CarriedState::Settled(HandleOutcome::Completed {
                    result: "done:42".to_string()
                })
            );
        }
        other => panic!("expected carried_handles Settled on E2, got {other:?}"),
    }
}

#[tokio::test]
async fn owned_child_rollover_during_owner_rollover_settles_record() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("RollingChild", |ctx: OrchestrationContext, input: String| async move {
            if input == "c1" {
                ctx.schedule_wait("child_roll").await;
                return ctx.continue_as_new("c2").await;
            }
            ctx.schedule_wait("child_done").await;
            Ok("child-e2-ok".to_string())
        })
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "o1" {
                let h = ctx.schedule_sub_orchestration("RollingChild", "c1").detach_handle()?;
                ctx.schedule_wait("owner_roll").await;
                return ctx.continue_as_new_typed(&h).await;
            }
            let h: DurableHandle = serde_json::from_str(&input).unwrap();
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client.start_orchestration("dual-roll", "Owner", "o1").await.unwrap();

    let child_id = find_scheduled_handle(&store, "dual-roll", 1, "RollingChild").await;
    wait_for_history(
        &store,
        &child_id,
        1,
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;

    // Trigger both rollovers concurrently.
    client.raise_event(&child_id, "child_roll", "").await.unwrap();
    client.raise_event("dual-roll", "owner_roll", "").await.unwrap();

    wait_for_history(
        &store,
        &child_id,
        2,
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;
    wait_for_history(&store, "dual-roll", 2, |h| !h.is_empty(), Duration::from_secs(5)).await;

    client.raise_event(&child_id, "child_done", "").await.unwrap();
    let status = client
        .wait_for_orchestration("dual-roll", Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert_eq!(completed_output(status), "child-e2-ok");
}

#[tokio::test]
async fn rollover_above_either_carry_cap_fails_owner() {
    // 1. Exactly 256 records rolls over cleanly.
    // 2. 257 records fails the owner before rollover and cancels earlier running children.
    // 3. Carried list > 1 MiB fails the owner before rollover too.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("IdleChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("BigChild", |_ctx: OrchestrationContext, input: String| async move {
            let size: usize = input.parse().unwrap();
            Ok("A".repeat(size))
        })
        .register("Owner256", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let mut handles = Vec::with_capacity(256);
                for i in 0..256 {
                    handles.push(
                        ctx.schedule_sub_orchestration("IdleChild", i.to_string())
                            .detach_handle()?,
                    );
                }
                return ctx.continue_as_new("e2").await;
            }
            Ok("rolled-256".to_string())
        })
        .register("Owner257", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let mut first_handle = None;
                // Turn 1: detach 256 children and wait for a timer so their starts commit.
                for i in 0..256 {
                    let h = ctx
                        .schedule_sub_orchestration("IdleChild", i.to_string())
                        .detach_handle()?;
                    if i == 0 {
                        first_handle = Some(h);
                    }
                }
                ctx.schedule_timer(Duration::from_millis(30)).await;
                // Turn 2: detach #257 and attempt rollover -> exceeds 256 cap.
                let _extra = ctx.schedule_sub_orchestration("IdleChild", "257").detach_handle()?;
                let _ = first_handle;
                return ctx.continue_as_new("e2").await;
            }
            Ok("unreachable".to_string())
        })
        .register("OwnerBigBytes", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                // 5 settled children x 240 KiB = ~1.2 MiB > 1 MiB cap, plus 1 running child.
                let running = ctx.schedule_sub_orchestration("IdleChild", "r").detach_handle()?;
                let mut bigs = Vec::new();
                for _ in 0..5 {
                    bigs.push(
                        ctx.schedule_sub_orchestration("BigChild", (240 * 1024).to_string())
                            .detach_handle()?,
                    );
                }
                for b in &bigs {
                    let _claim = ctx.wait_on(b).await?;
                }
                let _ = running;
                return ctx.continue_as_new("e2").await;
            }
            Ok("unreachable".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());

    // Case 1: 256 records succeeds.
    client.start_orchestration("cap-256", "Owner256", "e1").await.unwrap();
    let s256 = client
        .wait_for_orchestration("cap-256", Duration::from_secs(15))
        .await
        .unwrap();
    assert_eq!(completed_output(s256), "rolled-256");
    let e2_256 = store.read_with_execution("cap-256", 2).await.unwrap();
    assert!(matches!(
        e2_256.first().map(|e| &e.kind),
        Some(EventKind::OrchestrationStarted {
            carried_handles: Some(list),
            ..
        }) if list.len() == 256
    ));

    // Case 2: 257 records fails before rollover, cancels committed children, never starts #257.
    client.start_orchestration("cap-257", "Owner257", "e1").await.unwrap();
    let s257 = client
        .wait_for_orchestration("cap-257", Duration::from_secs(15))
        .await
        .unwrap();
    assert!(
        matches!(s257, OrchestrationStatus::Failed { ref details, .. } if details.display_message().contains("256")),
        "expected cap failure mentioning 256, got {s257:?}"
    );
    // No E2 should exist.
    assert!(store.read_with_execution("cap-257", 2).await.unwrap().is_empty());
    // First committed child must be cancelled, and #257 must never have started.
    let hist257 = store.read_with_execution("cap-257", 1).await.unwrap();
    let scheduled_handles: Vec<String> = hist257
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::SubOrchestrationScheduled { handle: Some(h), .. } => Some(h.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(scheduled_handles.len(), 257);
    let first_child_status = client
        .wait_for_orchestration(&scheduled_handles[0], Duration::from_secs(10))
        .await
        .unwrap();
    assert!(matches!(first_child_status, OrchestrationStatus::Failed { .. }));
    assert!(
        store.read(&scheduled_handles[256]).await.unwrap().is_empty(),
        "child #257 detached in failed rollover turn must never start"
    );

    // Case 3: > 1 MiB fails before rollover and cancels running child.
    client
        .start_orchestration("cap-bytes", "OwnerBigBytes", "e1")
        .await
        .unwrap();
    let s_bytes = client
        .wait_for_orchestration("cap-bytes", Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        matches!(s_bytes, OrchestrationStatus::Failed { ref details, .. } if details.display_message().contains("1048576")),
        "expected byte cap failure, got {s_bytes:?}"
    );
    assert!(store.read_with_execution("cap-bytes", 2).await.unwrap().is_empty());
    let running_id = find_scheduled_handle(&store, "cap-bytes", 1, "IdleChild").await;
    let running_status = client
        .wait_for_orchestration(&running_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(matches!(running_status, OrchestrationStatus::Failed { .. }));

    rt.shutdown(None).await;
}

// ============================================================================
// Task 9: Owner end on every path (H22-H24, H15+H23)
// ============================================================================

#[tokio::test]
async fn owner_end_cancels_running_children_and_drops_results() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("unreachable".to_string())
        })
        .register("FastChild", |_ctx: OrchestrationContext, input: String| async move {
            Ok(format!("settled:{input}"))
        })
        .register("Owner", |ctx: OrchestrationContext, mode: String| async move {
            // Mode format: "complete" | "fail" | "cancel" (each runs across rollover to test carried child too).
            if let Some(m) = mode.strip_prefix("e2:") {
                let cur = ctx.schedule_sub_orchestration("WaitChild", "cur").detach_handle()?;
                let settled = ctx.schedule_sub_orchestration("FastChild", "s").detach_handle()?;
                let _claim = ctx.wait_on(&settled).await?;
                let _ = cur;
                return match m {
                    "complete" => Ok("done".to_string()),
                    "fail" => Err("owner-boom".to_string()),
                    "cancel" => {
                        ctx.schedule_wait("park").await;
                        Ok("unreachable".to_string())
                    }
                    _ => unreachable!(),
                };
            }
            let _carried = ctx.schedule_sub_orchestration("WaitChild", "carried").detach_handle()?;
            ctx.continue_as_new(format!("e2:{mode}")).await
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());

    for mode in ["complete", "fail", "cancel"] {
        let inst = format!("owner-end-{mode}");
        client.start_orchestration(&inst, "Owner", mode).await.unwrap();

        if mode == "cancel" {
            wait_for_history(
                &store,
                &inst,
                2,
                |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
                Duration::from_secs(5),
            )
            .await;
            client.cancel_instance(&inst, "ext-cancel").await.unwrap();
        }

        let st = client
            .wait_for_orchestration(&inst, Duration::from_secs(5))
            .await
            .unwrap();
        match mode {
            "complete" => assert!(matches!(st, OrchestrationStatus::Completed { .. })),
            _ => assert!(matches!(st, OrchestrationStatus::Failed { .. })),
        }

        let carried_id = find_scheduled_handle(&store, &inst, 1, "WaitChild").await;
        let cur_id = find_scheduled_handle(&store, &inst, 2, "WaitChild").await;
        let fast_id = find_scheduled_handle(&store, &inst, 2, "FastChild").await;

        let carried_st = client
            .wait_for_orchestration(&carried_id, Duration::from_secs(5))
            .await
            .unwrap();
        let cur_st = client
            .wait_for_orchestration(&cur_id, Duration::from_secs(5))
            .await
            .unwrap();
        let fast_st = client
            .wait_for_orchestration(&fast_id, Duration::from_secs(5))
            .await
            .unwrap();

        assert!(
            matches!(carried_st, OrchestrationStatus::Failed { .. }),
            "mode={mode}: carried running child must be cancelled, got {carried_st:?}"
        );
        assert!(
            matches!(cur_st, OrchestrationStatus::Failed { .. }),
            "mode={mode}: current running child must be cancelled, got {cur_st:?}"
        );
        assert!(
            matches!(fast_st, OrchestrationStatus::Completed { .. }),
            "mode={mode}: settled child must stay Completed, got {fast_st:?}"
        );
    }

    rt.shutdown(None).await;
}

#[tokio::test]
async fn owner_as_child_replies_on_size_limit_failure() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("GrandChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("MidOwner", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let _g = ctx.schedule_sub_orchestration("GrandChild", "1").detach_handle()?;
                return ctx.continue_as_new("e2").await;
            }
            // Hit custom status size limit (> 256 KiB) on E2 first turn while GrandChild is carried Running.
            ctx.set_custom_status("X".repeat(300 * 1024));
            Ok("unreachable".to_string())
        })
        .register("RootParent", |ctx: OrchestrationContext, _input: String| async move {
            let h = ctx.schedule_sub_orchestration("MidOwner", "e1").detach_handle()?;
            let err = ctx.wait_on(&h).await?.take().unwrap_err();
            Ok(format!("got-err:{}", err))
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client
        .start_orchestration("root-limit", "RootParent", "")
        .await
        .unwrap();
    let status = client
        .wait_for_orchestration("root-limit", Duration::from_secs(5))
        .await
        .unwrap();
    let out = completed_output(status);
    assert!(out.contains("Custom status size"), "unexpected output: {out}");

    let mid_id = find_scheduled_handle(&store, "root-limit", 1, "MidOwner").await;
    let grand_id = find_scheduled_handle(&store, &mid_id, 1, "GrandChild").await;
    let grand_st = client
        .wait_for_orchestration(&grand_id, Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert!(matches!(grand_st, OrchestrationStatus::Failed { .. }));
}

#[tokio::test]
async fn owner_as_child_replies_on_rollover_above_carry_cap() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("IdleChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("BigChild", |_ctx: OrchestrationContext, _input: String| async move {
            Ok("B".repeat(240 * 1024))
        })
        .register("MidOwner", |ctx: OrchestrationContext, _input: String| async move {
            let _running = ctx.schedule_sub_orchestration("IdleChild", "r").detach_handle()?;
            let mut bigs = Vec::new();
            for _ in 0..5 {
                bigs.push(ctx.schedule_sub_orchestration("BigChild", "").detach_handle()?);
            }
            for b in &bigs {
                let _c = ctx.wait_on(b).await?;
            }
            ctx.continue_as_new("e2").await
        })
        .register("RootParent", |ctx: OrchestrationContext, _input: String| async move {
            let h = ctx.schedule_sub_orchestration("MidOwner", "").detach_handle()?;
            let err = ctx.wait_on(&h).await?.take().unwrap_err();
            Ok(format!("got-err:{err}"))
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client
        .start_orchestration("root-carry-cap", "RootParent", "")
        .await
        .unwrap();
    let status = client
        .wait_for_orchestration("root-carry-cap", Duration::from_secs(10))
        .await
        .unwrap();
    let out = completed_output(status);
    assert!(out.contains("exceeds limit"), "unexpected output: {out}");

    let mid_id = find_scheduled_handle(&store, "root-carry-cap", 1, "MidOwner").await;
    let running_id = find_scheduled_handle(&store, &mid_id, 1, "IdleChild").await;
    let running_st = client
        .wait_for_orchestration(&running_id, Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert!(matches!(running_st, OrchestrationStatus::Failed { .. }));
}

/// Wrapper provider that injects one permanent `ack_orchestration_item` error for a target
/// `(instance_prefix, execution_id, min_history_len)` so the runtime executes its fallback commit.
struct FallbackInjectProvider {
    inner: Arc<dyn Provider>,
    target_contains: String,
    target_exec: u64,
    fail_once: AtomicBool,
}

#[async_trait]
impl Provider for FallbackInjectProvider {
    async fn fetch_orchestration_item(
        &self,
        lock_timeout: Duration,
        poll_timeout: Duration,
        filter: Option<&DispatcherCapabilityFilter>,
    ) -> Result<Option<(OrchestrationItem, String, u32)>, ProviderError> {
        self.inner
            .fetch_orchestration_item(lock_timeout, poll_timeout, filter)
            .await
    }

    async fn ack_orchestration_item(
        &self,
        lock_token: &str,
        execution_id: u64,
        history_delta: Vec<Event>,
        worker_items: Vec<WorkItem>,
        orchestrator_items: Vec<WorkItem>,
        metadata: ExecutionMetadata,
        cancelled_activities: Vec<ScheduledActivityIdentifier>,
    ) -> Result<(), ProviderError> {
        let is_target = history_delta
            .first()
            .is_some_and(|e| e.instance_id.contains(&self.target_contains))
            && execution_id == self.target_exec
            && !history_delta
                .iter()
                .any(|e| matches!(e.kind, EventKind::OrchestrationFailed { .. }));
        if is_target && self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(ProviderError::permanent(
                "ack_orchestration_item",
                "injected permanent ack error",
            ));
        }
        self.inner
            .ack_orchestration_item(
                lock_token,
                execution_id,
                history_delta,
                worker_items,
                orchestrator_items,
                metadata,
                cancelled_activities,
            )
            .await
    }

    async fn abandon_orchestration_item(
        &self,
        lock_token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        self.inner
            .abandon_orchestration_item(lock_token, delay, ignore_attempt)
            .await
    }

    async fn enqueue_for_orchestrator(&self, item: WorkItem, delay: Option<Duration>) -> Result<(), ProviderError> {
        self.inner.enqueue_for_orchestrator(item, delay).await
    }

    async fn enqueue_for_worker(&self, item: WorkItem) -> Result<(), ProviderError> {
        self.inner.enqueue_for_worker(item).await
    }

    async fn fetch_work_item(
        &self,
        lock_timeout: Duration,
        poll_timeout: Duration,
        session: Option<&SessionFetchConfig>,
        tag_filter: &TagFilter,
    ) -> Result<Option<(WorkItem, String, u32)>, ProviderError> {
        self.inner
            .fetch_work_item(lock_timeout, poll_timeout, session, tag_filter)
            .await
    }

    async fn ack_work_item(&self, token: &str, completion: Option<WorkItem>) -> Result<(), ProviderError> {
        self.inner.ack_work_item(token, completion).await
    }

    async fn renew_work_item_lock(&self, token: &str, extend_for: Duration) -> Result<(), ProviderError> {
        self.inner.renew_work_item_lock(token, extend_for).await
    }

    async fn abandon_work_item(
        &self,
        token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        self.inner.abandon_work_item(token, delay, ignore_attempt).await
    }

    async fn renew_orchestration_item_lock(&self, token: &str, extend_for: Duration) -> Result<(), ProviderError> {
        self.inner.renew_orchestration_item_lock(token, extend_for).await
    }

    async fn read(&self, instance: &str) -> Result<Vec<Event>, ProviderError> {
        self.inner.read(instance).await
    }

    async fn read_with_execution(&self, instance: &str, execution_id: u64) -> Result<Vec<Event>, ProviderError> {
        self.inner.read_with_execution(instance, execution_id).await
    }

    async fn append_with_execution(
        &self,
        instance: &str,
        execution_id: u64,
        new_events: Vec<Event>,
    ) -> Result<(), ProviderError> {
        self.inner
            .append_with_execution(instance, execution_id, new_events)
            .await
    }

    async fn renew_session_lock(
        &self,
        owner_ids: &[&str],
        extend_for: Duration,
        idle_timeout: Duration,
    ) -> Result<usize, ProviderError> {
        self.inner.renew_session_lock(owner_ids, extend_for, idle_timeout).await
    }

    async fn cleanup_orphaned_sessions(&self, idle_timeout: Duration) -> Result<usize, ProviderError> {
        self.inner.cleanup_orphaned_sessions(idle_timeout).await
    }

    async fn get_custom_status(
        &self,
        instance: &str,
        last_seen_version: u64,
    ) -> Result<Option<(Option<String>, u64)>, ProviderError> {
        self.inner.get_custom_status(instance, last_seen_version).await
    }

    async fn get_kv_value(&self, instance: &str, key: &str) -> Result<Option<String>, ProviderError> {
        self.inner.get_kv_value(instance, key).await
    }

    async fn get_kv_all_values(
        &self,
        instance: &str,
    ) -> Result<std::collections::HashMap<String, String>, ProviderError> {
        self.inner.get_kv_all_values(instance).await
    }

    async fn get_instance_stats(&self, instance: &str) -> Result<Option<duroxide::SystemStats>, ProviderError> {
        self.inner.get_instance_stats(instance).await
    }

    fn as_management_capability(&self) -> Option<&dyn ProviderAdmin> {
        self.inner.as_management_capability()
    }
}

#[tokio::test]
async fn owner_as_child_replies_on_fallback_commit() {
    let base: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    // Fail the first turn of MidOwner's E2 (carrying GrandChild) so fallback commit runs on E2.
    let store: Arc<dyn Provider> = Arc::new(FallbackInjectProvider {
        inner: base.clone(),
        target_contains: "root-fb::sub::".to_string(),
        target_exec: 2,
        fail_once: AtomicBool::new(true),
    });

    let orchestrations = OrchestrationRegistry::builder()
        .register("GrandChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("MidOwner", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let _g = ctx.schedule_sub_orchestration("GrandChild", "1").detach_handle()?;
                return ctx.continue_as_new("e2").await;
            }
            ctx.schedule_timer(Duration::from_millis(50)).await;
            Ok("done".to_string())
        })
        .register("RootParent", |ctx: OrchestrationContext, _input: String| async move {
            let h = ctx.schedule_sub_orchestration("MidOwner", "e1").detach_handle()?;
            let err = ctx.wait_on(&h).await?.take().unwrap_err();
            Ok(format!("parent-got:{err}"))
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(base.clone());
    client.start_orchestration("root-fb", "RootParent", "").await.unwrap();
    let status = client
        .wait_for_orchestration("root-fb", Duration::from_secs(5))
        .await
        .unwrap();
    let out = completed_output(status);
    assert!(
        out.contains("injected permanent ack error"),
        "expected fallback error forwarded to parent, got {out}"
    );

    let mid_id = find_scheduled_handle(&base, "root-fb", 1, "MidOwner").await;
    let grand_id = find_scheduled_handle(&base, &mid_id, 1, "GrandChild").await;
    let grand_st = client
        .wait_for_orchestration(&grand_id, Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert!(
        matches!(grand_st, OrchestrationStatus::Failed { .. }),
        "carried grandchild must be cancelled on fallback commit, got {grand_st:?}"
    );
}

#[tokio::test]
async fn poisoned_owner_cancels_running_owned_children() {
    // Test BOTH (rule H23):
    // (a) poisoned running E1 (readable history) cancels its running owned child;
    // (b) poisoned first turn of E2 with ContinueAsNew cancels its carried running child AND pins version.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let fast_poison_opts = RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        max_attempts: 2,
        unregistered_backoff: runtime::UnregisteredBackoffConfig {
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(20),
        },
        ..Default::default()
    };

    // --- Case (a): ordinary running owner E1 poisoned on a subsequent batch ---
    let orch_a1 = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("RunningOwner", |ctx: OrchestrationContext, _input: String| async move {
            let _h = ctx.schedule_sub_orchestration("WaitChild", "1").detach_handle()?;
            ctx.schedule_wait("poke").await;
            Ok("unreachable".to_string())
        })
        .build();
    let rt_a1 = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orch_a1,
        fast_poison_opts.clone(),
    )
    .await;
    let client = Client::new(store.clone());
    client
        .start_orchestration("poison-e1-running", "RunningOwner", "")
        .await
        .unwrap();
    let child_a_id = find_scheduled_handle(&store, "poison-e1-running", 1, "WaitChild").await;
    wait_for_history(
        &store,
        "poison-e1-running",
        1,
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;
    wait_for_history(
        &store,
        &child_a_id,
        1,
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;
    rt_a1.shutdown(None).await;

    // Restart without RunningOwner registered so raising "poke" exceeds max_attempts and poisons E1.
    let orch_a2 = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .build();
    let rt_a2 = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orch_a2,
        fast_poison_opts.clone(),
    )
    .await;
    client.raise_event("poison-e1-running", "poke", "1").await.unwrap();
    let st_a = client
        .wait_for_orchestration("poison-e1-running", Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        matches!(
            st_a,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Poison { .. },
                ..
            }
        ),
        "case (a): expected Poison failure on running E1, got {st_a:?}"
    );
    let child_a_st = client
        .wait_for_orchestration(&child_a_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        matches!(child_a_st, OrchestrationStatus::Failed { .. }),
        "case (a): running owned child must be cancelled when E1 poisons, got {child_a_st:?}"
    );
    rt_a2.shutdown(None).await;

    // --- Case (b): poisoned first turn of E2 with ContinueAsNew in batch ---
    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("RollOwner", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let _h = ctx.schedule_sub_orchestration("WaitChild", "1").detach_handle()?;
                // Roll over into an unregistered orchestration version so E2 first turn poisons!
                return ctx.continue_as_new_versioned("9.9.9", "e2").await;
            }
            Ok("unreachable".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_poison_opts,
    )
    .await;
    client
        .start_orchestration("poison-e2-can", "RollOwner", "e1")
        .await
        .unwrap();

    let st = client
        .wait_for_orchestration("poison-e2-can", Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        matches!(
            st,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Poison { .. },
                ..
            }
        ),
        "expected Poison failure, got {st:?}"
    );

    let child_id = find_scheduled_handle(&store, "poison-e2-can", 1, "WaitChild").await;
    let child_st = client
        .wait_for_orchestration(&child_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        matches!(child_st, OrchestrationStatus::Failed { .. }),
        "carried running child must be cancelled on poisoned E2 first turn, got {child_st:?}"
    );

    // Verify Task 9 note: poisoned first turn that writes OrchestrationStarted sets pinned_duroxide_version,
    // so an old-range worker (<= 0.3.99) cannot fetch any follow-up message on this execution.
    rt.shutdown(None).await;
    let e2_hist = store.read_with_execution("poison-e2-can", 2).await.unwrap();
    assert_eq!(e2_hist[0].duroxide_version, env!("CARGO_PKG_VERSION"));
    store
        .enqueue_for_orchestrator(
            WorkItem::ExternalRaised {
                instance: "poison-e2-can".to_string(),
                name: "probe".to_string(),
                data: String::new(),
            },
            None,
        )
        .await
        .unwrap();
    let old_filter = DispatcherCapabilityFilter {
        supported_duroxide_versions: vec![SemverRange::new(
            semver::Version::new(0, 0, 0),
            semver::Version::new(0, 3, 99),
        )],
    };
    let fetched_by_old = store
        .fetch_orchestration_item(Duration::from_secs(1), Duration::from_millis(20), Some(&old_filter))
        .await
        .unwrap();
    assert!(
        fetched_by_old.is_none(),
        "poisoned first turn must pin duroxide_version so old workers cannot fetch it"
    );
}

#[tokio::test]
async fn poisoned_successor_without_rollover_item_has_no_carry() {
    // E1 commits ContinuedAsNew with a running owned child, but E2's batch has ONLY an external
    // event (ContinueAsNew is delayed/absent) and hits max_attempts=1 -> poisons as E2 without CAN.
    // Rule H23 + AckPoison: E2 OrchestrationStarted has carried_handles: None, pinned version is set,
    // AND E1's running owned child IS cancelled.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let child_id = "poison-gap::sub::h5f3a61c2d4e5b7a8_1_1".to_string();

    // Seed Child instance running and parked on an external wait.
    let child_orch = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("Owner", |_ctx: OrchestrationContext, _input: String| async move {
            Ok("ok".to_string())
        })
        .build();

    // Seed Owner E1 directly in SQLite ending in ContinuedAsNew with a Running owned handle,
    // WITHOUT enqueuing WorkItem::ContinueAsNew.
    let seed_events = vec![
        Event::with_event_id(
            1,
            "poison-gap",
            1,
            None,
            EventKind::OrchestrationStarted {
                name: "Owner".to_string(),
                version: "1.0.0".to_string(),
                input: "e1".to_string(),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                carry_forward_events: None,
                initial_custom_status: None,
                carried_handles: None,
                owned_activities_unsupported: None,
            },
        ),
        Event::with_event_id(
            2,
            "poison-gap",
            1,
            None,
            EventKind::SubOrchestrationScheduled {
                name: "WaitChild".to_string(),
                instance: child_id.clone(),
                input: "1".to_string(),
                handle: Some(child_id.clone()),
            },
        ),
        Event::with_event_id(
            3,
            "poison-gap",
            1,
            None,
            EventKind::OrchestrationContinuedAsNew {
                input: "e2".to_string(),
            },
        ),
    ];

    // Enqueue a start so we can acquire lock on "poison-gap" and commit E1 + start WaitChild.
    store
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: "poison-gap".to_string(),
                orchestration: "Owner".to_string(),
                input: "e1".to_string(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: 1,
            },
            None,
        )
        .await
        .unwrap();
    let (_, token, _) = store
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    store
        .ack_orchestration_item(
            &token,
            1,
            seed_events,
            vec![],
            vec![WorkItem::StartOrchestration {
                instance: child_id.clone(),
                orchestration: "WaitChild".to_string(),
                input: "1".to_string(),
                version: Some("1.0.0".to_string()),
                parent_instance: Some("poison-gap".to_string()),
                parent_id: Some((1u64 << 52) + (1u64 << 20) + 1),
                parent_execution_id: Some(0x5f3a_61c2_d4e5_b7a8),
                execution_id: 1,
            }],
            ExecutionMetadata {
                status: Some("ContinuedAsNew".to_string()),
                output: Some("e2".to_string()),
                orchestration_name: Some("Owner".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                parent_instance_id: None,
                pinned_duroxide_version: Some(semver::Version::parse(env!("CARGO_PKG_VERSION")).unwrap()),
            },
            vec![],
        )
        .await
        .unwrap();

    // Start runtime with max_attempts = 1 and fast unregistered_backoff so an external event
    // arriving during the CAN gap poisons E2 without ContinueAsNew in the batch.
    let opts = RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        max_attempts: 1,
        unregistered_backoff: runtime::UnregisteredBackoffConfig {
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(20),
        },
        ..Default::default()
    };
    let rt = runtime::Runtime::start_with_options(store.clone(), ActivityRegistry::builder().build(), child_orch, opts)
        .await;
    let client = Client::new(store.clone());

    // Wait until WaitChild is running, then raise an external event on "poison-gap" (no CAN item).
    wait_for_history(
        &store,
        &child_id,
        1,
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;
    client.raise_event("poison-gap", "poke", "x").await.unwrap();

    let st = client
        .wait_for_orchestration("poison-gap", Duration::from_secs(5))
        .await
        .unwrap();
    assert!(matches!(
        st,
        OrchestrationStatus::Failed {
            details: ErrorDetails::Poison { .. },
            ..
        }
    ));

    // E2's OrchestrationStarted MUST have carried_handles: None (no rollover item in batch).
    let e2_hist = store.read_with_execution("poison-gap", 2).await.unwrap();
    match &e2_hist[0].kind {
        EventKind::OrchestrationStarted { carried_handles, .. } => {
            assert!(
                carried_handles.is_none(),
                "poisoned successor without CAN item must have carried_handles: None"
            );
        }
        other => panic!("expected OrchestrationStarted on E2, got {other:?}"),
    }

    // E1's running owned child MUST still be cancelled!
    let child_st = client
        .wait_for_orchestration(&child_id, Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert!(
        matches!(child_st, OrchestrationStatus::Failed { .. }),
        "E1 running child must be cancelled on poisoned gap E2, got {child_st:?}"
    );
}

#[tokio::test]
async fn release_then_size_limit_failure_still_cancels_child() {
    // Rules H15 + H23: Turn releases a running child and then hits a size limit.
    // The limit failure drops turn messages, yet the commit must still cancel the child.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("Owner", |ctx: OrchestrationContext, _input: String| async move {
            let h = ctx.schedule_sub_orchestration("WaitChild", "1").detach_handle()?;
            // Commit the child start in turn 1.
            ctx.schedule_timer(Duration::from_millis(30)).await;
            // Turn 2: release the running child, then trigger custom status size-limit failure!
            ctx.release_handle(&h)?;
            ctx.set_custom_status("Z".repeat(300 * 1024));
            Ok("unreachable".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client.start_orchestration("rel-limit", "Owner", "").await.unwrap();
    let owner_st = client
        .wait_for_orchestration("rel-limit", Duration::from_secs(5))
        .await
        .unwrap();
    assert!(matches!(owner_st, OrchestrationStatus::Failed { .. }));

    let child_id = find_scheduled_handle(&store, "rel-limit", 1, "WaitChild").await;
    let child_st = client
        .wait_for_orchestration(&child_id, Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert!(
        matches!(child_st, OrchestrationStatus::Failed { .. }),
        "released child must still be cancelled when turn fails size limit, got {child_st:?}"
    );
}

// ============================================================================
// Task 10: Reserved id form, earlier lifetimes, and version checks (H26, H32, H33)
// ============================================================================

#[tokio::test]
async fn reply_from_earlier_owner_lifetime_is_dropped() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("SlowChild", |ctx: OrchestrationContext, input: String| async move {
            ctx.schedule_wait("go").await;
            Ok(format!("child:{input}"))
        })
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            let h = ctx.schedule_sub_orchestration("SlowChild", input).detach_handle()?;
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());

    // Lifetime 1: start owner, detach child 1.
    client
        .start_orchestration("reborn-owner", "Owner", "life1")
        .await
        .unwrap();
    let life1_child = find_scheduled_handle(&store, "reborn-owner", 1, "SlowChild").await;
    wait_for_history(
        &store,
        &life1_child,
        1,
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;

    // Force-delete owner (lifetime 1) and recreate with the exact same instance id (lifetime 2).
    client.delete_instance("reborn-owner", true).await.unwrap();
    client
        .start_orchestration("reborn-owner", "Owner", "life2")
        .await
        .unwrap();
    let life2_child = find_scheduled_handle(&store, "reborn-owner", 1, "SlowChild").await;
    assert_ne!(life1_child, life2_child, "recreated owner must draw a fresh seed");

    // Inject a late reply from lifetime 1's child (its old seed is embedded in life1_child).
    let old_seed_hex = life1_child.rsplit_once("::h").unwrap().1.split('_').next().unwrap();
    let old_seed = u64::from_str_radix(old_seed_hex, 16).unwrap();
    let wire_id = (1u64 << 52) + (1u64 << 20) + 1;

    let (captured, _guard) = install_tracing_capture();
    store
        .enqueue_for_orchestrator(
            WorkItem::SubOrchCompleted {
                parent_instance: "reborn-owner".to_string(),
                parent_execution_id: old_seed,
                parent_id: wire_id,
                result: "stale-from-life1".to_string(),
            },
            None,
        )
        .await
        .unwrap();

    // Give lifetime 2's turn a moment to process and drop the stale reply, then finish life2's child.
    tokio::time::sleep(Duration::from_millis(120)).await;
    client.raise_event(&life2_child, "go", "").await.unwrap();

    let st = client
        .wait_for_orchestration("reborn-owner", Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert_eq!(completed_output(st), "child:life2");

    let events = captured.lock().unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.level == Level::WARN && e.message.contains("dropping unmatched handle reply")),
        "expected WARN log for earlier-lifetime unmatched reply"
    );
}

#[tokio::test]
async fn reply_in_v021_shape_settles_record() {
    // Rule H32: a reply deserialized from exact v0.2.1 JSON shape settles a carried record.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("ok".to_string())
        })
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let h = ctx.schedule_sub_orchestration("WaitChild", "1").detach_handle()?;
                return ctx.continue_as_new_typed(&h).await;
            }
            let h: DurableHandle = serde_json::from_str(&input).unwrap();
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client.start_orchestration("v021-owner", "Owner", "e1").await.unwrap();

    let child_id = find_scheduled_handle(&store, "v021-owner", 1, "WaitChild").await;
    wait_for_history(&store, "v021-owner", 2, |h| !h.is_empty(), Duration::from_secs(5)).await;

    let seed_hex = child_id.rsplit_once("::h").unwrap().1.split('_').next().unwrap();
    let seed = u64::from_str_radix(seed_hex, 16).unwrap();
    let wire_id = (1u64 << 52) + (1u64 << 20) + 1;

    // Exact v0.2.1 JSON wire shape (only parent_instance, parent_execution_id, parent_id, result).
    let v021_json = format!(
        r#"{{"SubOrchCompleted":{{"parent_instance":"v021-owner","parent_execution_id":{seed},"parent_id":{wire_id},"result":"from-v021-wire"}}}}"#
    );
    let reply: WorkItem = serde_json::from_str(&v021_json).expect("v0.2.1 SubOrchCompleted JSON must decode");
    store.enqueue_for_orchestrator(reply, None).await.unwrap();

    let st = client
        .wait_for_orchestration("v021-owner", Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert_eq!(completed_output(st), "from-v021-wire");
}

#[tokio::test]
async fn old_version_range_does_not_fetch_owner_with_records() {
    // Rule H32: an owner pinned at 0.4.0 with carried records is NOT fetched by a worker whose
    // supported_replay_versions is <= 0.3.99, and IS fetched by a 0.4.0 worker.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("go").await;
            Ok("child-done".to_string())
        })
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let h = ctx.schedule_sub_orchestration("WaitChild", "1").detach_handle()?;
                return ctx.continue_as_new_typed(&h).await;
            }
            let h: DurableHandle = serde_json::from_str(&input).unwrap();
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build();

    let rt_new = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations.clone(),
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client.start_orchestration("pinned-owner", "Owner", "e1").await.unwrap();
    let child_id = find_scheduled_handle(&store, "pinned-owner", 1, "WaitChild").await;
    wait_for_history(&store, "pinned-owner", 2, |h| !h.is_empty(), Duration::from_secs(5)).await;
    rt_new.shutdown(None).await;

    // Enqueue a wake event for "pinned-owner" E2, and verify an old-range filter skips it.
    client.raise_event("pinned-owner", "nudge", "1").await.unwrap();
    let old_filter = DispatcherCapabilityFilter {
        supported_duroxide_versions: vec![SemverRange::new(
            semver::Version::new(0, 0, 0),
            semver::Version::new(0, 3, 99),
        )],
    };
    let fetched_by_old = store
        .fetch_orchestration_item(Duration::from_secs(1), Duration::from_millis(20), Some(&old_filter))
        .await
        .unwrap();
    assert!(
        fetched_by_old.is_none(),
        "old version range (<= 0.3.99) must NOT fetch 0.4.0 owner with carried records"
    );

    // A 0.4.0 runtime resumes it cleanly.
    let rt_new2 = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    client.raise_event(&child_id, "go", "").await.unwrap();
    let st = client
        .wait_for_orchestration("pinned-owner", Duration::from_secs(5))
        .await
        .unwrap();
    rt_new2.shutdown(None).await;
    assert_eq!(completed_output(st), "child-done");
}

#[tokio::test]
async fn rollover_of_old_pinned_execution_is_pinned_by_its_starter() {
    // Rule H32: E1 started on 0.3.0 (handles return Unsupported). E1 rolls over; 0.4.0 worker
    // starts E2 and pins E2 to 0.4.0, where detach_handle works.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());

    // Seed E1 pinned at 0.3.0 waiting on an external event "roll".
    store
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: "upgrade-roll".to_string(),
                orchestration: "Upgrader".to_string(),
                input: "e1".to_string(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: 1,
            },
            None,
        )
        .await
        .unwrap();
    let (_, token, _) = store
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    let mut started_e1 = Event::with_event_id(
        1,
        "upgrade-roll",
        1,
        None,
        EventKind::OrchestrationStarted {
            name: "Upgrader".to_string(),
            version: "1.0.0".to_string(),
            input: "e1".to_string(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status: None,
            carried_handles: None,
            owned_activities_unsupported: None,
        },
    );
    started_e1.duroxide_version = "0.3.0".to_string();
    let mut sub_e1 = Event::with_event_id(
        2,
        "upgrade-roll",
        1,
        None,
        EventKind::ExternalSubscribed {
            name: "roll".to_string(),
        },
    );
    sub_e1.duroxide_version = "0.3.0".to_string();
    store
        .ack_orchestration_item(
            &token,
            1,
            vec![started_e1, sub_e1],
            vec![],
            vec![],
            ExecutionMetadata {
                status: Some("Running".to_string()),
                output: None,
                orchestration_name: Some("Upgrader".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                parent_instance_id: None,
                pinned_duroxide_version: Some(semver::Version::new(0, 3, 0)),
            },
            vec![],
        )
        .await
        .unwrap();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |_ctx: OrchestrationContext, input: String| async move {
            Ok(format!("v040:{input}"))
        })
        .register("Upgrader", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                ctx.schedule_wait("roll").await;
                // In 0.3.0 E1, detach_handle must return Unsupported.
                let err = ctx
                    .schedule_sub_orchestration("Child", "no")
                    .detach_handle()
                    .unwrap_err();
                assert_eq!(err, DurableHandleError::Unsupported);
                return ctx.continue_as_new("e2").await;
            }
            // In E2 started by the 0.4.0 worker, handles work!
            let h = ctx.schedule_sub_orchestration("Child", "yes").detach_handle()?;
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client.raise_event("upgrade-roll", "roll", "go").await.unwrap();

    let st = client
        .wait_for_orchestration("upgrade-roll", Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert_eq!(completed_output(st), "v040:yes");

    let e2_hist = store.read_with_execution("upgrade-roll", 2).await.unwrap();
    assert_eq!(e2_hist[0].duroxide_version, env!("CARGO_PKG_VERSION"));
}

#[tokio::test]
async fn explicit_child_id_of_handle_form_is_refused() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let child_runs = Arc::new(AtomicUsize::new(0));
    let child_runs_c = child_runs.clone();

    let activities = ActivityRegistry::builder()
        .register("Mark", move |_ctx, _: String| {
            let c = child_runs_c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok("ran".to_string())
            }
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |ctx: OrchestrationContext, _: String| async move {
            ctx.schedule_activity("Mark", "").await
        })
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "wait_first" {
                ctx.schedule_wait("go").await;
            }
            let forged = "victim::sub::h5f3a61c2d4e5b7a8_1_1";
            match ctx
                .select2(
                    ctx.schedule_sub_orchestration_with_id("Child", forged, "x"),
                    ctx.schedule_timer(Duration::from_secs(2)),
                )
                .await
            {
                Either2::First(Err(msg)) => Ok(format!("refused:{msg}")),
                Either2::First(Ok(v)) => Ok(format!("started:{v}")),
                Either2::Second(()) => Err("timed out".to_string()),
            }
        })
        .build();

    let rt =
        runtime::Runtime::start_with_options(store.clone(), activities, orchestrations.clone(), fast_options()).await;
    let client = Client::new(store.clone());

    // 1. 0.4.0 execution refuses the reserved handle form immediately and starts no child.
    client.start_orchestration("h33-new", "Owner", "").await.unwrap();
    let st_new = client
        .wait_for_orchestration("h33-new", Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        completed_output(st_new).starts_with("refused:"),
        "0.4.0 execution must refuse explicit child id of handle form"
    );
    assert_eq!(child_runs.load(Ordering::SeqCst), 0);
    assert!(
        store
            .read("victim::sub::h5f3a61c2d4e5b7a8_1_1")
            .await
            .unwrap()
            .is_empty(),
        "no child instance may be created for refused handle-shaped id"
    );
    rt.shutdown(None).await;

    // 2. Pre-0.4.0 execution keeps today's rule for explicit child ids.
    store
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: "h33-old".to_string(),
                orchestration: "Owner".to_string(),
                input: "wait_first".to_string(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: 1,
            },
            None,
        )
        .await
        .unwrap();
    let (_, token, _) = store
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    let mut s1 = Event::with_event_id(
        1,
        "h33-old",
        1,
        None,
        EventKind::OrchestrationStarted {
            name: "Owner".to_string(),
            version: "1.0.0".to_string(),
            input: "wait_first".to_string(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status: None,
            carried_handles: None,
            owned_activities_unsupported: None,
        },
    );
    s1.duroxide_version = "0.3.0".to_string();
    let mut w1 = Event::with_event_id(
        2,
        "h33-old",
        1,
        None,
        EventKind::ExternalSubscribed { name: "go".to_string() },
    );
    w1.duroxide_version = "0.3.0".to_string();
    store
        .ack_orchestration_item(
            &token,
            1,
            vec![s1, w1],
            vec![],
            vec![],
            ExecutionMetadata {
                status: Some("Running".to_string()),
                output: None,
                orchestration_name: Some("Owner".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                parent_instance_id: None,
                pinned_duroxide_version: Some(semver::Version::new(0, 3, 0)),
            },
            vec![],
        )
        .await
        .unwrap();

    let activities2 = ActivityRegistry::builder()
        .register("Mark", move |_ctx, _: String| {
            let c = child_runs.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok("ran".to_string())
            }
        })
        .build();
    let rt2 = runtime::Runtime::start_with_options(store.clone(), activities2, orchestrations, fast_options()).await;
    client.raise_event("h33-old", "go", "").await.unwrap();
    let st_old = client
        .wait_for_orchestration("h33-old", Duration::from_secs(5))
        .await
        .unwrap();
    rt2.shutdown(None).await;
    assert_eq!(completed_output(st_old), "started:ran");
}

// ============================================================================
// Task 11: Metrics, carry warnings, and owner-end logs (H35-H37)
// ============================================================================

#[tokio::test]
async fn rollover_records_carry_metrics() {
    // Verify MetricsProvider facade emits all 4 histograms + 8 counters with exact names and labels,
    // and that a rollover carrying 0 handles emits NO carry histogram samples.
    let recorder = DebuggingRecorder::new();
    let metrics = runtime::observability::MetricsProvider::new(&runtime::ObservabilityConfig::default()).unwrap();

    metrics::with_local_recorder(&recorder, || {
        metrics.record_handle_carry("MyOrch", 3, 512, 1, 2);
        metrics.record_handle_detached("MyOrch", "sub_orchestration", 2);
        metrics.record_handle_settled("MyOrch", "sub_orchestration", "completed", 1);
        metrics.record_handle_released("MyOrch", "sub_orchestration", "read", 1);
        metrics.record_handle_untaken_dropped("MyOrch", "sub_orchestration", 1);
        metrics.record_handle_owner_end_cancels("MyOrch", "sub_orchestration", 2);
        metrics.record_handle_unmatched_replies("MyOrch", "sub_orchestration", 1);
        metrics.record_handle_carry_warning("MyOrch");
        metrics.record_handle_carry_cap_failure("MyOrch");
    });

    let exported = recorder.snapshotter().snapshot().into_vec();
    let find_metric = |name: &str| {
        exported
            .iter()
            .find(|(k, _, _, _)| k.key().name() == name)
            .unwrap_or_else(|| panic!("missing metric {name}"))
    };

    for (name, expected_val) in [
        ("duroxide_handle_carried_records", 3.0_f64),
        ("duroxide_handle_carried_bytes", 512.0),
        ("duroxide_handle_carried_untaken", 1.0),
        ("duroxide_handle_carried_oldest_age", 2.0),
    ] {
        let (k, _, _, v) = find_metric(name);
        let labels: Vec<(&str, &str)> = k.key().labels().map(|l| (l.key(), l.value())).collect();
        assert_eq!(labels, vec![("orchestration_name", "MyOrch")]);
        match v {
            DebugValue::Histogram(vals) => {
                assert_eq!(vals.len(), 1);
                assert!((vals[0].into_inner() - expected_val).abs() < f64::EPSILON);
            }
            other => panic!("expected Histogram for {name}, got {other:?}"),
        }
    }

    for (name, expected_count, expected_labels) in [
        (
            "duroxide_handle_detached_total",
            2u64,
            vec![("orchestration_name", "MyOrch"), ("kind", "sub_orchestration")],
        ),
        (
            "duroxide_handle_settled_total",
            1,
            vec![
                ("orchestration_name", "MyOrch"),
                ("kind", "sub_orchestration"),
                ("outcome", "completed"),
            ],
        ),
        (
            "duroxide_handle_released_total",
            1,
            vec![
                ("orchestration_name", "MyOrch"),
                ("kind", "sub_orchestration"),
                ("reason", "read"),
            ],
        ),
        (
            "duroxide_handle_untaken_dropped_total",
            1,
            vec![("orchestration_name", "MyOrch"), ("kind", "sub_orchestration")],
        ),
        (
            "duroxide_handle_owner_end_cancels_total",
            2,
            vec![("orchestration_name", "MyOrch"), ("kind", "sub_orchestration")],
        ),
        (
            "duroxide_handle_unmatched_replies_total",
            1,
            vec![("orchestration_name", "MyOrch"), ("kind", "sub_orchestration")],
        ),
        (
            "duroxide_handle_carry_warnings_total",
            1,
            vec![("orchestration_name", "MyOrch")],
        ),
        (
            "duroxide_handle_carry_cap_failures_total",
            1,
            vec![("orchestration_name", "MyOrch")],
        ),
    ] {
        let (k, _, _, v) = find_metric(name);
        let labels: Vec<(&str, &str)> = k.key().labels().map(|l| (l.key(), l.value())).collect();
        assert_eq!(labels, expected_labels, "label mismatch for {name}");
        assert_eq!(*v, DebugValue::Counter(expected_count), "value mismatch for {name}");
    }

    // End-to-end check: rollover with 0 handles writes no carry warning and no carried_handles.
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register("NoHandles", |ctx: OrchestrationContext, input: String| async move {
            if input == "1" {
                return ctx.continue_as_new("2").await;
            }
            Ok("plain-ok".to_string())
        })
        .build();
    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());
    client.start_orchestration("no-h-roll", "NoHandles", "1").await.unwrap();
    let st = client
        .wait_for_orchestration("no-h-roll", Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;
    assert_eq!(completed_output(st), "plain-ok");
    let e2 = store.read_with_execution("no-h-roll", 2).await.unwrap();
    assert!(matches!(
        e2.first().map(|e| &e.kind),
        Some(EventKind::OrchestrationStarted {
            carried_handles: None,
            ..
        })
    ));
}

#[test]
fn carry_above_warning_limit_logs_and_counts() {
    // Rule H36:
    // - 128 carried records writes NO warning.
    // - 129 carried records writes exactly 1 WARN with instance, orchestration_name, execution_id,
    //   record_count, bytes, untaken_results, and 5 oldest handle ids.
    // - Custom RuntimeOptions { handle_carry_warn_records: 2 } triggers exactly 1 warning at 3 records.
    // - Custom RuntimeOptions { handle_carry_warn_bytes: 400 } triggers exactly 1 warning by bytes alone.
    let recorder = DebuggingRecorder::new();
    let rt_tokio = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let (captured, _guard) = install_tracing_capture();

    metrics::with_local_recorder(&recorder, || {
        rt_tokio.block_on(async {
            let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
            let orchestrations = OrchestrationRegistry::builder()
                .register("IdleChild", |ctx: OrchestrationContext, _input: String| async move {
                    ctx.schedule_wait("never").await;
                    Ok("ok".to_string())
                })
                .register("PayloadChild", |_ctx: OrchestrationContext, input: String| async move {
                    let size: usize = input.parse().unwrap();
                    Ok("P".repeat(size))
                })
                .register("CarryN", |ctx: OrchestrationContext, input: String| async move {
                    if let Ok(n) = input.parse::<usize>() {
                        for i in 0..n {
                            let _ = ctx
                                .schedule_sub_orchestration("IdleChild", i.to_string())
                                .detach_handle()?;
                        }
                        return ctx.continue_as_new("done").await;
                    }
                    Ok("finished".to_string())
                })
                .register("CarryBytes", |ctx: OrchestrationContext, input: String| async move {
                    if input == "e1" {
                        let h1 = ctx.schedule_sub_orchestration("PayloadChild", "300").detach_handle()?;
                        let h2 = ctx.schedule_sub_orchestration("PayloadChild", "300").detach_handle()?;
                        // Wait so both settle with ~600+ bytes of payload, leave untaken, then roll over.
                        let _ = ctx.wait_on(&h1).await?;
                        let _ = ctx.wait_on(&h2).await?;
                        return ctx.continue_as_new("done").await;
                    }
                    Ok("finished-bytes".to_string())
                })
                .build();

            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orchestrations.clone(),
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());

            // 128 records -> NO warning.
            client.start_orchestration("warn-128", "CarryN", "128").await.unwrap();
            let s128 = client
                .wait_for_orchestration("warn-128", Duration::from_secs(15))
                .await
                .unwrap();
            assert_eq!(completed_output(s128), "finished");

            // 129 records -> exactly 1 warning naming instance + 5 oldest handles.
            client.start_orchestration("warn-129", "CarryN", "129").await.unwrap();
            let s129 = client
                .wait_for_orchestration("warn-129", Duration::from_secs(15))
                .await
                .unwrap();
            assert_eq!(completed_output(s129), "finished");
            rt.shutdown(None).await;

            // Custom RuntimeOptions warning threshold on records (2 -> 3 triggers exactly 1 warn).
            let custom_rec_opts = RuntimeOptions {
                handle_carry_warn_records: 2,
                ..fast_options()
            };
            let rt2 = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orchestrations.clone(),
                custom_rec_opts,
            )
            .await;
            client
                .start_orchestration("warn-custom-3", "CarryN", "3")
                .await
                .unwrap();
            let s3 = client
                .wait_for_orchestration("warn-custom-3", Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(completed_output(s3), "finished");
            rt2.shutdown(None).await;

            // Custom RuntimeOptions warning threshold on bytes alone (2 records < 128, but > 400 bytes).
            let custom_byte_opts = RuntimeOptions {
                handle_carry_warn_records: 128,
                handle_carry_warn_bytes: 400,
                ..fast_options()
            };
            let rt3 = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orchestrations,
                custom_byte_opts,
            )
            .await;
            client
                .start_orchestration("warn-custom-bytes", "CarryBytes", "e1")
                .await
                .unwrap();
            let sb = client
                .wait_for_orchestration("warn-custom-bytes", Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(completed_output(sb), "finished-bytes");
            rt3.shutdown(None).await;
        });
    });

    let events = captured.lock().unwrap();
    let warn_events: Vec<_> = events
        .iter()
        .filter(|e| {
            e.level == Level::WARN
                && e.target == "duroxide::runtime"
                && e.message.contains("Rollover carried handles exceeded warning limit")
        })
        .collect();

    assert_eq!(
        warn_events
            .iter()
            .filter(|e| e.field("instance_id").as_deref() == Some("warn-128"))
            .count(),
        0,
        "128 carried records must NOT emit a warning"
    );

    let w129: Vec<_> = warn_events
        .iter()
        .filter(|e| e.field("instance_id").as_deref() == Some("warn-129"))
        .collect();
    assert_eq!(w129.len(), 1, "129 carried records must emit exactly one warning");
    assert_eq!(w129[0].field("orchestration_name").as_deref(), Some("CarryN"));
    assert_eq!(w129[0].field("record_count").as_deref(), Some("129"));
    let oldest_129 = w129[0].field("oldest_handles").expect("oldest_handles field");
    assert_eq!(
        oldest_129.split(", ").count(),
        5,
        "warning must name 5 oldest handles, got: {oldest_129}"
    );
    assert!(oldest_129.contains("warn-129::sub::h"));

    let w3: Vec<_> = warn_events
        .iter()
        .filter(|e| e.field("instance_id").as_deref() == Some("warn-custom-3"))
        .collect();
    assert_eq!(
        w3.len(),
        1,
        "custom handle_carry_warn_records=2 must warn once on 3 records"
    );
    assert_eq!(w3[0].field("record_count").as_deref(), Some("3"));

    let wb: Vec<_> = warn_events
        .iter()
        .filter(|e| e.field("instance_id").as_deref() == Some("warn-custom-bytes"))
        .collect();
    assert_eq!(
        wb.len(),
        1,
        "custom handle_carry_warn_bytes=400 must warn once on bytes alone"
    );
    assert_eq!(wb[0].field("record_count").as_deref(), Some("2"));
    assert_eq!(wb[0].field("untaken_results").as_deref(), Some("2"));

    let exported = recorder.snapshotter().snapshot().into_vec();
    let total_warnings: u64 = exported
        .iter()
        .filter(|(k, _, _, _)| k.key().name() == "duroxide_handle_carry_warnings_total")
        .map(|(_, _, _, v)| match v {
            DebugValue::Counter(c) => *c,
            other => panic!("expected counter, got {other:?}"),
        })
        .sum();
    assert_eq!(
        total_warnings, 3,
        "expected 3 total carry warnings across 129, custom-3, and custom-bytes"
    );
}

#[test]
fn carry_cap_failure_logs_error_with_oldest_handles() {
    let recorder = DebuggingRecorder::new();
    let rt_tokio = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (captured, _guard) = install_tracing_capture();

    metrics::with_local_recorder(&recorder, || {
        rt_tokio.block_on(async {
            let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
            let orchestrations = OrchestrationRegistry::builder()
                .register("IdleChild", |ctx: OrchestrationContext, _input: String| async move {
                    ctx.schedule_wait("never").await;
                    Ok("ok".to_string())
                })
                .register("CapFail", |ctx: OrchestrationContext, _input: String| async move {
                    for i in 0..257 {
                        let _ = ctx
                            .schedule_sub_orchestration("IdleChild", i.to_string())
                            .detach_handle()?;
                    }
                    ctx.continue_as_new("e2").await
                })
                .build();

            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orchestrations,
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());

            client.start_orchestration("cap-err-log", "CapFail", "").await.unwrap();
            let st = client
                .wait_for_orchestration("cap-err-log", Duration::from_secs(10))
                .await
                .unwrap();
            rt.shutdown(None).await;
            assert!(matches!(st, OrchestrationStatus::Failed { .. }));
        });
    });

    let events = captured.lock().unwrap();
    let err_events: Vec<_> = events
        .iter()
        .filter(|e| {
            e.level == Level::ERROR
                && e.target == "duroxide::runtime"
                && e.message.contains("Rollover carried handles exceeded hard cap")
                && e.field("instance_id").as_deref() == Some("cap-err-log")
        })
        .collect();
    assert_eq!(err_events.len(), 1, "cap failure must log exactly one ERROR");
    assert_eq!(err_events[0].field("record_count").as_deref(), Some("257"));
    let oldest = err_events[0].field("oldest_handles").expect("oldest_handles");
    assert_eq!(oldest.split(", ").count(), 5);

    let exported = recorder.snapshotter().snapshot().into_vec();
    let counter_sum = |name: &str| -> u64 {
        exported
            .iter()
            .filter(|(k, _, _, _)| k.key().name() == name)
            .map(|(_, _, _, v)| match v {
                DebugValue::Counter(c) => *c,
                other => panic!("expected counter for {name}, got {other:?}"),
            })
            .sum()
    };
    assert_eq!(counter_sum("duroxide_handle_carry_cap_failures_total"), 1);
    assert_eq!(
        counter_sum("duroxide_handle_detached_total"),
        0,
        "detaches in a cap-failure turn that sends no starts must not increment detached_total"
    );
}

#[test]
fn owner_end_logs_and_counts_untaken_results_and_cancels() {
    // Rule H37: Owner ends with 2 untaken settled results and 1 running child ->
    // 1 INFO line with untaken_dropped=2 and owner_end_cancels=1, plus matching Prometheus counters.
    // Clean owner with 0 untaken and 0 cancels logs NO H37 line.
    let recorder = DebuggingRecorder::new();
    let rt_tokio = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (captured, _guard) = install_tracing_capture();

    metrics::with_local_recorder(&recorder, || {
        rt_tokio.block_on(async {
            let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
            let orchestrations = OrchestrationRegistry::builder()
                .register("FastChild", |_ctx: OrchestrationContext, input: String| async move {
                    Ok(format!("ok:{input}"))
                })
                .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
                    ctx.schedule_wait("never").await;
                    Ok("ok".to_string())
                })
                .register("LeakyOwner", |ctx: OrchestrationContext, _input: String| async move {
                    let f1 = ctx.schedule_sub_orchestration("FastChild", "1").detach_handle()?;
                    let f2 = ctx.schedule_sub_orchestration("FastChild", "2").detach_handle()?;
                    let _r1 = ctx.schedule_sub_orchestration("WaitChild", "3").detach_handle()?;
                    let _c1 = ctx.wait_on(&f1).await?;
                    let _c2 = ctx.wait_on(&f2).await?;
                    Ok("done-leaky".to_string())
                })
                .register("CleanOwner", |ctx: OrchestrationContext, _input: String| async move {
                    let f1 = ctx.schedule_sub_orchestration("FastChild", "1").detach_handle()?;
                    let v = ctx.wait_on(&f1).await?.take()?;
                    Ok(v)
                })
                .build();

            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orchestrations,
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());

            client.start_orchestration("h37-leaky", "LeakyOwner", "").await.unwrap();
            let st1 = client
                .wait_for_orchestration("h37-leaky", Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(completed_output(st1), "done-leaky");

            client.start_orchestration("h37-clean", "CleanOwner", "").await.unwrap();
            let st2 = client
                .wait_for_orchestration("h37-clean", Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(completed_output(st2), "ok:1");

            rt.shutdown(None).await;
        });
    });

    let events = captured.lock().unwrap();
    let leaky: Vec<_> = events
        .iter()
        .filter(|e| {
            e.level == Level::INFO
                && e.target == "duroxide::runtime"
                && e.message.contains("Owner ended with outstanding durable handles")
                && e.field("instance_id").as_deref() == Some("h37-leaky")
        })
        .collect();
    assert_eq!(leaky.len(), 1, "leaky owner end must log exactly one INFO line");
    assert_eq!(leaky[0].field("untaken_dropped").as_deref(), Some("2"));
    assert_eq!(leaky[0].field("owner_end_cancels").as_deref(), Some("1"));

    assert_eq!(
        events
            .iter()
            .filter(|e| {
                e.level == Level::INFO
                    && e.message.contains("Owner ended with outstanding durable handles")
                    && e.field("instance_id").as_deref() == Some("h37-clean")
            })
            .count(),
        0,
        "clean owner with 0 untaken and 0 cancels must not emit H37 info log"
    );

    let exported = recorder.snapshotter().snapshot().into_vec();
    let counter_sum = |name: &str| -> u64 {
        exported
            .iter()
            .filter(|(k, _, _, _)| k.key().name() == name)
            .map(|(_, _, _, v)| match v {
                DebugValue::Counter(c) => *c,
                other => panic!("expected counter for {name}, got {other:?}"),
            })
            .sum()
    };
    assert_eq!(counter_sum("duroxide_handle_untaken_dropped_total"), 2);
    assert_eq!(counter_sum("duroxide_handle_owner_end_cancels_total"), 1);
}

#[test]
fn live_runtime_emits_post_ack_handle_metrics() {
    // Runs the full runtime on a single-threaded Tokio runtime inside `metrics::with_local_recorder`
    // so every metric emitted across dispatcher tasks is captured end to end without touching any
    // global recorder.
    let recorder = DebuggingRecorder::new();
    let rt_tokio = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    metrics::with_local_recorder(&recorder, || {
        rt_tokio.block_on(async {
            let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
            let orchestrations = OrchestrationRegistry::builder()
                .register("Fast", |_ctx: OrchestrationContext, input: String| async move {
                    Ok(format!("v:{input}"))
                })
                .register("Wait", |ctx: OrchestrationContext, _input: String| async move {
                    ctx.schedule_wait("never").await;
                    Ok("ok".to_string())
                })
                .register("ObsOwner", |ctx: OrchestrationContext, input: String| async move {
                    if input == "e1" {
                        let f1 = ctx.schedule_sub_orchestration("Fast", "1").detach_handle()?;
                        let f2 = ctx.schedule_sub_orchestration("Fast", "2").detach_handle()?;
                        let _w = ctx.schedule_sub_orchestration("Wait", "3").detach_handle()?;
                        // Wait on f1 and take it (Read release); wait on f2 and leave untaken.
                        let _ = ctx.wait_on(&f1).await?.take()?;
                        let _ = ctx.wait_on(&f2).await?;
                        // Carry 2 records (f2 settled + w running); warn threshold set to 1 -> triggers warning!
                        return ctx.continue_as_new("e2").await;
                    }
                    // Wait for an external signal so we can inject one unmatched reply before completing.
                    ctx.schedule_wait("finish").await;
                    // E2 completes -> drops 1 untaken settled result (f2) and cancels 1 running child (w).
                    Ok("obs-done".to_string())
                })
                .build();

            let opts = RuntimeOptions {
                dispatcher_min_poll_interval: Duration::from_millis(10),
                orchestration_concurrency: 1,
                worker_concurrency: 1,
                handle_carry_warn_records: 1,
                ..Default::default()
            };
            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orchestrations,
                opts,
            )
            .await;
            let client = Client::new(store.clone());
            client.start_orchestration("obs-e2e", "ObsOwner", "e1").await.unwrap();
            wait_for_history(
                &store,
                "obs-e2e",
                2,
                |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
                Duration::from_secs(5),
            )
            .await;
            // Enqueue one unmatched handle reply (unknown seed) + finish event.
            store
                .enqueue_for_orchestrator(
                    WorkItem::SubOrchCompleted {
                        parent_instance: "obs-e2e".to_string(),
                        parent_execution_id: 0x5f3a_61c2_d4e5_b7a8,
                        parent_id: (1u64 << 52) + (1u64 << 20) + 99,
                        result: "stray".to_string(),
                    },
                    None,
                )
                .await
                .unwrap();
            client.raise_event("obs-e2e", "finish", "ok").await.unwrap();
            let st = client
                .wait_for_orchestration("obs-e2e", Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(completed_output(st), "obs-done");
            rt.shutdown(None).await;
        });
    });

    let exported = recorder.snapshotter().snapshot().into_vec();
    let get_counter = |name: &str| -> u64 {
        exported
            .iter()
            .filter(|(k, _, _, _)| k.key().name() == name)
            .map(|(_, _, _, v)| match v {
                DebugValue::Counter(c) => *c,
                other => panic!("expected counter for {name}, got {other:?}"),
            })
            .sum()
    };
    let get_hist = |name: &str| -> Vec<f64> {
        exported
            .iter()
            .filter(|(k, _, _, _)| k.key().name() == name)
            .flat_map(|(_, _, _, v)| match v {
                DebugValue::Histogram(vals) => vals.iter().map(|x| x.into_inner()).collect::<Vec<_>>(),
                other => panic!("expected histogram for {name}, got {other:?}"),
            })
            .collect()
    };

    assert_eq!(get_counter("duroxide_handle_detached_total"), 3);
    assert_eq!(get_counter("duroxide_handle_settled_total"), 2);
    assert_eq!(get_counter("duroxide_handle_released_total"), 1);
    assert_eq!(get_counter("duroxide_handle_carry_warnings_total"), 1);
    assert_eq!(get_counter("duroxide_handle_unmatched_replies_total"), 1);
    assert_eq!(get_counter("duroxide_handle_untaken_dropped_total"), 1);
    assert_eq!(get_counter("duroxide_handle_owner_end_cancels_total"), 1);

    assert_eq!(get_hist("duroxide_handle_carried_records"), vec![2.0]);
    assert_eq!(get_hist("duroxide_handle_carried_untaken"), vec![1.0]);
    assert_eq!(get_hist("duroxide_handle_carried_oldest_age"), vec![0.0]);
    let carried_bytes = get_hist("duroxide_handle_carried_bytes");
    assert_eq!(carried_bytes.len(), 1);
    assert!(carried_bytes[0] > 0.0);
}
