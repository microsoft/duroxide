// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

mod common;

use common::fault_injection::FailingProvider;
use duroxide::providers::Provider;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    AppErrorKind, Client, Either2, ErrorDetails, Event, EventKind, OrchestrationContext, OrchestrationRegistry,
    OrchestrationStatus,
};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn fast_options() -> RuntimeOptions {
    RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        ..Default::default()
    }
}

async fn wait_for_history<F>(store: &Arc<dyn Provider>, instance: &str, predicate: F, timeout: Duration) -> bool
where
    F: Fn(&[Event]) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let hist = store.read(instance).await.unwrap_or_default();
        if predicate(&hist) {
            return true;
        }
        if Instant::now() > deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ============================================================================
// Fix 2: Child size-limit failure reply + single terminal event
// ============================================================================

async fn run_child_limit_failure(oversized_status: bool, parent_id: &str) {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());

    let orchestrations = OrchestrationRegistry::builder()
        .register("Parent", |ctx: OrchestrationContext, _input: String| async move {
            match ctx
                .select2(
                    ctx.schedule_sub_orchestration("Child", ""),
                    ctx.schedule_timer(Duration::from_secs(6)),
                )
                .await
            {
                Either2::First(r) => Ok(format!("replied:{}", r.is_ok())),
                Either2::Second(()) => Ok("no-reply".to_string()),
            }
        })
        .register("Child", move |ctx: OrchestrationContext, _input: String| async move {
            if oversized_status {
                ctx.set_custom_status("x".repeat(300 * 1024));
            } else {
                ctx.set_custom_status("ok");
            }
            Ok("done".to_string())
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

    client.start_orchestration(parent_id, "Parent", "").await.unwrap();

    let status = client
        .wait_for_orchestration(parent_id, Duration::from_secs(20))
        .await
        .unwrap();

    rt.shutdown(None).await;

    let expected = if oversized_status {
        "replied:false"
    } else {
        "replied:true"
    };
    match status {
        OrchestrationStatus::Completed { output, .. } => {
            assert_eq!(
                output, expected,
                "expected Completed({expected:?}), got Completed({output:?})"
            );
        }
        other => panic!("expected Completed({expected:?}), got {other:?}"),
    }
}

#[tokio::test]
async fn child_limit_failure_control() {
    run_child_limit_failure(false, "dx79-case3-ctrl").await;
}

#[tokio::test]
async fn child_limit_failure_sends_reply_to_parent() {
    run_child_limit_failure(true, "dx79-case3-red").await;
}

/// A turn that completes and then hits a size limit must persist exactly one
/// terminal event (`OrchestrationFailed`), with no preceding `OrchestrationCompleted`
/// and contiguous event IDs.
#[tokio::test]
async fn limit_failure_leaves_one_terminal_event() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "OversizedComplete",
            |ctx: OrchestrationContext, _input: String| async move {
                ctx.set_custom_status("x".repeat(300 * 1024));
                Ok("done".to_string())
            },
        )
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());

    let id = "dx79-limit-single-terminal";
    client.start_orchestration(id, "OversizedComplete", "").await.unwrap();

    let status = client
        .wait_for_orchestration(id, Duration::from_secs(10))
        .await
        .unwrap();
    let history = client.read_execution_history(id, 1).await.unwrap();
    rt.shutdown(None).await;

    assert!(
        matches!(status, OrchestrationStatus::Failed { .. }),
        "expected Failed status, got {status:?}"
    );

    let terminal_events: Vec<&Event> = history
        .iter()
        .filter(|e| {
            matches!(
                e.kind,
                EventKind::OrchestrationCompleted { .. }
                    | EventKind::OrchestrationFailed { .. }
                    | EventKind::OrchestrationContinuedAsNew { .. }
            )
        })
        .collect();
    assert_eq!(
        terminal_events.len(),
        1,
        "expected exactly 1 terminal event, got {}: {history:?}",
        terminal_events.len()
    );
    assert!(
        matches!(terminal_events[0].kind, EventKind::OrchestrationFailed { .. }),
        "expected single terminal event to be OrchestrationFailed, got {:?}",
        terminal_events[0].kind
    );
    assert_eq!(
        history.last().unwrap().event_id(),
        terminal_events[0].event_id(),
        "OrchestrationFailed must be the last event in history"
    );

    // Event IDs must be strictly contiguous starting at 1.
    let ids: Vec<u64> = history.iter().map(|e| e.event_id()).collect();
    let expected_ids: Vec<u64> = (1..=history.len() as u64).collect();
    assert_eq!(ids, expected_ids, "event IDs must be contiguous: {history:?}");
}

// ============================================================================
// Fix 3: Fallback commit after failed save sends parent reply and child cancels
// ============================================================================

#[tokio::test]
async fn fallback_commit_sends_parent_reply_and_cancels() {
    let sqlite = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let failing = Arc::new(FailingProvider::new(sqlite.clone()));
    let store: Arc<dyn Provider> = failing.clone();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Grandparent", |ctx: OrchestrationContext, _input: String| async move {
            match ctx
                .select2(
                    ctx.schedule_sub_orchestration_with_id("Middle", "dx79-fb-mid", ""),
                    ctx.schedule_timer(Duration::from_secs(6)),
                )
                .await
            {
                Either2::First(Ok(val)) => Ok(format!("mid-ok:{val}")),
                Either2::First(Err(err)) => Ok(format!("mid-failed:{err}")),
                Either2::Second(()) => Ok("no-reply".to_string()),
            }
        })
        .register("Middle", |ctx: OrchestrationContext, _input: String| async move {
            let child = ctx.schedule_sub_orchestration_with_id("RunningChild", "dx79-fb-child", "");
            let go = ctx.schedule_wait("go");
            match ctx.select2(go, child).await {
                Either2::First(_) => Ok("mid-done".to_string()),
                Either2::Second(r) => r,
            }
        })
        .register("RunningChild", |ctx: OrchestrationContext, _input: String| async move {
            let _ = ctx.schedule_wait("hold").await;
            Ok("child-done".to_string())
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
        .start_orchestration("dx79-fb-gp", "Grandparent", "")
        .await
        .unwrap();

    // Wait until Grandparent, Middle, and RunningChild have all committed turn 1.
    let gp_ready = wait_for_history(
        &store,
        "dx79-fb-gp",
        |h| h.iter().any(|e| matches!(e.kind, EventKind::TimerCreated { .. })),
        Duration::from_secs(5),
    )
    .await;
    assert!(gp_ready, "Grandparent never created timeout timer");

    let child_started = wait_for_history(
        &store,
        "dx79-fb-child",
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;
    assert!(child_started, "RunningChild never subscribed to hold event");

    let mid_ready = wait_for_history(
        &store,
        "dx79-fb-mid",
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
        Duration::from_secs(5),
    )
    .await;
    assert!(mid_ready, "Middle never subscribed to go event");

    // Only Grandparent's future-visible 6s TimerFired should remain in orchestrator_queue.
    let q_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < q_deadline {
        if client.get_queue_depths().await.unwrap().orchestrator_queue == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        client.get_queue_depths().await.unwrap().orchestrator_queue,
        1,
        "expected only Grandparent's delayed timer in orchestrator_queue before injecting fault"
    );

    // Fail Middle's primary turn-2 ack permanently, while allowing the fallback
    // OrchestrationFailed commit to succeed.
    failing.set_allow_failure_commits(true);
    failing.fail_next_ack_orchestration_item();

    client.raise_event("dx79-fb-mid", "go", "trigger").await.unwrap();

    // 1. Middle itself must reach Failed (Infrastructure).
    let mid_status = client
        .wait_for_orchestration("dx79-fb-mid", Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        matches!(
            mid_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Infrastructure { .. },
                ..
            }
        ),
        "expected Middle to fail with Infrastructure error, got {mid_status:?}"
    );

    // 2. Grandparent must receive SubOrchFailed(Infrastructure) from Middle's fallback commit,
    // which aborts the parent with Infrastructure failure instead of timing out with "no-reply".
    let gp_status = client
        .wait_for_orchestration("dx79-fb-gp", Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        matches!(
            gp_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Infrastructure { .. },
                ..
            }
        ),
        "expected Grandparent to fail with Middle's Infrastructure reply, got {gp_status:?}"
    );

    // 3. RunningChild must receive CancelInstance from Middle's fallback commit and end Cancelled.
    let child_status = client
        .wait_for_orchestration("dx79-fb-child", Duration::from_secs(5))
        .await
        .unwrap();
    rt.shutdown(None).await;

    assert!(
        matches!(
            child_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { .. },
                    ..
                },
                ..
            }
        ),
        "expected RunningChild to be Cancelled by Middle's fallback commit, got {child_status:?}"
    );
}
