// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

mod common;

use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{Provider, WorkItem};
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    ActivityContext, AppErrorKind, Client, ErrorDetails, Event, EventKind, OrchestrationContext, OrchestrationRegistry,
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
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn build_case_a_registries() -> (ActivityRegistry, OrchestrationRegistry) {
    let activities = ActivityRegistry::builder()
        .register("Slow", |_ctx: ActivityContext, input: String| async move {
            tokio::time::sleep(Duration::from_millis(700)).await;
            Ok(input)
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Echo",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .register(
            "EchoAfterActivity",
            |ctx: OrchestrationContext, input: String| async move {
                let r = ctx.schedule_activity("Slow", input).await?;
                Ok(r)
            },
        )
        .build();

    (activities, orchestrations)
}

fn build_case_b_registries() -> (ActivityRegistry, OrchestrationRegistry) {
    let activities = ActivityRegistry::builder().build();

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "DropAndFinish",
            |ctx: OrchestrationContext, _input: String| async move {
                let c = ctx.schedule_sub_orchestration("Child", "x");
                drop(c);
                Ok("done".to_string())
            },
        )
        .register(
            "Child",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .register(
            "Echo",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .register("FinishOnly", |_ctx: OrchestrationContext, _input: String| async move {
            Ok("done".to_string())
        })
        .build();

    (activities, orchestrations)
}

async fn assert_completed(
    label: &str,
    client: &Client,
    instance: &str,
    expected_output: &str,
    timeout: Duration,
    rt: Arc<runtime::Runtime>,
) {
    let wait_res = client.wait_for_orchestration(instance, timeout).await;
    let status_after = client.get_orchestration_status(instance).await;
    let depths = client.get_queue_depths().await;

    rt.shutdown(None).await;

    match wait_res {
        Ok(OrchestrationStatus::Completed { output, .. }) => {
            assert_eq!(
                output, expected_output,
                "{label}: expected Completed({expected_output:?}), got Completed({output:?}); status_after={status_after:?}; queue_depths={depths:?}"
            );
        }
        Ok(other) => {
            panic!(
                "{label}: expected Completed({expected_output:?}), got {other:?}; status_after={status_after:?}; queue_depths={depths:?}"
            );
        }
        Err(e) => {
            panic!(
                "{label}: wait_for_orchestration({instance}, {timeout:?}) failed with Err({e:?}); status_after={status_after:?}; queue_depths={depths:?}"
            );
        }
    }
}

// ============================================================================
// Ported scratch controls and tests (Fix 1)
// ============================================================================

#[tokio::test]
async fn ghost_control() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let (activities, orchestrations) = build_case_a_registries();
    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client.start_orchestration("dx79-ctrl-a1", "Echo", "hi").await.unwrap();
    let res_a1 = client
        .wait_for_orchestration("dx79-ctrl-a1", Duration::from_secs(8))
        .await;

    client
        .start_orchestration("dx79-ctrl-a3", "EchoAfterActivity", "hi")
        .await
        .unwrap();
    let saw_scheduled = wait_for_history(
        &store,
        "dx79-ctrl-a3",
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ActivityScheduled { .. })),
        Duration::from_secs(5),
    )
    .await;
    let res_a3 = client
        .wait_for_orchestration("dx79-ctrl-a3", Duration::from_secs(8))
        .await;

    rt.shutdown(None).await;

    match res_a1 {
        Ok(OrchestrationStatus::Completed { output, .. }) => assert_eq!(output, "hi"),
        other => panic!("CONTROL A1: expected Completed(\"hi\"), got {other:?}"),
    }
    assert!(saw_scheduled, "CONTROL A3: ActivityScheduled never appeared");
    match res_a3 {
        Ok(OrchestrationStatus::Completed { output, .. }) => assert_eq!(output, "hi"),
        other => panic!("CONTROL A3: expected Completed(\"hi\"), got {other:?}"),
    }
}

#[tokio::test]
async fn ghost_cancel_does_not_block_later_start() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let (activities, orchestrations) = build_case_a_registries();
    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client.cancel_instance("dx79-ghost-a1", "x").await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    client.start_orchestration("dx79-real-a1", "Echo", "hi").await.unwrap();

    assert_completed("A1", &client, "dx79-real-a1", "hi", Duration::from_secs(8), rt).await;
}

#[tokio::test]
async fn ghost_event_does_not_block_later_start() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let (activities, orchestrations) = build_case_a_registries();
    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client.raise_event("dx79-ghost-a2", "E", "d").await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    client.start_orchestration("dx79-real-a2", "Echo", "hi").await.unwrap();

    assert_completed("A2", &client, "dx79-real-a2", "hi", Duration::from_secs(8), rt).await;
}

#[tokio::test]
async fn ghost_cancel_does_not_block_running_instance() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let (activities, orchestrations) = build_case_a_registries();
    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("dx79-real-a3", "EchoAfterActivity", "hi")
        .await
        .unwrap();

    let saw_scheduled = wait_for_history(
        &store,
        "dx79-real-a3",
        |h| h.iter().any(|e| matches!(e.kind, EventKind::ActivityScheduled { .. })),
        Duration::from_secs(5),
    )
    .await;
    assert!(saw_scheduled, "A3: ActivityScheduled never appeared");

    client.cancel_instance("dx79-ghost-a3", "x").await.unwrap();

    assert_completed("A3", &client, "dx79-real-a3", "hi", Duration::from_secs(8), rt).await;
}

#[tokio::test]
async fn dropped_child_control() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let (activities, orchestrations) = build_case_b_registries();
    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("dx79-finish-parent", "FinishOnly", "")
        .await
        .unwrap();
    let parent_res = client
        .wait_for_orchestration("dx79-finish-parent", Duration::from_secs(8))
        .await;
    assert!(
        matches!(&parent_res, Ok(OrchestrationStatus::Completed { output, .. }) if output == "done"),
        "CONTROL B: expected parent Completed(\"done\"), got {parent_res:?}"
    );

    client.start_orchestration("dx79-real-b1c", "Echo", "hi").await.unwrap();

    assert_completed("CONTROL B", &client, "dx79-real-b1c", "hi", Duration::from_secs(8), rt).await;
}

#[tokio::test]
async fn dropped_child_at_completion_does_not_block_queue() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let (activities, orchestrations) = build_case_b_registries();
    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    let parent_id = "dx79-drop-parent";
    client
        .start_orchestration(parent_id, "DropAndFinish", "")
        .await
        .unwrap();

    let parent_res = client.wait_for_orchestration(parent_id, Duration::from_secs(8)).await;
    assert!(
        matches!(&parent_res, Ok(OrchestrationStatus::Completed { output, .. }) if output == "done"),
        "B1: expected parent Completed(\"done\"), got {parent_res:?}"
    );

    client.start_orchestration("dx79-real-b1", "Echo", "hi").await.unwrap();

    assert_completed("B1", &client, "dx79-real-b1", "hi", Duration::from_secs(8), rt).await;
}

// ============================================================================
// New Fix 1 regression tests
// ============================================================================

/// An abandon delay hides a child's start; a cancel fetched before the start
/// backs off without blocking other instances, then cancels the child when it starts.
#[tokio::test]
async fn cancel_fetched_before_child_start_waits_and_cancels() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());

    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            let _ = ctx.schedule_wait("never").await;
            Ok("unexpected".to_string())
        })
        .register(
            "Echo",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .build();

    let child_id = "dx79-early-cancel-child";
    let other_id = "dx79-early-cancel-other";

    // Enqueue child's StartOrchestration, then hide it behind a 1.5 s abandon delay.
    store
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: child_id.to_string(),
                orchestration: "WaitChild".to_string(),
                input: String::new(),
                version: None,
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: duroxide::INITIAL_EXECUTION_ID,
            },
            None,
        )
        .await
        .unwrap();
    let (fetched, token, _attempt) = store
        .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
        .await
        .unwrap()
        .expect("child start should be fetchable before hiding");
    assert_eq!(fetched.instance, child_id);
    store
        .abandon_orchestration_item(&token, Some(Duration::from_millis(1500)), true)
        .await
        .unwrap();

    // Enqueue CancelInstance (immediately visible) BEFORE starting the runtime.
    let client = Client::new(store.clone());
    client.cancel_instance(child_id, "early-cancel").await.unwrap();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;

    // Wait briefly so the dispatcher fetches and backs off the early cancel,
    // then verify another instance runs immediately while the child start is still hidden.
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.start_orchestration(other_id, "Echo", "unblocked").await.unwrap();
    let other_res = client
        .wait_for_orchestration(other_id, Duration::from_millis(900))
        .await;
    assert!(
        matches!(&other_res, Ok(OrchestrationStatus::Completed { output, .. }) if output == "unblocked"),
        "other instance must not be blocked while child start is hidden: got {other_res:?}"
    );

    // Once the child start becomes visible and the cancel's backoff expires,
    // the child must end as Cancelled (not stay Running).
    let child_res = client.wait_for_orchestration(child_id, Duration::from_secs(8)).await;
    rt.shutdown(None).await;

    match child_res {
        Ok(OrchestrationStatus::Failed {
            details:
                ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { reason },
                    ..
                },
            ..
        }) => {
            assert_eq!(reason, "early-cancel");
        }
        other => panic!("expected child to be Cancelled with reason 'early-cancel', got {other:?}"),
    }
}

/// A cancel for an instance that never starts is dropped after the retry budget,
/// emits a warning, increments the drop counter, and never blocks other instances.
#[tokio::test(flavor = "current_thread")]
async fn cancel_for_instance_that_never_starts_is_dropped_after_budget() {
    let (captured, _guard) = common::tracing_capture::install_tracing_capture();
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Echo",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .build();

    let options = RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        missing_instance_cancel_max_attempts: 3, // delays: 1s, 2s -> dropped on attempt 3 (~3s)
        ..Default::default()
    };

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        options,
    )
    .await;
    let client = Client::new(store.clone());

    let ghost_id = "dx79-never-starts-cancel";
    let real_id = "dx79-never-starts-real";

    client.cancel_instance(ghost_id, "ghost").await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Queue is not blocked while ghost cancel is retrying.
    client.start_orchestration(real_id, "Echo", "ok").await.unwrap();
    let real_res = client.wait_for_orchestration(real_id, Duration::from_secs(2)).await;
    assert!(
        matches!(&real_res, Ok(OrchestrationStatus::Completed { output, .. }) if output == "ok"),
        "ready instance must not be blocked by ghost cancel: got {real_res:?}"
    );

    // Wait until the ghost cancel exhausts its 3-attempt budget (1s + 2s = 3s) and is dropped.
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut dropped = 0u64;
    while Instant::now() < deadline {
        dropped = rt
            .observability_handle()
            .unwrap()
            .metrics_provider()
            .missing_instance_cancels_dropped();
        let depths = client.get_queue_depths().await.unwrap();
        if dropped >= 1 && depths.orchestrator_queue == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let depths = client.get_queue_depths().await.unwrap();
    let ghost_status = client.get_orchestration_status(ghost_id).await.unwrap();
    let ghost_execs = client.list_executions(ghost_id).await.unwrap_or_default();

    rt.shutdown(None).await;

    assert_eq!(
        dropped, 1,
        "expected missing_instance_cancels_dropped counter == 1, got {dropped}; depths={depths:?}"
    );
    assert_eq!(
        depths.orchestrator_queue, 0,
        "ghost cancel should be removed from orchestrator_queue after budget"
    );
    assert!(
        matches!(ghost_status, OrchestrationStatus::NotFound),
        "ghost instance must remain NotFound, got {ghost_status:?}"
    );
    assert!(
        ghost_execs.is_empty(),
        "dropping a missing-instance cancel must not create phantom execution rows: {ghost_execs:?}"
    );

    let saw_warn = captured.lock().unwrap().iter().any(|ev| {
        ev.level == tracing::Level::WARN
            && ev.field("instance").as_deref() == Some(ghost_id)
            && ev.message.to_lowercase().contains("cancel")
    });
    assert!(
        saw_warn,
        "expected WARN log for dropped missing-instance cancel on {ghost_id}"
    );
}

/// A child reply arriving for a parent that was deleted (no history) is dropped
/// at once with a warning and blocks no other instance.
#[tokio::test(flavor = "current_thread")]
async fn reply_to_deleted_parent_is_dropped_with_warning() {
    let (captured, _guard) = common::tracing_capture::install_tracing_capture();
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Echo",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .build();

    let deleted_parent = "dx79-deleted-parent";
    let real_id = "dx79-after-deleted-parent";

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(store.clone());

    // Create a real parent orchestration, let it complete, and delete it with delete_instance.
    client
        .start_orchestration(deleted_parent, "Echo", "parent-done")
        .await
        .unwrap();
    let initial_parent = client
        .wait_for_orchestration(deleted_parent, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        matches!(initial_parent, OrchestrationStatus::Completed { .. }),
        "parent must complete before deletion: {initial_parent:?}"
    );
    client.delete_instance(deleted_parent, false).await.unwrap();
    assert!(
        matches!(
            client.get_orchestration_status(deleted_parent).await.unwrap(),
            OrchestrationStatus::NotFound
        ),
        "deleted parent must be NotFound before late child reply arrives"
    );

    // Deliver a late SubOrchCompleted reply for the deleted parent, followed by a real start.
    store
        .enqueue_for_orchestrator(
            WorkItem::SubOrchCompleted {
                parent_instance: deleted_parent.to_string(),
                parent_execution_id: 1,
                parent_id: 2,
                result: "late-child-output".to_string(),
            },
            None,
        )
        .await
        .unwrap();

    client.start_orchestration(real_id, "Echo", "ok").await.unwrap();
    let real_res = client.wait_for_orchestration(real_id, Duration::from_secs(5)).await;

    // Wait briefly for queue depth to drain to 0.
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if client.get_queue_depths().await.unwrap().orchestrator_queue == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let depths = client.get_queue_depths().await.unwrap();
    let parent_status = client.get_orchestration_status(deleted_parent).await.unwrap();
    let parent_execs = client.list_executions(deleted_parent).await.unwrap_or_default();

    rt.shutdown(None).await;

    assert!(
        matches!(&real_res, Ok(OrchestrationStatus::Completed { output, .. }) if output == "ok"),
        "later instance must complete without being blocked: got {real_res:?}"
    );
    assert_eq!(
        depths.orchestrator_queue, 0,
        "orphan SubOrchCompleted must be dropped at once; depths={depths:?}"
    );
    assert!(
        matches!(parent_status, OrchestrationStatus::NotFound),
        "deleted parent must remain NotFound, got {parent_status:?}"
    );
    assert!(
        parent_execs.is_empty(),
        "dropping orphan reply must not create phantom execution rows: {parent_execs:?}"
    );

    let saw_warn = captured
        .lock()
        .unwrap()
        .iter()
        .any(|ev| ev.level == tracing::Level::WARN && ev.field("instance").as_deref() == Some(deleted_parent));
    assert!(
        saw_warn,
        "expected WARN log when dropping reply for deleted parent {deleted_parent}"
    );
}

/// When `missing_instance_cancel_max_attempts` exceeds `max_attempts`, the effective
/// retry budget is clamped to `max_attempts` so a waiting cancel never accumulates
/// enough attempts to immediately poison the child when its start appears.
#[tokio::test]
async fn missing_instance_cancel_budget_clamped_to_max_attempts() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Echo",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .build();

    let mut opts = fast_options();
    opts.max_attempts = 2;
    opts.missing_instance_cancel_max_attempts = 10;

    let rt =
        runtime::Runtime::start_with_options(store.clone(), ActivityRegistry::builder().build(), orchestrations, opts)
            .await;
    let client = Client::new(store.clone());

    client
        .cancel_instance("dx79-clamped-ghost", "never-started")
        .await
        .unwrap();

    // With max_attempts=2, attempt 1 delays 1s and attempt 2 drops the cancel (~1s total).
    // Without clamping to max_attempts, budget=10 would take ~4 minutes and time out here.
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut dropped = 0u64;
    while Instant::now() < deadline {
        dropped = rt
            .observability_handle()
            .unwrap()
            .metrics_provider()
            .missing_instance_cancels_dropped();
        if dropped >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let depths = client.get_queue_depths().await.unwrap();
    rt.shutdown(None).await;

    assert_eq!(
        dropped, 1,
        "cancel should drop at clamped budget max_attempts=2; dropped={dropped}, depths={depths:?}"
    );
    assert_eq!(depths.orchestrator_queue, 0);
}
