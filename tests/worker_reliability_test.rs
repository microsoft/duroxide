// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::clone_on_ref_ptr)]
#![allow(clippy::expect_used)]

use common::fault_injection::{FailingProvider, WorkItemCall};
use duroxide::EventKind;
use duroxide::providers::WorkItem;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime;
use duroxide::runtime::registry::{ActivityRegistry, OrchestrationRegistry};
use duroxide::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

mod common;
#[path = "common/runtime_lifecycle.rs"]
mod lifecycle_support;

#[tokio::test]
async fn lifecycle_fetch_and_ack_faults_preserve_activity_redelivery_at_commit_boundaries() {
    use duroxide::runtime::test_hooks::{LifecyclePoint, ProviderOperation};
    use duroxide::runtime::{Runtime, RuntimeShutdownError};
    use lifecycle_support::{Fixture, bounded, entered, options, until};
    use std::time::Duration;
    for operation in [ProviderOperation::FetchActivity, ProviderOperation::AcknowledgeActivity] {
        for after_commit in [false, true] {
            let f = Fixture::new().await;
            let registry = OrchestrationRegistry::builder()
                .register("recover", |ctx: OrchestrationContext, _: String| async move {
                    ctx.schedule_activity("work", "payload").await
                })
                .build();
            let activity = ActivityRegistry::builder()
                .register("work", |_: ActivityContext, _: String| async {
                    Ok("recovered".to_string())
                })
                .build();
            let mut seed_options = options();
            seed_options.worker_concurrency = 0;
            let seed =
                Runtime::start_with_options(Arc::clone(&f.inner), activity.clone(), registry.clone(), seed_options)
                    .await;
            f.client()
                .start_orchestration("activity-recovery", "recover", "")
                .await
                .unwrap();
            assert!(
                common::wait_for_history(
                    Arc::clone(&f.inner),
                    "activity-recovery",
                    |events| events
                        .iter()
                        .any(|event| matches!(event.kind, EventKind::ActivityScheduled { .. })),
                    2000
                )
                .await
            );
            seed.shutdown(None).await;

            let point = if after_commit {
                LifecyclePoint::ProviderReturn(operation)
            } else {
                LifecyclePoint::ProviderEnter(operation)
            };
            let held = f.hold(point);
            f.hooks.fail_once(point).unwrap();
            let mut config = options();
            config.orchestration_concurrency = 0;
            config.worker_lock_timeout = Duration::from_millis(50);
            let runtime = f.prepare(activity.clone(), registry.clone(), config);
            Arc::clone(&runtime).start_execution().await.unwrap();
            entered(&held).await;
            assert!(f.provider.active_operations() > 0);
            held.release();
            until(|| f.hooks.hits(LifecyclePoint::ShutdownCoordinator) > 0).await;
            assert_eq!(
                bounded(runtime.shutdown_with_grace(Duration::ZERO)).await,
                Err(RuntimeShutdownError::Failed { quiescent: true })
            );
            f.assert_retired();
            let peer = Runtime::start_with_options(Arc::clone(&f.inner), activity, registry, options()).await;
            assert!(
                matches!(bounded(f.client().wait_for_orchestration("activity-recovery", Duration::from_secs(3))).await.unwrap(),
                OrchestrationStatus::Completed { output, .. } if output == "recovered")
            );
            peer.shutdown(None).await;
            let history = f.inner.read("activity-recovery").await.unwrap();
            assert_eq!(
                history
                    .iter()
                    .filter(|event| matches!(event.kind, EventKind::ActivityCompleted { .. }))
                    .count(),
                1
            );
            assert!(
                !history
                    .iter()
                    .any(|event| matches!(event.kind, EventKind::ActivityFailed { .. }))
            );
        }
    }
}

/// Test that verifies activity completion reliability after crash between dequeue and enqueue
///
/// Scenario:
/// 1. Orchestration schedules an activity
/// 2. Activity is dequeued from worker queue and executed
/// 3. System crashes after activity execution but before completion is enqueued
/// 4. System restarts
/// 5. Activity should be redelivered and executed again (at-least-once semantics)
#[tokio::test]
async fn activity_reliability_after_crash_before_completion_enqueue() {
    use duroxide::runtime::test_hooks::{LifecyclePoint, ProviderOperation};
    use lifecycle_support::{Fixture, bounded, entered, options};

    let (store, _temp_dir) = common::create_sqlite_store_disk().await;
    let f = Fixture::with_store(store.clone());
    let held = f.hold(LifecyclePoint::ProviderEnter(ProviderOperation::AcknowledgeActivity));
    let runtime_options = runtime::RuntimeOptions {
        worker_lock_timeout: Duration::from_secs(1),
        ..options()
    };
    let activity_calls = Arc::new(AtomicU32::new(0));

    // Simple orchestration that schedules an activity and waits for completion
    let orch = |ctx: OrchestrationContext, input: String| async move {
        ctx.trace_info("Starting activity reliability test orchestration");

        // Schedule an activity
        let result = ctx.schedule_activity("TestActivity", input).await?;

        ctx.trace_info("Activity completed successfully");
        Ok(format!("Activity result: {result}"))
    };

    let calls = Arc::clone(&activity_calls);
    let activity_registry = ActivityRegistry::builder()
        .register("TestActivity", move |_ctx: ActivityContext, input: String| {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                println!("Executing TestActivity with input: {input}");
                Ok(format!("Processed: {input}"))
            }
        })
        .build();

    let orchestration_registry = OrchestrationRegistry::builder()
        .register("ActivityReliabilityTest", orch)
        .build();

    // Phase 1: Execute the activity, but hold its durable acknowledgement.
    let store1 = store.clone();
    let rt1 = f.prepare(
        activity_registry.clone(),
        orchestration_registry.clone(),
        runtime_options.clone(),
    );
    Arc::clone(&rt1).start_execution().await.unwrap();

    let instance = "inst-activity-reliability";
    let client1 = duroxide::Client::new(store1.clone());
    client1
        .start_orchestration(instance, "ActivityReliabilityTest", "test-data")
        .await
        .unwrap();

    // Wait for activity to be scheduled
    assert!(
        common::wait_for_history(
            store1.clone(),
            instance,
            |h| h.iter().any(|e| matches!(&e.kind, EventKind::ActivityScheduled { .. })),
            2_000
        )
        .await,
        "Activity should be scheduled"
    );
    entered(&held).await;
    assert_eq!(
        activity_calls.load(Ordering::SeqCst),
        1,
        "Activity must execute before its acknowledgement is interrupted"
    );

    // Verify activity hasn't completed yet (we'll simulate crash before completion)
    let hist_before = store1.read(instance).await.unwrap();
    assert!(
        !hist_before
            .iter()
            .any(|e| matches!(&e.kind, EventKind::ActivityCompleted { .. })),
        "Activity should not have completed yet"
    );

    // Verify activity was scheduled but not completed
    assert!(
        hist_before
            .iter()
            .any(|e| matches!(&e.kind, EventKind::ActivityScheduled { name, .. } if name == "TestActivity"))
    );
    assert!(
        !hist_before.iter().any(
            |e| matches!(&e.kind, EventKind::ActivityCompleted { result, .. } if result == "Processed: test-data")
        )
    );

    // Force retirement while acknowledgement is held, leaving the leased item durable.
    println!("Simulating crash - shutting down runtime before activity completes...");
    assert_eq!(
        bounded(rt1.shutdown_with_grace(Duration::ZERO)).await.unwrap(),
        runtime::ShutdownOutcome::Forced
    );
    f.assert_retired();
    held.release();

    // Phase 2: "Restart" system with new runtime but same store
    println!("Restarting system...");
    let store2 = store.clone();
    let rt2 = runtime::Runtime::start_with_options(
        store2.clone(),
        activity_registry,
        orchestration_registry,
        runtime_options,
    )
    .await;

    // The runtime should automatically resume the orchestration and reprocess pending activities

    // Wait for orchestration to complete
    let client2 = duroxide::Client::new(store2.clone());
    match client2
        .wait_for_orchestration(instance, std::time::Duration::from_secs(10))
        .await
        .unwrap()
    {
        runtime::OrchestrationStatus::Completed { output, .. } => {
            assert_eq!(output, "Activity result: Processed: test-data");
            println!("✅ Orchestration completed successfully after restart");
        }
        runtime::OrchestrationStatus::Failed { details, .. } => {
            panic!("Orchestration failed after restart: {}", details.display_message());
        }
        status => {
            panic!("Unexpected orchestration status after restart: {status:?}");
        }
    }

    // Verify the activity actually completed
    let hist_after = store2.read(instance).await.unwrap();
    assert!(
        activity_calls.load(Ordering::SeqCst) >= 2,
        "The unacknowledged activity must execute again after restart"
    );

    // Debug: print all events (can be removed in production)
    println!("History after restart:");
    for (i, event) in hist_after.iter().enumerate() {
        println!("  {i}: {event:?}");
    }

    // Should have exactly one ActivityScheduled and one ActivityCompleted for our TestActivity
    let test_activity_scheduled_count = hist_after
        .iter()
        .filter(|e| matches!(&e.kind, EventKind::ActivityScheduled { name, .. } if name == "TestActivity"))
        .count();
    let test_activity_completed_count = hist_after
        .iter()
        .filter(|e| matches!(&e.kind, EventKind::ActivityCompleted { result, .. } if result == "Processed: test-data"))
        .count();

    assert_eq!(
        test_activity_scheduled_count, 1,
        "Should have exactly one TestActivity scheduled event"
    );
    assert_eq!(
        test_activity_completed_count, 1,
        "Should have exactly one TestActivity completed event"
    );

    println!("✅ Activity reliability test passed - activity completed correctly after restart");
    rt2.shutdown(None).await;
}

/// Test multiple activities with crash/recovery
///
/// This test verifies that scheduled activities persist across system crashes and completions
/// resume correctly after restart. SQLite provider provides transactional guarantees that
/// ensure history and work items are persisted atomically.
///
/// Test flow:
/// 1. Start orchestration with 3 parallel activities
/// 2. Wait for all activities to be scheduled in history
/// 3. Crash runtime before any activity completes
/// 4. Restart runtime and verify all activities complete successfully
#[tokio::test]
async fn multiple_activities_reliability_after_crash() {
    use duroxide::runtime::test_hooks::{LifecyclePoint, ProviderOperation};
    use lifecycle_support::{Fixture, bounded, entered, options};

    let (store, _temp_dir) = common::create_sqlite_store_disk().await;
    let f = Fixture::with_store(store.clone());
    let held = f.hold(LifecyclePoint::ProviderEnter(ProviderOperation::AcknowledgeActivity));
    let runtime_options = runtime::RuntimeOptions {
        worker_lock_timeout: Duration::from_secs(1),
        ..options()
    };

    // Orchestration with multiple activities
    let orch = |ctx: OrchestrationContext, _input: String| async move {
        ctx.trace_info("Starting multi-activity reliability test");

        // Schedule three activities in parallel
        let a1 = ctx.schedule_activity("TestActivity", "task1");
        let a2 = ctx.schedule_activity("TestActivity", "task2");
        let a3 = ctx.schedule_activity("TestActivity", "task3");

        // Wait for all activities
        let results = ctx.join(vec![a1, a2, a3]).await;

        let mut outputs = Vec::new();
        for result in results {
            match result {
                Ok(output) => outputs.push(output),
                Err(e) => return Err(e),
            }
        }

        Ok(format!("All activities completed: {outputs:?}"))
    };

    let activity_registry = ActivityRegistry::builder()
        .register("TestActivity", |_ctx: ActivityContext, input: String| async move {
            println!("Executing TestActivity with input: {input}");
            Ok(format!("Processed: {input}"))
        })
        .build();

    let orchestration_registry = OrchestrationRegistry::builder()
        .register("MultiActivityTest", orch)
        .build();

    // Phase 1: Start and wait for all activities to be scheduled
    let store1 = store.clone();
    let rt1 = f.prepare(
        activity_registry.clone(),
        orchestration_registry.clone(),
        runtime_options.clone(),
    );
    Arc::clone(&rt1).start_execution().await.unwrap();

    let instance = "inst-multi-activity-reliability";
    let client1 = duroxide::Client::new(store1.clone());
    client1
        .start_orchestration(instance, "MultiActivityTest", "")
        .await
        .unwrap();

    // Wait for all 3 activities to be scheduled
    assert!(
        common::wait_for_history(
            store1.clone(),
            instance,
            |h| h
                .iter()
                .filter(|e| matches!(&e.kind, EventKind::ActivityScheduled { .. }))
                .count()
                >= 3,
            2_000
        )
        .await,
        "All 3 activities should be scheduled"
    );
    entered(&held).await;

    // Crash before any activity completes
    let hist_before = store1.read(instance).await.unwrap();
    assert_eq!(
        hist_before
            .iter()
            .filter(|e| matches!(&e.kind, EventKind::ActivityCompleted { .. }))
            .count(),
        0,
        "No activities should have completed yet"
    );

    println!("Crashing with 3 pending activities...");
    assert_eq!(
        bounded(rt1.shutdown_with_grace(Duration::ZERO)).await.unwrap(),
        runtime::ShutdownOutcome::Forced
    );
    f.assert_retired();
    held.release();

    // Phase 2: Restart and verify all activities complete
    println!("Restarting...");
    let store2 = store.clone();
    let rt2 = runtime::Runtime::start_with_options(
        store2.clone(),
        activity_registry,
        orchestration_registry,
        runtime_options,
    )
    .await;

    // Wait for completion
    let client2 = duroxide::Client::new(store2.clone());
    match client2
        .wait_for_orchestration(instance, std::time::Duration::from_secs(20))
        .await
        .unwrap()
    {
        runtime::OrchestrationStatus::Completed { output, .. } => {
            println!("✅ All activities completed after recovery");
            assert!(output.contains("All activities completed"));
        }
        runtime::OrchestrationStatus::Failed { details, .. } => {
            panic!("Orchestration failed: {}", details.display_message());
        }
        status => {
            panic!("Unexpected status: {status:?}");
        }
    }

    // Verify all 3 TestActivity activities completed
    let hist_after = store2.read(instance).await.unwrap();
    let test_activity_completed_count = hist_after
        .iter()
        .filter(
            |e| matches!(&e.kind, EventKind::ActivityCompleted { result, .. } if result.starts_with("Processed: task")),
        )
        .count();

    assert_eq!(
        test_activity_completed_count, 3,
        "All 3 TestActivity activities should have completed"
    );

    rt2.shutdown(None).await;
}

struct AckTest {
    provider: Arc<FailingProvider>,
    client: Client,
    rt: Arc<runtime::Runtime>,
    _db: tempfile::NamedTempFile,
}

impl AckTest {
    async fn new(activities: ActivityRegistry) -> Self {
        // WAL keeps exact call counts independent of shared-cache deadlocks.
        let db = tempfile::NamedTempFile::new().unwrap();
        let sqlite = Arc::new(
            SqliteProvider::new(&format!("sqlite:{}", db.path().display()), None)
                .await
                .unwrap(),
        );
        let provider = Arc::new(FailingProvider::new(sqlite));
        let orchestrations = OrchestrationRegistry::builder()
            .register("AckOrch", |ctx: OrchestrationContext, _input: String| async move {
                ctx.schedule_activity("CountingActivity", "{}").await
            })
            .build();
        let options = runtime::RuntimeOptions {
            worker_concurrency: 1,
            orchestration_concurrency: 1,
            worker_lock_timeout: Duration::from_secs(2),
            worker_lock_renewal_buffer: Duration::from_millis(500),
            activity_cancellation_grace_period: Duration::ZERO,
            ..Default::default()
        };
        let rt = runtime::Runtime::start_with_options(provider.clone(), activities, orchestrations, options).await;
        let client = Client::new(provider.clone());

        Self {
            provider,
            client,
            rt,
            _db: db,
        }
    }

    async fn start(&self) {
        self.client
            .start_orchestration("ack-test", "AckOrch", "")
            .await
            .unwrap();
    }

    async fn finish(&self) -> runtime::OrchestrationStatus {
        let status = self
            .client
            .wait_for_orchestration("ack-test", Duration::from_secs(10))
            .await
            .unwrap();

        // A commit can become visible before the worker finishes retrying its acknowledgement.
        Arc::clone(&self.rt).shutdown(Some(10_000)).await;
        status
    }

    fn metrics_provider(&self) -> &runtime::observability::MetricsProvider {
        self.rt.observability_handle().unwrap().metrics_provider()
    }
}

fn counting_activity(result: Result<String, String>) -> (ActivityRegistry, Arc<AtomicU32>) {
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |_ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            let result = result.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                result
            }
        })
        .build();
    (activities, execution_count)
}

#[tokio::test]
async fn worker_abandon_on_ack_failure_enables_retry() {
    let (activities, execution_count) = counting_activity(Ok("done".to_string()));
    let test = AckTest::new(activities).await;
    test.provider.fail_next_ack_work_item();
    test.start().await;

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);

    let calls = test.provider.work_item_calls();
    let [
        WorkItemCall::Ack { token, completion },
        WorkItemCall::Abandon { token: abandoned },
        WorkItemCall::Ack {
            token: redelivered,
            completion: retried_completion,
        },
    ] = calls.as_slice()
    else {
        panic!("Permanent failure must abandon without retrying the ack: {calls:?}");
    };
    assert_eq!(token, abandoned);
    assert_ne!(token, redelivered);
    assert_eq!(completion, retried_completion);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 1);
    assert_eq!(test.metrics_provider().activity_ack_uncertain(), 0);
}

#[tokio::test]
async fn worker_retries_retryable_ack_failure_without_reexecuting_activity() {
    let (activities, execution_count) = counting_activity(Ok("done".to_string()));
    let test = AckTest::new(activities).await;
    test.provider.fail_next_ack_work_item_retryable(4);
    test.start().await;

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);
    assert_eq!(execution_count.load(Ordering::SeqCst), 1);

    let calls = test.provider.work_item_calls();
    assert_eq!(calls.len(), 5, "The fifth and final attempt must succeed");
    assert!(matches!(
        &calls[0],
        WorkItemCall::Ack {
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
            ..
        } if result == "done"
    ));
    assert_eq!(calls, vec![calls[0].clone(); 5]);
    assert_eq!(test.metrics_provider().activity_ack_uncertain(), 0);
}

#[tokio::test]
async fn worker_abandons_after_retryable_ack_attempts_are_exhausted() {
    let (activities, execution_count) = counting_activity(Ok("done".to_string()));
    let test = AckTest::new(activities).await;
    test.provider.fail_next_ack_work_item_retryable(5);
    test.start().await;

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);

    let calls = test.provider.work_item_calls();
    assert_eq!(calls.len(), 7, "Five attempts, abandon, then a successful redelivery");
    let WorkItemCall::Ack { token, completion } = &calls[0] else {
        panic!("Expected an acknowledgement: {calls:?}");
    };
    assert!(calls[..5].iter().all(|call| call == &calls[0]), "{calls:?}");
    assert_eq!(calls[5], WorkItemCall::Abandon { token: token.clone() });
    let WorkItemCall::Ack {
        token: redelivered,
        completion: retried_completion,
    } = &calls[6]
    else {
        panic!("Expected acknowledgement after redelivery: {calls:?}");
    };
    assert_ne!(token, redelivered);
    assert_eq!(completion, retried_completion);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 1);
    assert_eq!(test.metrics_provider().activity_ack_uncertain(), 0);
}

#[tokio::test]
async fn worker_retries_application_error_ack_without_reexecuting_activity() {
    let (activities, execution_count) = counting_activity(Err("activity error".to_string()));
    let test = AckTest::new(activities).await;
    test.provider.fail_next_ack_work_item_retryable(3);
    test.start().await;

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Failed { .. }
    ));
    assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);
    assert_eq!(execution_count.load(Ordering::SeqCst), 1);

    let calls = test.provider.work_item_calls();
    assert_eq!(calls.len(), 4);
    assert!(matches!(
        &calls[0],
        WorkItemCall::Ack {
            completion: Some(WorkItem::ActivityFailed {
                details: ErrorDetails::Application {
                    kind: AppErrorKind::ActivityFailed,
                    message,
                    retryable: false,
                },
                ..
            }),
            ..
        } if message == "activity error"
    ));
    assert_eq!(calls, vec![calls[0].clone(); 4]);
}

#[tokio::test(flavor = "current_thread")]
async fn worker_does_not_retry_cancelled_activity_ack() {
    let (captured, _guard) = common::tracing_capture::install_tracing_capture();
    let entered = Arc::new(tokio::sync::Notify::new());
    let activity_entered = entered.clone();
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |_ctx: ActivityContext, _input: String| {
            let entered = activity_entered.clone();
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                std::future::pending::<Result<String, String>>().await
            }
        })
        .build();
    let test = AckTest::new(activities).await;
    test.start().await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    test.provider.fail_next_ack_work_item_retryable(1);
    test.client
        .cancel_instance("ack-test", "test cancellation")
        .await
        .unwrap();

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Failed {
            details: ErrorDetails::Application {
                kind: AppErrorKind::Cancelled { .. },
                ..
            },
            ..
        }
    ));
    assert_eq!(test.provider.remaining_retryable_ack_failures(), 1);
    assert_eq!(execution_count.load(Ordering::SeqCst), 1);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);

    let calls = test.provider.work_item_calls();
    assert_eq!(
        calls.len(),
        1,
        "Cancellation must use a single fenced abandon and 0 acks: {calls:?}"
    );
    assert!(
        matches!(&calls[0], WorkItemCall::Abandon { .. }),
        "Cancellation must abandon instead of acking with None: {calls:?}"
    );

    let events = captured.lock().unwrap();
    let worker_warnings: Vec<_> = events
        .iter()
        .filter(|event| {
            event.level <= tracing::Level::WARN
                && (event.target.contains("worker")
                    || event.field("activity_id").is_some()
                    || event
                        .field("worker_id")
                        .is_some_and(|worker_id| worker_id.starts_with("work-")))
        })
        .collect();
    assert!(
        worker_warnings.is_empty(),
        "Normal cancellation must not emit worker warnings: {worker_warnings:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn worker_redelivers_after_transient_renewal_and_cancellation_ack_failures() {
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |_ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::future::pending::<()>().await;
                }
                Ok("done".to_string())
            }
        })
        .build();
    let test = AckTest::new(activities).await;
    test.provider.fail_next_renew_work_item_lock_permanent(1);
    test.start().await;

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);

    let calls = test.provider.work_item_calls();
    let [
        WorkItemCall::Abandon { token: abandoned },
        WorkItemCall::Ack {
            token: redelivered,
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
        },
    ] = calls.as_slice()
    else {
        panic!("A permanent renewal failure on a live lock must abandon and redeliver: {calls:?}");
    };
    assert_ne!(abandoned, redelivered);
    assert_eq!(result, "done");
}

#[tokio::test(flavor = "current_thread")]
async fn worker_retryable_ack_error_after_commit_is_reported_as_uncertain() {
    let (captured, _guard) = common::tracing_capture::install_tracing_capture();
    let (activities, execution_count) = counting_activity(Ok("done".to_string()));
    let test = AckTest::new(activities).await;
    test.provider.set_ack_then_fail(true);
    test.provider.fail_next_ack_work_item_retryable(1);
    test.start().await;

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);
    assert_eq!(execution_count.load(Ordering::SeqCst), 1);

    let calls = test.provider.work_item_calls();
    assert_eq!(calls.len(), 2);
    let WorkItemCall::Ack {
        completion: Some(WorkItem::ActivityCompleted { result, .. }),
        ..
    } = &calls[0]
    else {
        panic!("Expected an activity completion: {calls:?}");
    };
    assert_eq!(result, "done");
    assert_eq!(calls[0], calls[1]);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);
    assert_eq!(test.metrics_provider().activity_ack_uncertain(), 1);

    let events = captured.lock().unwrap();
    assert!(
        events
            .iter()
            .any(|event| event.field("ack_outcome").as_deref() == Some("uncertain")),
        "The runtime must report an uncertain acknowledgement outcome"
    );
    assert!(
        !events
            .iter()
            .any(|event| event.message.contains("activity acknowledgment or deferral failed")),
        "An uncertain acknowledgement must not be reported as a confirmed failure"
    );
    assert!(
        !events.iter().any(|event| event.message.contains("will be redelivered")),
        "An uncertain acknowledgement must not promise redelivery when the row may be gone"
    );
}

#[tokio::test]
async fn worker_uncertain_ack_before_commit_recovers_after_lock_expiry() {
    let (activities, execution_count) = counting_activity(Ok("done".to_string()));
    let test = AckTest::new(activities).await;
    test.provider.fail_next_ack_work_item_retryable(1);
    test.provider.fail_next_ack_work_item();
    test.start().await;

    assert!(matches!(
        test.finish().await,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);
    assert_eq!(test.metrics_provider().activity_ack_uncertain(), 1);

    let calls = test.provider.work_item_calls();
    assert_eq!(
        calls.len(),
        3,
        "Two uncertain ack attempts, then redelivery without abandon"
    );
    let WorkItemCall::Ack { token, completion } = &calls[0] else {
        panic!("Expected an acknowledgement: {calls:?}");
    };
    assert_eq!(calls[0], calls[1]);
    let WorkItemCall::Ack {
        token: redelivered,
        completion: retried_completion,
    } = &calls[2]
    else {
        panic!("Expected acknowledgement after lock expiry: {calls:?}");
    };
    assert_ne!(token, redelivered);
    assert_eq!(completion, retried_completion);
}

impl AckTest {
    async fn with_options(activities: ActivityRegistry, options: runtime::RuntimeOptions) -> Self {
        let db = tempfile::NamedTempFile::new().unwrap();
        let sqlite = Arc::new(
            SqliteProvider::new(&format!("sqlite:{}", db.path().display()), None)
                .await
                .unwrap(),
        );
        let provider = Arc::new(FailingProvider::new(sqlite));
        let orchestrations = OrchestrationRegistry::builder()
            .register("AckOrch", |ctx: OrchestrationContext, _input: String| async move {
                ctx.schedule_activity("CountingActivity", "{}").await
            })
            .build();
        let rt = runtime::Runtime::start_with_options(provider.clone(), activities, orchestrations, options).await;
        let client = Client::new(provider.clone());

        Self {
            provider,
            client,
            rt,
            _db: db,
        }
    }

    async fn finish_within(&self, timeout: Duration) -> Result<runtime::OrchestrationStatus, duroxide::ClientError> {
        let outcome = self.client.wait_for_orchestration("ack-test", timeout).await;
        Arc::clone(&self.rt).shutdown(Some(5_000)).await;
        outcome
    }
}

#[tokio::test]
async fn worker_retries_retryable_renewal_failure_and_completes_without_cancellation() {
    let execution_count = Arc::new(AtomicU32::new(0));
    let saw_cancellation = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let counter = execution_count.clone();
    let cancelled = saw_cancellation.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            let cancelled = cancelled.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::select! {
                    _ = ctx.cancelled() => {
                        cancelled.store(true, Ordering::SeqCst);
                        Err("stopped on cancellation".to_string())
                    }
                    _ = tokio::time::sleep(Duration::from_millis(2_500)) => Ok("done".to_string()),
                }
            }
        })
        .build();
    let options = runtime::RuntimeOptions {
        worker_concurrency: 1,
        orchestration_concurrency: 1,
        worker_lock_timeout: Duration::from_secs(60),
        worker_lock_renewal_buffer: Duration::from_secs(59),
        activity_cancellation_grace_period: Duration::from_millis(500),
        ..Default::default()
    };
    let test = AckTest::with_options(activities, options).await;
    test.provider.fail_next_renew_work_item_lock_retryable(2);
    test.start().await;

    let status = test
        .finish_within(Duration::from_secs(6))
        .await
        .expect("retryable renewal failure must not lose the activity");
    assert!(matches!(
        status,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 1);
    assert!(!saw_cancellation.load(Ordering::SeqCst));
    assert!(
        test.provider.renew_work_item_lock_calls() >= 3,
        "Expected 2 failed renewals plus at least 1 successful retry, got {}",
        test.provider.renew_work_item_lock_calls()
    );
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);

    let calls = test.provider.work_item_calls();
    assert_eq!(calls.len(), 1, "Expected single completion ack: {calls:?}");
    assert!(matches!(
        &calls[0],
        WorkItemCall::Ack {
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
            ..
        } if result == "done"
    ));
}

#[tokio::test]
async fn worker_cancels_and_abandons_when_retryable_renewal_exhausts_lease() {
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.cancelled().await;
                    return Err("stopped on cancellation".to_string());
                }
                Ok("recovered".to_string())
            }
        })
        .build();
    let options = runtime::RuntimeOptions {
        worker_concurrency: 1,
        orchestration_concurrency: 1,
        worker_lock_timeout: Duration::from_secs(2),
        worker_lock_renewal_buffer: Duration::from_millis(500),
        activity_cancellation_grace_period: Duration::from_millis(200),
        ..Default::default()
    };
    let test = AckTest::with_options(activities, options).await;
    // Renewal interval is 1s; retries at 1.0s, 1.2s, 1.6s exhaust the 2s lease before expiry.
    test.provider.fail_next_renew_work_item_lock_retryable(3);
    test.start().await;

    let status = test
        .finish_within(Duration::from_secs(6))
        .await
        .expect("exhausted renewal retries must abandon and redeliver rather than lose the activity");
    assert!(matches!(
        status,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "recovered"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);
    assert!(
        test.provider.renew_work_item_lock_calls() >= 3,
        "Expected at least 3 renewal attempts before giving up, got {}",
        test.provider.renew_work_item_lock_calls()
    );
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);

    let calls = test.provider.work_item_calls();
    let [
        WorkItemCall::Abandon { token: abandoned },
        WorkItemCall::Ack {
            token: redelivered,
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
        },
    ] = calls.as_slice()
    else {
        panic!("Expected fenced abandon followed by completion on redelivery: {calls:?}");
    };
    assert_ne!(abandoned, redelivered);
    assert_eq!(result, "recovered");
}

#[tokio::test]
async fn worker_redelivers_well_behaved_activity_after_permanent_renewal_error_on_valid_lock() {
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    tokio::select! {
                        _ = ctx.cancelled() => return Err("stopped on cancellation".to_string()),
                        _ = tokio::time::sleep(Duration::from_secs(5)) => return Ok("first".to_string()),
                    }
                }
                Ok("redelivered".to_string())
            }
        })
        .build();
    let options = runtime::RuntimeOptions {
        worker_concurrency: 1,
        orchestration_concurrency: 1,
        worker_lock_timeout: Duration::from_secs(60),
        worker_lock_renewal_buffer: Duration::from_secs(59),
        activity_cancellation_grace_period: Duration::from_millis(500),
        ..Default::default()
    };
    let test = AckTest::with_options(activities, options).await;
    test.provider.fail_next_renew_work_item_lock_permanent(1);
    test.start().await;

    let status = test
        .finish_within(Duration::from_secs(6))
        .await
        .expect("permanent renewal error on a valid lock must redeliver via abandon");
    assert!(matches!(
        status,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "redelivered"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);

    let calls = test.provider.work_item_calls();
    let [
        WorkItemCall::Abandon { token: abandoned },
        WorkItemCall::Ack {
            token: redelivered,
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
        },
    ] = calls.as_slice()
    else {
        panic!("Expected fenced abandon followed by completion on redelivery: {calls:?}");
    };
    assert_ne!(abandoned, redelivered);
    assert_eq!(result, "redelivered");
}

#[tokio::test]
async fn worker_recovers_after_retryable_renewal_and_retryable_completion_ack() {
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::select! {
                    _ = ctx.cancelled() => Err("stopped on cancellation".to_string()),
                    _ = tokio::time::sleep(Duration::from_millis(1_800)) => Ok("done".to_string()),
                }
            }
        })
        .build();
    let options = runtime::RuntimeOptions {
        worker_concurrency: 1,
        orchestration_concurrency: 1,
        worker_lock_timeout: Duration::from_secs(60),
        worker_lock_renewal_buffer: Duration::from_secs(59),
        activity_cancellation_grace_period: Duration::from_millis(500),
        ..Default::default()
    };
    let test = AckTest::with_options(activities, options).await;
    test.provider.fail_next_renew_work_item_lock_retryable(1);
    test.provider.fail_next_ack_work_item_retryable(2);
    test.start().await;

    let status = test
        .finish_within(Duration::from_secs(6))
        .await
        .expect("retryable renewal and completion ack errors must recover in one run");
    assert!(matches!(
        status,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "done"
    ));
    assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);
    assert_eq!(execution_count.load(Ordering::SeqCst), 1);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);

    let calls = test.provider.work_item_calls();
    assert_eq!(
        calls.len(),
        3,
        "Expected 3 completion ack attempts and 0 abandons: {calls:?}"
    );
    assert!(matches!(
        &calls[0],
        WorkItemCall::Ack {
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
            ..
        } if result == "done"
    ));
    assert_eq!(calls, vec![calls[0].clone(); 3]);
}

#[tokio::test(flavor = "current_thread")]
async fn worker_records_infra_error_and_redelivers_when_cancelled_abandon_fails_retryably() {
    let (captured, _guard) = common::tracing_capture::install_tracing_capture();
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.cancelled().await;
                    return Err("stopped on cancellation".to_string());
                }
                Ok("after-expiry".to_string())
            }
        })
        .build();
    let options = runtime::RuntimeOptions {
        worker_concurrency: 1,
        orchestration_concurrency: 1,
        worker_lock_timeout: Duration::from_secs(2),
        worker_lock_renewal_buffer: Duration::from_millis(500),
        activity_cancellation_grace_period: Duration::from_millis(200),
        ..Default::default()
    };
    let test = AckTest::with_options(activities, options).await;
    test.provider.fail_next_renew_work_item_lock_permanent(1);
    test.provider.fail_next_abandon_work_item_retryable(1);
    test.start().await;

    let status = test
        .finish_within(Duration::from_secs(6))
        .await
        .expect("retryable abandon failure must still redeliver after lock expiry");
    assert!(matches!(
        status,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "after-expiry"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 1);

    let calls = test.provider.work_item_calls();
    let [
        WorkItemCall::Abandon { token: abandoned },
        WorkItemCall::Ack {
            token: redelivered,
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
        },
    ] = calls.as_slice()
    else {
        panic!("Expected failed abandon then redelivered completion: {calls:?}");
    };
    assert_ne!(abandoned, redelivered);
    assert_eq!(result, "after-expiry");

    let events = captured.lock().unwrap();
    assert!(
        events.iter().any(|event| {
            event.level == tracing::Level::WARN
                && event
                    .message
                    .contains("Failed to abandon cancelled activity work item; waiting for lock expiry")
        }),
        "Retryable abandon failure on cancellation must log a warning"
    );
}

#[tokio::test]
async fn worker_drops_ok_returned_during_cancellation_grace_and_abandons_live_lock() {
    let execution_count = Arc::new(AtomicU32::new(0));
    let counter = execution_count.clone();
    let activities = ActivityRegistry::builder()
        .register("CountingActivity", move |ctx: ActivityContext, _input: String| {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.cancelled().await;
                    return Ok("cancelled-stub".to_string());
                }
                Ok("real-result".to_string())
            }
        })
        .build();
    let options = runtime::RuntimeOptions {
        worker_concurrency: 1,
        orchestration_concurrency: 1,
        worker_lock_timeout: Duration::from_secs(60),
        worker_lock_renewal_buffer: Duration::from_secs(59),
        activity_cancellation_grace_period: Duration::from_millis(500),
        ..Default::default()
    };
    let test = AckTest::with_options(activities, options).await;
    test.provider.fail_next_renew_work_item_lock_permanent(1);
    test.start().await;

    let status = test
        .finish_within(Duration::from_secs(6))
        .await
        .expect("cancelled Ok stub must be dropped and redelivered");
    assert!(matches!(
        status,
        runtime::OrchestrationStatus::Completed { output, .. } if output == "real-result"
    ));
    assert_eq!(execution_count.load(Ordering::SeqCst), 2);
    assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);

    let calls = test.provider.work_item_calls();
    let [
        WorkItemCall::Abandon { token: abandoned },
        WorkItemCall::Ack {
            token: redelivered,
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
        },
    ] = calls.as_slice()
    else {
        panic!("Expected fenced abandon followed by redelivered real completion: {calls:?}");
    };
    assert_ne!(abandoned, redelivered);
    assert_eq!(result, "real-result");
}
