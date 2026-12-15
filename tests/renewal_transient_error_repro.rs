// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Regression for issue #56: a failed lock renewal must not lose the activity.

#![allow(clippy::unwrap_used, clippy::clone_on_ref_ptr)]

use common::fault_injection::{FailingProvider, WorkItemCall};
use duroxide::providers::WorkItem;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime::Runtime;
use duroxide::runtime::registry::{ActivityRegistry, OrchestrationRegistry};
use duroxide::{ActivityContext, Client, OrchestrationContext, OrchestrationStatus, RuntimeOptions};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

mod common;

#[tokio::test]
async fn one_retryable_renewal_error_must_not_lose_the_activity() {
    let (runs, provider) = run_work(FailingProvider::fail_next_renew_work_item_lock, |ctx, _| async move {
        tokio::select! {
            _ = ctx.cancelled() => Err("stopped on cancellation".to_string()),
            _ = tokio::time::sleep(Duration::from_secs(3)) => Ok("done".to_string()),
        }
    })
    .await;
    assert_eq!(runs, 1);
    assert!(provider.renewal_attempts.load(Ordering::SeqCst) >= 2);
    assert_single_completion(&provider);
}

#[tokio::test]
async fn permanent_renewal_error_preserves_success_during_grace() {
    let (runs, provider) = run_work(FailingProvider::fail_next_renewal_permanently, |ctx, _| async move {
        ctx.cancelled().await;
        Ok("done".to_string())
    })
    .await;
    assert_eq!(provider.renewal_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(runs, 1);
    assert_single_completion(&provider);
}

#[tokio::test]
async fn cancellation_error_during_grace_is_not_an_application_failure() {
    let (runs, provider) = run_work(FailingProvider::fail_next_renewal_permanently, |ctx, run| async move {
        if run == 1 {
            ctx.cancelled().await;
            return Err("cancelled".into());
        }
        Ok("done".into())
    })
    .await;
    assert_eq!(runs, 2);
    assert!(matches!(
        provider.work_item_calls().as_slice(),
        [
            WorkItemCall::Abandon { .. },
            WorkItemCall::Ack {
                completion: Some(WorkItem::ActivityCompleted { .. }),
                ..
            }
        ]
    ));
}

async fn run_work<Fut>(
    inject: fn(&FailingProvider),
    work: impl Fn(ActivityContext, u32) -> Fut + Send + Sync + 'static,
) -> (u32, Arc<FailingProvider>)
where
    Fut: Future<Output = Result<String, String>> + Send + 'static,
{
    let db = tempfile::NamedTempFile::new().unwrap();
    let sqlite = Arc::new(
        SqliteProvider::new(&format!("sqlite:{}", db.path().display()), None)
            .await
            .unwrap(),
    );
    let provider = Arc::new(FailingProvider::new(Arc::clone(&sqlite)));
    let runs = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&runs);
    let activities = ActivityRegistry::builder()
        .register("Work", move |ctx: ActivityContext, _input: String| {
            work(ctx, counter.fetch_add(1, Ordering::SeqCst) + 1)
        })
        .build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Orch", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_activity("Work", "{}").await
        })
        .build();
    let options = RuntimeOptions {
        worker_concurrency: 1,
        orchestration_concurrency: 1,
        // Renew after one second, with a lock that cannot expire during the test.
        worker_lock_timeout: Duration::from_secs(60),
        worker_lock_renewal_buffer: Duration::from_secs(59),
        activity_cancellation_grace_period: Duration::from_millis(500),
        ..Default::default()
    };
    let rt = Runtime::start_with_options(provider.clone(), activities, orchestrations, options).await;
    let client = Client::new(provider.clone());

    inject(&provider);
    client.start_orchestration("renewal-repro", "Orch", "").await.unwrap();
    let outcome = client
        .wait_for_orchestration("renewal-repro", Duration::from_secs(10))
        .await;
    rt.shutdown(None).await;

    let calls = provider.work_item_calls();
    let depths = Client::new(sqlite).get_queue_depths().await.unwrap();
    assert!(
        matches!(&outcome, Ok(OrchestrationStatus::Completed { output, .. }) if output == "done"),
        "renewal error lost the activity: {outcome:?}, worker {}, orchestrator {}, {calls:?}",
        depths.worker_queue,
        depths.orchestrator_queue,
    );
    (runs.load(Ordering::SeqCst), provider)
}

fn assert_single_completion(provider: &FailingProvider) {
    assert!(matches!(
        provider.work_item_calls().as_slice(),
        [WorkItemCall::Ack {
            completion: Some(WorkItem::ActivityCompleted { result, .. }),
            ..
        }] if result == "done"
    ));
}
