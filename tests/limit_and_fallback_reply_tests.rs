// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

mod common;

use async_trait::async_trait;
use common::fault_injection::FailingProvider;
use duroxide::providers::error::ProviderError;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{
    DispatcherCapabilityFilter, ExecutionMetadata, OrchestrationItem, Provider, ProviderAdmin,
    ScheduledActivityIdentifier, SessionFetchConfig, TagFilter, WorkItem,
};
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    AppErrorKind, Client, Either2, ErrorDetails, Event, EventKind, OrchestrationContext, OrchestrationRegistry,
    OrchestrationStatus,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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

/// A parent whose turn fails a runtime size limit must cancel sub-orchestrations
/// that were started in earlier committed turns and record cancel breadcrumbs.
#[tokio::test]
async fn limit_failure_cancels_running_child() {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());

    let orchestrations = OrchestrationRegistry::builder()
        .register("Parent", |ctx: OrchestrationContext, _input: String| async move {
            let child = ctx.schedule_sub_orchestration_with_id("RunningChild", "dx79-limit-child", "");
            let _ = ctx.schedule_wait("trigger").await;
            ctx.set_custom_status("x".repeat(300 * 1024));
            // Keep child alive (do not drop via select2) so cancellation comes solely
            // from fail_orchestration_for_limit.
            child.await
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
        .start_orchestration("dx79-limit-parent", "Parent", "")
        .await
        .unwrap();

    // Wait until both parent and child have committed turn 1.
    assert!(
        wait_for_history(
            &store,
            "dx79-limit-parent",
            |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
            Duration::from_secs(5),
        )
        .await,
        "Parent never committed turn 1"
    );
    assert!(
        wait_for_history(
            &store,
            "dx79-limit-child",
            |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
            Duration::from_secs(5),
        )
        .await,
        "RunningChild never committed turn 1"
    );

    client.raise_event("dx79-limit-parent", "trigger", "go").await.unwrap();

    let parent_status = client
        .wait_for_orchestration("dx79-limit-parent", Duration::from_secs(5))
        .await
        .unwrap();
    let child_status = client
        .wait_for_orchestration("dx79-limit-child", Duration::from_secs(5))
        .await
        .unwrap();
    let parent_history = client.read_execution_history("dx79-limit-parent", 1).await.unwrap();
    rt.shutdown(None).await;

    assert!(
        matches!(
            parent_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Application { .. },
                ..
            }
        ),
        "expected Parent to fail with Application limit error, got {parent_status:?}"
    );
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
        "expected RunningChild to be Cancelled when Parent fails size limit, got {child_status:?}"
    );

    // Parent history must record SubOrchestrationCancelRequested before a single trailing OrchestrationFailed.
    let child_sched_id = parent_history
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::SubOrchestrationScheduled { instance, .. } if instance == "dx79-limit-child" => {
                Some(e.event_id())
            }
            _ => None,
        })
        .expect("expected SubOrchestrationScheduled for dx79-limit-child");
    assert!(
        parent_history.iter().any(|e| {
            matches!(e.kind, EventKind::SubOrchestrationCancelRequested { .. })
                && e.source_event_id == Some(child_sched_id)
        }),
        "expected SubOrchestrationCancelRequested breadcrumb in parent history: {parent_history:?}"
    );
    assert!(
        matches!(
            parent_history.last().map(|e| &e.kind),
            Some(EventKind::OrchestrationFailed { .. })
        ),
        "OrchestrationFailed must be the last event in parent history: {parent_history:?}"
    );
}

/// On a size-limit failure, a child whose completion arrived in the same failing turn
/// must not receive a cancel breadcrumb or `CancelInstance`, while a still-running sibling does.
#[tokio::test]
async fn limit_failure_does_not_cancel_child_resolved_in_same_turn() {
    let sqlite = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let spy = Arc::new(TargetedAckFailingProvider::observing(sqlite.clone()));
    let store: Arc<dyn Provider> = spy.clone();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Parent", |ctx: OrchestrationContext, _input: String| async move {
            let done_child = ctx.schedule_sub_orchestration_with_id("FastChild", "dx79-limit-fast", "");
            let slow_child = ctx.schedule_sub_orchestration_with_id("SlowChild", "dx79-limit-slow", "");
            let _ = done_child.await;
            ctx.set_custom_status("x".repeat(300 * 1024));
            slow_child.await
        })
        .register("FastChild", |ctx: OrchestrationContext, _input: String| async move {
            let _ = ctx.schedule_wait("finish").await;
            Ok("fast-done".to_string())
        })
        .register("SlowChild", |ctx: OrchestrationContext, _input: String| async move {
            let _ = ctx.schedule_wait("hold").await;
            Ok("slow-done".to_string())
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
        .start_orchestration("dx79-limit-sibling-parent", "Parent", "")
        .await
        .unwrap();

    assert!(
        wait_for_history(
            &store,
            "dx79-limit-fast",
            |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
            Duration::from_secs(5),
        )
        .await,
        "FastChild never subscribed"
    );
    assert!(
        wait_for_history(
            &store,
            "dx79-limit-slow",
            |h| h.iter().any(|e| matches!(e.kind, EventKind::ExternalSubscribed { .. })),
            Duration::from_secs(5),
        )
        .await,
        "SlowChild never subscribed"
    );

    // Let FastChild complete; its SubOrchCompleted triggers Parent's turn 2 which hits the size limit.
    client.raise_event("dx79-limit-fast", "finish", "now").await.unwrap();

    let parent_status = client
        .wait_for_orchestration("dx79-limit-sibling-parent", Duration::from_secs(5))
        .await
        .unwrap();
    let slow_status = client
        .wait_for_orchestration("dx79-limit-slow", Duration::from_secs(5))
        .await
        .unwrap();
    let parent_history = client
        .read_execution_history("dx79-limit-sibling-parent", 1)
        .await
        .unwrap();
    let cancelled_targets = spy.cancelled_instances();
    rt.shutdown(None).await;

    assert!(matches!(parent_status, OrchestrationStatus::Failed { .. }));
    assert!(
        matches!(
            slow_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { .. },
                    ..
                },
                ..
            }
        ),
        "SlowChild must be Cancelled, got {slow_status:?}"
    );

    assert!(
        cancelled_targets.iter().any(|id| id == "dx79-limit-slow"),
        "expected CancelInstance for SlowChild, got {cancelled_targets:?}"
    );
    assert!(
        !cancelled_targets.iter().any(|id| id == "dx79-limit-fast"),
        "FastChild resolved in the same turn and must not receive CancelInstance, got {cancelled_targets:?}"
    );

    let fast_sched_id = parent_history
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::SubOrchestrationScheduled { instance, .. } if instance == "dx79-limit-fast" => {
                Some(e.event_id())
            }
            _ => None,
        })
        .expect("expected SubOrchestrationScheduled for FastChild");
    let slow_sched_id = parent_history
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::SubOrchestrationScheduled { instance, .. } if instance == "dx79-limit-slow" => {
                Some(e.event_id())
            }
            _ => None,
        })
        .expect("expected SubOrchestrationScheduled for SlowChild");

    assert!(
        !parent_history.iter().any(|e| {
            matches!(e.kind, EventKind::SubOrchestrationCancelRequested { .. })
                && e.source_event_id == Some(fast_sched_id)
        }),
        "FastChild completed in the failing turn and must not get a cancel breadcrumb: {parent_history:?}"
    );
    assert!(
        parent_history.iter().any(|e| {
            matches!(e.kind, EventKind::SubOrchestrationCancelRequested { .. })
                && e.source_event_id == Some(slow_sched_id)
        }),
        "SlowChild must get a cancel breadcrumb: {parent_history:?}"
    );
}

/// Wrapper provider that permanently fails the primary `ack_orchestration_item`
/// for one specific `(instance, execution_id)` while letting the fallback
/// `OrchestrationFailed` commit succeed.
struct TargetedAckFailingProvider {
    inner: Arc<SqliteProvider>,
    target_instance: String,
    target_execution_id: u64,
    armed: AtomicBool,
    cancelled_instances: std::sync::Mutex<Vec<String>>,
}

impl TargetedAckFailingProvider {
    fn new(inner: Arc<SqliteProvider>, target_instance: &str, target_execution_id: u64) -> Self {
        Self {
            inner,
            target_instance: target_instance.to_string(),
            target_execution_id,
            armed: AtomicBool::new(true),
            cancelled_instances: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn observing(inner: Arc<SqliteProvider>) -> Self {
        Self {
            inner,
            target_instance: String::new(),
            target_execution_id: 0,
            armed: AtomicBool::new(false),
            cancelled_instances: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn cancelled_instances(&self) -> Vec<String> {
        self.cancelled_instances.lock().unwrap().clone()
    }
}

#[async_trait]
impl Provider for TargetedAckFailingProvider {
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
        let is_target = execution_id == self.target_execution_id
            && history_delta.iter().any(|e| e.instance_id == self.target_instance);
        let is_failure_commit = history_delta
            .iter()
            .any(|e| matches!(e.kind, EventKind::OrchestrationFailed { .. }));

        if is_target && !is_failure_commit && self.armed.swap(false, Ordering::SeqCst) {
            return Err(ProviderError::permanent(
                "ack_orchestration_item",
                "injected targeted primary ack failure",
            ));
        }

        for item in &orchestrator_items {
            if let WorkItem::CancelInstance { instance, .. } = item {
                self.cancelled_instances.lock().unwrap().push(instance.clone());
            }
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

    async fn enqueue_for_orchestrator(&self, item: WorkItem, delay: Option<Duration>) -> Result<(), ProviderError> {
        self.inner.enqueue_for_orchestrator(item, delay).await
    }

    async fn enqueue_for_worker(&self, item: WorkItem) -> Result<(), ProviderError> {
        self.inner.enqueue_for_worker(item).await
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

    fn as_management_capability(&self) -> Option<&dyn ProviderAdmin> {
        self.inner.as_management_capability()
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
}

/// Fix 3 first-turn fallback commit: when a child's very first ack fails permanently,
/// the fallback commit preserves `#1 OrchestrationStarted`, writes `#2 OrchestrationFailed`,
/// and sends `SubOrchFailed(Infrastructure)` to the parent.
#[tokio::test]
async fn fallback_commit_first_turn_preserves_start_and_replies_to_parent() {
    let sqlite = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let store: Arc<dyn Provider> = Arc::new(TargetedAckFailingProvider::new(
        sqlite.clone(),
        "dx79-fb-first-child",
        1,
    ));

    let orchestrations = OrchestrationRegistry::builder()
        .register("Parent", |ctx: OrchestrationContext, _input: String| async move {
            match ctx
                .select2(
                    ctx.schedule_sub_orchestration_with_id("Child", "dx79-fb-first-child", ""),
                    ctx.schedule_timer(Duration::from_secs(6)),
                )
                .await
            {
                Either2::First(Ok(val)) => Ok(format!("child-ok:{val}")),
                Either2::First(Err(err)) => Ok(format!("child-failed:{err}")),
                Either2::Second(()) => Ok("no-reply".to_string()),
            }
        })
        .register("Child", |_ctx: OrchestrationContext, _input: String| async move {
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

    client
        .start_orchestration("dx79-fb-first-parent", "Parent", "")
        .await
        .unwrap();

    let child_status = client
        .wait_for_orchestration("dx79-fb-first-child", Duration::from_secs(5))
        .await
        .unwrap();
    let parent_status = client
        .wait_for_orchestration("dx79-fb-first-parent", Duration::from_secs(10))
        .await
        .unwrap();
    let child_history = client.read_execution_history("dx79-fb-first-child", 1).await.unwrap();
    rt.shutdown(None).await;

    assert!(
        matches!(
            child_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Infrastructure { .. },
                ..
            }
        ),
        "expected Child to fail with Infrastructure error, got {child_status:?}"
    );
    assert_eq!(
        child_history.len(),
        2,
        "expected [OrchestrationStarted, OrchestrationFailed], got {child_history:?}"
    );
    assert!(
        matches!(child_history[0].kind, EventKind::OrchestrationStarted { .. }),
        "first event must be OrchestrationStarted: {child_history:?}"
    );
    assert!(
        matches!(
            child_history[1].kind,
            EventKind::OrchestrationFailed {
                details: ErrorDetails::Infrastructure { .. },
            }
        ),
        "second event must be OrchestrationFailed(Infrastructure): {child_history:?}"
    );
    assert!(
        matches!(
            parent_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Infrastructure { .. },
                ..
            }
        ),
        "expected Parent to receive Child's Infrastructure failure, got {parent_status:?}"
    );
}

/// Fix 3 continue-as-new successor first-turn fallback commit: when execution 2's
/// first ack fails permanently, the fallback commit writes `[OrchestrationStarted, OrchestrationFailed]`
/// under execution 2 and sends `SubOrchFailed(Infrastructure)` to the parent.
#[tokio::test]
async fn fallback_commit_continue_as_new_first_turn_preserves_start_and_replies_to_parent() {
    let sqlite = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let store: Arc<dyn Provider> = Arc::new(TargetedAckFailingProvider::new(sqlite.clone(), "dx79-fb-can-child", 2));

    let orchestrations = OrchestrationRegistry::builder()
        .register("Parent", |ctx: OrchestrationContext, _input: String| async move {
            match ctx
                .select2(
                    ctx.schedule_sub_orchestration_with_id("CanChild", "dx79-fb-can-child", "step1"),
                    ctx.schedule_timer(Duration::from_secs(6)),
                )
                .await
            {
                Either2::First(Ok(val)) => Ok(format!("child-ok:{val}")),
                Either2::First(Err(err)) => Ok(format!("child-failed:{err}")),
                Either2::Second(()) => Ok("no-reply".to_string()),
            }
        })
        .register("CanChild", |ctx: OrchestrationContext, input: String| async move {
            if input == "step1" {
                return ctx.continue_as_new("step2").await;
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

    client
        .start_orchestration("dx79-fb-can-parent", "Parent", "")
        .await
        .unwrap();

    let child_status = client
        .wait_for_orchestration("dx79-fb-can-child", Duration::from_secs(5))
        .await
        .unwrap();
    let parent_status = client
        .wait_for_orchestration("dx79-fb-can-parent", Duration::from_secs(10))
        .await
        .unwrap();
    let exec1_history = client.read_execution_history("dx79-fb-can-child", 1).await.unwrap();
    let exec2_history = client.read_execution_history("dx79-fb-can-child", 2).await.unwrap();
    rt.shutdown(None).await;

    assert!(
        matches!(
            exec1_history.last().map(|e| &e.kind),
            Some(EventKind::OrchestrationContinuedAsNew { .. })
        ),
        "execution 1 must remain cleanly ContinuedAsNew: {exec1_history:?}"
    );
    assert!(
        matches!(
            child_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Infrastructure { .. },
                ..
            }
        ),
        "expected CanChild execution 2 to fail with Infrastructure error, got {child_status:?}"
    );
    assert_eq!(
        exec2_history.len(),
        2,
        "expected execution 2 history [OrchestrationStarted, OrchestrationFailed], got {exec2_history:?}"
    );
    assert!(
        matches!(exec2_history[0].kind, EventKind::OrchestrationStarted { .. }),
        "execution 2 event #1 must be OrchestrationStarted: {exec2_history:?}"
    );
    assert!(
        matches!(
            exec2_history[1].kind,
            EventKind::OrchestrationFailed {
                details: ErrorDetails::Infrastructure { .. },
            }
        ),
        "execution 2 event #2 must be OrchestrationFailed(Infrastructure): {exec2_history:?}"
    );
    assert!(
        matches!(
            parent_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Infrastructure { .. },
                ..
            }
        ),
        "expected Parent to receive CanChild execution 2 Infrastructure failure, got {parent_status:?}"
    );
}
