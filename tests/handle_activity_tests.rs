// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

//! End-to-end integration tests for owned activity durable handles (Part p3c, rules H38-H42).

use async_trait::async_trait;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{
    DispatcherCapabilityFilter, ExecutionMetadata, InstanceFilter, OrchestrationItem, OwnedActivityCancel, Provider,
    ProviderAdmin, ProviderError, PruneOptions, ScheduledActivityIdentifier, SessionFetchConfig, TagFilter, WorkItem,
};
use duroxide::runtime::{self, RuntimeOptions, registry::ActivityRegistry};
use duroxide::{
    ActivityContext, AppErrorKind, Client, DurableHandle, DurableHandleError, ErrorDetails, Event, EventKind,
    INITIAL_EXECUTION_ID, NotDetachable, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus,
};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct JobReq {
    id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct JobResp {
    tag: Option<String>,
    session: Option<String>,
    orch_name: String,
    orch_version: String,
    exec_id: u64,
    id: u32,
}

/// Wrapper provider that lets tests toggle `supports_owned_activities()` dynamically
/// (to test H42 unsupported provider, mid-execution upgrade, and rollback with marked work).
struct CapabilityToggleProvider {
    inner: Arc<SqliteProvider>,
    supported: Arc<AtomicBool>,
    abandon_count: Arc<AtomicUsize>,
    fast_abandon: bool,
}

impl CapabilityToggleProvider {
    fn new(inner: Arc<SqliteProvider>, supported: Arc<AtomicBool>, fast_abandon: bool) -> Self {
        Self {
            inner,
            supported,
            abandon_count: Arc::new(AtomicUsize::new(0)),
            fast_abandon,
        }
    }
}

#[async_trait]
impl Provider for CapabilityToggleProvider {
    fn supports_owned_activities(&self) -> bool {
        self.supported.load(Ordering::SeqCst)
    }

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

    async fn ack_orchestration_item_with_owned_cancels(
        &self,
        lock_token: &str,
        execution_id: u64,
        history_delta: Vec<Event>,
        worker_items: Vec<WorkItem>,
        orchestrator_items: Vec<WorkItem>,
        metadata: ExecutionMetadata,
        cancelled_activities: Vec<ScheduledActivityIdentifier>,
        owned_activity_cancels: Vec<OwnedActivityCancel>,
    ) -> Result<(), ProviderError> {
        if !self.supports_owned_activities() && !owned_activity_cancels.is_empty() {
            return Err(ProviderError::permanent(
                "ack_orchestration_item_with_owned_cancels",
                "provider does not support owned activity cancellation",
            ));
        }
        self.inner
            .ack_orchestration_item_with_owned_cancels(
                lock_token,
                execution_id,
                history_delta,
                worker_items,
                orchestrator_items,
                metadata,
                cancelled_activities,
                owned_activity_cancels,
            )
            .await
    }

    async fn abandon_orchestration_item(
        &self,
        lock_token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        self.abandon_count.fetch_add(1, Ordering::SeqCst);
        let effective_delay = if self.fast_abandon {
            delay.map(|d| d.min(Duration::from_millis(20)))
        } else {
            delay
        };
        self.inner
            .abandon_orchestration_item(lock_token, effective_delay, ignore_attempt)
            .await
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

    async fn enqueue_for_orchestrator(&self, item: WorkItem, delay: Option<Duration>) -> Result<(), ProviderError> {
        self.inner.enqueue_for_orchestrator(item, delay).await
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

/// Rule H38: detach_handle works on plain, typed, session, and typed-session activities;
/// `.with_tag()` before detach preserves tag; `.map()` returns `NotDetachable::Mapped` and
/// starts nothing; late detach after pending await returns `AlreadyStarted`.
#[tokio::test]
async fn detach_pending_session_and_typed_activities() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let mapped_runs = Arc::new(AtomicUsize::new(0));
    let mapped_runs_c = mapped_runs.clone();

    let activities = ActivityRegistry::builder()
        .register("Plain", |ctx: ActivityContext, input: String| async move {
            Ok(format!(
                "{input}|tag={:?}|sess={:?}|orch={}@{}",
                ctx.tag(),
                ctx.session_id(),
                ctx.orchestration_name(),
                ctx.orchestration_version()
            ))
        })
        .register_typed("Typed", |ctx: ActivityContext, req: JobReq| async move {
            Ok(JobResp {
                tag: ctx.tag().map(str::to_string),
                session: ctx.session_id().map(str::to_string),
                orch_name: ctx.orchestration_name().to_string(),
                orch_version: ctx.orchestration_version().to_string(),
                exec_id: ctx.execution_id(),
                id: req.id,
            })
        })
        .register("MappedShouldNotRun", move |_ctx, _: String| {
            let runs = mapped_runs_c.clone();
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok("bad".to_string())
            }
        })
        .register("SlowOrdinary", |_ctx, _: String| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok("late".to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("ActH38", |ctx: OrchestrationContext, _| async move {
            // Refused user-mapped activity must start nothing.
            let mapped_err = ctx
                .schedule_activity("MappedShouldNotRun", "x")
                .map(|r| r.map(|s| s.len()))
                .detach_handle();
            assert_eq!(
                mapped_err,
                Err(DurableHandleError::NotDetachable(NotDetachable::Mapped))
            );

            // Late detach after pending await returns AlreadyStarted.
            let late_fut = ctx.schedule_activity("SlowOrdinary", "late");
            ctx.schedule_timer(Duration::from_millis(20)).await;
            let late_err = late_fut.detach_handle();
            assert_eq!(
                late_err,
                Err(DurableHandleError::NotDetachable(NotDetachable::AlreadyStarted))
            );

            // All 4 eligible activity schedule forms, including .with_tag before detach.
            let h_plain = ctx.schedule_activity("Plain", "p1").with_tag("gpu").detach_handle()?;
            let h_typed = ctx
                .schedule_activity_typed::<JobReq, JobResp>("Typed", &JobReq { id: 10 })
                .with_tag("gpu")
                .detach_handle()?;
            let h_sess = ctx
                .schedule_activity_on_session("Plain", "s1", "sess-A")
                .with_tag("gpu")
                .detach_handle()?;
            let h_sess_typed = ctx
                .schedule_activity_on_session_typed::<JobReq, JobResp>("Typed", &JobReq { id: 20 }, "sess-A")
                .with_tag("gpu")
                .detach_handle()?;

            assert!(h_plain.id().contains("::act::h"), "got {}", h_plain.id());
            assert!(h_plain.id().ends_with("_1_1"), "got {}", h_plain.id());
            assert!(h_typed.id().ends_with("_1_2"), "got {}", h_typed.id());
            assert!(h_sess.id().ends_with("_1_3"), "got {}", h_sess.id());
            assert!(h_sess_typed.id().ends_with("_1_4"), "got {}", h_sess_typed.id());

            let out_plain = ctx.wait_on(&h_plain).await?.take()?;
            let out_typed: JobResp = ctx.wait_on(&h_typed).await?.take_typed()?;
            let out_sess = ctx.wait_on(&h_sess).await?.take()?;
            let out_sess_typed: JobResp = ctx.wait_on(&h_sess_typed).await?.take_typed()?;

            assert_eq!(out_plain, "p1|tag=Some(\"gpu\")|sess=None|orch=ActH38@1.0.0");
            assert_eq!(
                out_typed,
                JobResp {
                    tag: Some("gpu".to_string()),
                    session: None,
                    orch_name: "ActH38".to_string(),
                    orch_version: "1.0.0".to_string(),
                    exec_id: 1,
                    id: 10,
                }
            );
            assert_eq!(out_sess, "s1|tag=Some(\"gpu\")|sess=Some(\"sess-A\")|orch=ActH38@1.0.0");
            assert_eq!(
                out_sess_typed,
                JobResp {
                    tag: Some("gpu".to_string()),
                    session: Some("sess-A".to_string()),
                    orch_name: "ActH38".to_string(),
                    orch_version: "1.0.0".to_string(),
                    exec_id: 1,
                    id: 20,
                }
            );

            Ok("h38-ok".to_string())
        })
        .build();

    let mut opts = fast_options();
    opts.worker_tag_filter = TagFilter::default_and(["gpu"]);
    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, opts).await;
    let client = Client::new(store.clone());

    client.start_orchestration("act-h38", "ActH38", "").await.unwrap();
    let st = client
        .wait_for_orchestration("act-h38", Duration::from_secs(10))
        .await
        .unwrap();
    rt.shutdown(None).await;

    assert_eq!(completed_output(st), "h38-ok");
    assert_eq!(mapped_runs.load(Ordering::SeqCst), 0);
}

/// Rule H39: rollover carries owned activity with its original key without cancelling or
/// reissuing; pruning E1 (single and bulk) keeps redelivery metadata intact, routes the reply
/// to E2, and lets E2 cancel by the original key.
#[tokio::test]
async fn prune_origin_then_redeliver_and_cancel() {
    #[derive(Serialize, Deserialize)]
    enum State {
        Start,
        WaitAfterPrune { act1: DurableHandle, act2: DurableHandle },
    }

    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let observed = Arc::new(Mutex::new(
        Vec::<(String, String, u64, Option<String>, Option<String>)>::new(),
    ));
    let observed_c = observed.clone();
    let runs = Arc::new(AtomicUsize::new(0));
    let runs_c = runs.clone();

    let activities = ActivityRegistry::builder()
        .register("Export", move |ctx: ActivityContext, input: String| {
            let observed = observed_c.clone();
            let runs = runs_c.clone();
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                observed.lock().unwrap().push((
                    ctx.orchestration_name().to_string(),
                    ctx.orchestration_version().to_string(),
                    ctx.execution_id(),
                    ctx.session_id().map(str::to_string),
                    ctx.tag().map(str::to_string),
                ));
                Ok(format!("exported:{input}"))
            }
        })
        .register("SlowHold", |_ctx: ActivityContext, _input: String| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok("never".to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("PruneOwner", |ctx: OrchestrationContext, raw: String| async move {
            let state: State = serde_json::from_str(&raw).unwrap();
            match state {
                State::Start => {
                    let act1 = ctx
                        .schedule_activity_on_session("Export", "job-1", "s9")
                        .with_tag("gpu")
                        .detach_handle()?;
                    let act2 = ctx.schedule_activity("SlowHold", "job-2").detach_handle()?;
                    ctx.continue_as_new(serde_json::to_string(&State::WaitAfterPrune { act1, act2 }).unwrap())
                        .await
                }
                State::WaitAfterPrune { act1, act2 } => {
                    // Wait for external trigger once E1 is pruned and redelivery is ready.
                    let _ = ctx.schedule_wait("go").await;
                    let r1 = ctx.wait_on(&act1).await?.take()?;
                    ctx.cancel_handle(&act2, "prune-cancel")?;
                    let r2 = ctx.wait_on(&act2).await?.take();
                    match r2 {
                        Err(DurableHandleError::Failed(ErrorDetails::Application {
                            kind: AppErrorKind::Cancelled { reason },
                            ..
                        })) => Ok(format!("{r1}|cancelled:{reason}")),
                        other => panic!("expected Cancelled failure for act2, got {other:?}"),
                    }
                }
            }
        })
        .build();

    // Start runtime with worker_concurrency = 0 first so E1 rolls over to E2 BEFORE any worker
    // runs Export or SlowHold, allowing us to prune E1 while both work rows sit in worker_queue!
    let mut orch_only = fast_options();
    orch_only.worker_concurrency = 0;
    let rt1 =
        runtime::Runtime::start_with_options(store.clone(), activities.clone(), orchestrations.clone(), orch_only)
            .await;
    let client = Client::new(store.clone());

    client
        .start_orchestration(
            "prune-owner",
            "PruneOwner",
            serde_json::to_string(&State::Start).unwrap(),
        )
        .await
        .unwrap();
    client
        .start_orchestration(
            "prune-owner-bulk",
            "PruneOwner",
            serde_json::to_string(&State::Start).unwrap(),
        )
        .await
        .unwrap();

    // Wait until E2 has started and parked on schedule_wait("go") for BOTH instances.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    for inst in ["prune-owner", "prune-owner-bulk"] {
        loop {
            let execs = store.list_executions(inst).await.unwrap();
            if execs.contains(&2) {
                let h2 = store.read_with_execution(inst, 2).await.unwrap();
                if h2
                    .iter()
                    .any(|e| matches!(e.kind, EventKind::ExternalSubscribed { ref name } if name == "go"))
                {
                    break;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for E2 of {inst}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // Verify E1 has NO ActivityCancelRequested breadcrumbs for owned activities.
    let h1 = store.read_with_execution("prune-owner", 1).await.unwrap();
    assert!(
        !h1.iter()
            .any(|e| matches!(e.kind, EventKind::ActivityCancelRequested { .. })),
        "owned activities must be excluded from rollover cancellation scan: {h1:?}"
    );

    // Prune E1 of `prune-owner` using single-instance `prune_executions`.
    let prune_res = store
        .prune_executions(
            "prune-owner",
            PruneOptions {
                keep_last: Some(1),
                completed_before: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(prune_res.executions_deleted, 1);
    assert!(store.read_with_execution("prune-owner", 1).await.unwrap().is_empty());

    // Prune E1 of `prune-owner-bulk` using `prune_executions_bulk` and assert deletion!
    let bulk = store
        .prune_executions_bulk(
            InstanceFilter::default(),
            PruneOptions {
                keep_last: Some(1),
                completed_before: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        bulk.executions_deleted, 1,
        "bulk prune must delete E1 of prune-owner-bulk"
    );
    assert!(
        store
            .read_with_execution("prune-owner-bulk", 1)
            .await
            .unwrap()
            .is_empty(),
        "prune-owner-bulk E1 history must be pruned"
    );

    rt1.shutdown(None).await;

    // Now start a full runtime with gpu tag + default workers so Export runs AFTER E1 was pruned.
    let mut full_opts = fast_options();
    full_opts.worker_tag_filter = TagFilter::default_and(["gpu"]);
    let rt2 = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, full_opts).await;

    // Wait for BOTH Export activities (one per instance) to finish while both E2s remain parked on "go".
    let deadline2 = tokio::time::Instant::now() + Duration::from_secs(5);
    while runs.load(Ordering::SeqCst) < 2 {
        assert!(
            tokio::time::Instant::now() < deadline2,
            "both Export activities never ran"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    client.raise_event("prune-owner", "go", "1").await.unwrap();
    client.raise_event("prune-owner-bulk", "go", "1").await.unwrap();

    let st = client
        .wait_for_orchestration("prune-owner", Duration::from_secs(10))
        .await
        .unwrap();
    let st_bulk = client
        .wait_for_orchestration("prune-owner-bulk", Duration::from_secs(10))
        .await
        .unwrap();
    rt2.shutdown(None).await;

    assert_eq!(completed_output(st), "exported:job-1|cancelled:prune-cancel");
    assert_eq!(completed_output(st_bulk), "exported:job-1|cancelled:prune-cancel");
    assert_eq!(
        runs.load(Ordering::SeqCst),
        2,
        "each instance's activity must run exactly once (no rollover reissue)"
    );
    let obs = observed.lock().unwrap();
    assert_eq!(obs.len(), 2);
    for entry in obs.iter() {
        assert_eq!(
            entry,
            &(
                "PruneOwner".to_string(),
                "1.0.0".to_string(),
                1u64,
                Some("s9".to_string()),
                Some("gpu".to_string()),
            )
        );
    }
}

/// Rule H40: completion vs cancellation race in both orders, same-turn detach+cancel,
/// same-turn cancel+release suppressing cancel reply, and owner-end cancelling running activities.
#[tokio::test]
async fn cancel_and_ack_choose_one_reply() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let same_turn_runs = Arc::new(AtomicUsize::new(0));
    let same_turn_runs_c = same_turn_runs.clone();

    let activities = ActivityRegistry::builder()
        .register("FastOk", |_ctx: ActivityContext, input: String| async move {
            Ok(format!("done:{input}"))
        })
        .register("NeverRun", move |_ctx: ActivityContext, _: String| {
            let runs = same_turn_runs_c.clone();
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok("bad".to_string())
            }
        })
        .register("BlockForever", |_ctx: ActivityContext, _: String| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok("late".to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        // Case A: worker finishes BEFORE cancel_handle runs (queued but unread success survives cancel).
        .register("CompletionWins", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("FastOk", "win").detach_handle()?;
            // Wait on external event raised only after worker has already committed ActivityCompleted.
            let _ = ctx.schedule_wait("after-worker").await;
            // Calling cancel_handle when the work row is already deleted must NOT replace success.
            ctx.cancel_handle(&h, "too-late")?;
            let out = ctx.wait_on(&h).await?.take()?;
            Ok(out)
        })
        // Case B: same-turn detach + cancel -> inserts then deletes in one tx, worker never fetches.
        .register("SameTurnCancel", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("NeverRun", "x").detach_handle()?;
            ctx.cancel_handle(&h, "same-turn")?;
            let res = ctx.wait_on(&h).await?.take();
            match res {
                Err(DurableHandleError::Failed(ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { reason },
                    ..
                })) => Ok(format!("cancelled:{reason}")),
                other => panic!("expected Cancelled, got {other:?}"),
            }
        })
        // Case C: same-turn detach + cancel + release -> suppresses cancel reply, worker never fetches.
        .register("SameTurnCancelRelease", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("NeverRun", "y").detach_handle()?;
            ctx.cancel_handle(&h, "suppressed")?;
            ctx.release_handle(&h)?;
            assert_eq!(ctx.wait_on(&h).await.err(), Some(DurableHandleError::Unknown));
            Ok("released".to_string())
        })
        // Case D: owner completes while owned activity still runs -> work row deleted silently.
        .register("OwnerEnds", |ctx: OrchestrationContext, _| async move {
            let _h = ctx.schedule_activity("BlockForever", "z").detach_handle()?;
            let _ = ctx.schedule_wait("finish-now").await;
            Ok("owner-done".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    // Case B: Same-turn detach + cancel.
    client
        .start_orchestration("h40-same-turn", "SameTurnCancel", "")
        .await
        .unwrap();
    let st_b = client
        .wait_for_orchestration("h40-same-turn", Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(completed_output(st_b), "cancelled:same-turn");

    // Case C: Same-turn cancel + release suppresses reply.
    client
        .start_orchestration("h40-cancel-rel", "SameTurnCancelRelease", "")
        .await
        .unwrap();
    let st_c = client
        .wait_for_orchestration("h40-cancel-rel", Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(completed_output(st_c), "released");
    assert_eq!(same_turn_runs.load(Ordering::SeqCst), 0);

    // Case A: Deterministic race — worker commits `ActivityCompleted` while owner holds its turn
    // lock executing `cancel_handle`. The cancel transaction sees 0 rows and enqueues nothing;
    // the queued, unread success settles the handle on the next turn (zero sleeps, H40).
    {
        struct RaceWorkerBeforeCancelProvider {
            inner: Arc<SqliteProvider>,
            raced: AtomicBool,
        }

        #[async_trait]
        impl Provider for RaceWorkerBeforeCancelProvider {
            fn supports_owned_activities(&self) -> bool {
                self.inner.supports_owned_activities()
            }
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
            async fn ack_orchestration_item_with_owned_cancels(
                &self,
                lock_token: &str,
                execution_id: u64,
                history_delta: Vec<Event>,
                worker_items: Vec<WorkItem>,
                orchestrator_items: Vec<WorkItem>,
                metadata: ExecutionMetadata,
                cancelled_activities: Vec<ScheduledActivityIdentifier>,
                owned_activity_cancels: Vec<OwnedActivityCancel>,
            ) -> Result<(), ProviderError> {
                // Right before committing the owner's `cancel_handle`, let a worker fetch and
                // commit `ActivityCompleted` first so the success is queued unread when cancel runs!
                if !owned_activity_cancels.is_empty() && self.raced.swap(false, Ordering::SeqCst) {
                    let (work, wtok, _) = self
                        .inner
                        .fetch_work_item(Duration::from_secs(5), Duration::ZERO, None, &TagFilter::Any)
                        .await?
                        .expect("queued owned activity for race");
                    let (inst, exec_id, act_id, handle) = match work {
                        WorkItem::ActivityExecute {
                            instance,
                            execution_id,
                            id,
                            owned: Some(meta),
                            ..
                        } => (instance, execution_id, id, meta.handle),
                        other => panic!("expected owned ActivityExecute, got {other:?}"),
                    };
                    self.inner
                        .ack_work_item(
                            &wtok,
                            Some(WorkItem::ActivityCompleted {
                                instance: inst,
                                execution_id: exec_id,
                                id: act_id,
                                result: "done:win".to_string(),
                                handle: Some(handle),
                            }),
                        )
                        .await?;
                }
                self.inner
                    .ack_orchestration_item_with_owned_cancels(
                        lock_token,
                        execution_id,
                        history_delta,
                        worker_items,
                        orchestrator_items,
                        metadata,
                        cancelled_activities,
                        owned_activity_cancels,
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
            async fn read(&self, instance: &str) -> Result<Vec<Event>, ProviderError> {
                self.inner.read(instance).await
            }
            async fn read_with_execution(
                &self,
                instance: &str,
                execution_id: u64,
            ) -> Result<Vec<Event>, ProviderError> {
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
            async fn renew_orchestration_item_lock(
                &self,
                token: &str,
                extend_for: Duration,
            ) -> Result<(), ProviderError> {
                self.inner.renew_orchestration_item_lock(token, extend_for).await
            }
            async fn enqueue_for_orchestrator(
                &self,
                item: WorkItem,
                delay: Option<Duration>,
            ) -> Result<(), ProviderError> {
                self.inner.enqueue_for_orchestrator(item, delay).await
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

        let race_inner = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
        let race_store = Arc::new(RaceWorkerBeforeCancelProvider {
            inner: race_inner.clone(),
            raced: AtomicBool::new(true),
        });
        let race_orchs = OrchestrationRegistry::builder()
            .register("CompletionWins", |ctx: OrchestrationContext, _| async move {
                let h = ctx.schedule_activity("FastOk", "win").detach_handle()?;
                let _ = ctx.schedule_wait("trigger-cancel").await;
                ctx.cancel_handle(&h, "too-late")?;
                let out = ctx.wait_on(&h).await?.take()?;
                Ok(out)
            })
            .build();
        let mut opts = fast_options();
        opts.worker_concurrency = 0; // Worker commit is driven deterministically inside the race hook.
        let race_rt = runtime::Runtime::start_with_options(
            race_store.clone(),
            ActivityRegistry::builder().build(),
            race_orchs,
            opts,
        )
        .await;
        let race_client = Client::new(race_store.clone());
        race_client
            .start_orchestration("h40-comp-wins", "CompletionWins", "")
            .await
            .unwrap();
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if race_inner.get_queue_depths().await.unwrap().worker_queue == 1 {
                break;
            }
            assert!(tokio::time::Instant::now() < dl, "timed out waiting for activity row");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        race_client
            .raise_event("h40-comp-wins", "trigger-cancel", "1")
            .await
            .unwrap();
        let st_a = race_client
            .wait_for_orchestration("h40-comp-wins", Duration::from_secs(5))
            .await
            .unwrap();
        race_rt.shutdown(None).await;
        assert_eq!(completed_output(st_a), "done:win");
        assert!(!race_store.raced.load(Ordering::SeqCst), "race hook must have fired");
        // Verify HandleCancelRequested WAS written (so cancel_handle ran against a Running record)
        // AND HandleSettled holds the winning completion (never replaced by Cancelled).
        let hist_a = race_inner.read("h40-comp-wins").await.unwrap();
        assert!(
            hist_a
                .iter()
                .any(|e| matches!(e.kind, EventKind::HandleCancelRequested { .. })),
            "cancel_handle must have committed against Running record before seeing completion"
        );
    }

    // Case D: Owner completes while owned activity runs -> deletes worker row.
    client
        .start_orchestration("h40-owner-ends", "OwnerEnds", "")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    client.raise_event("h40-owner-ends", "finish-now", "1").await.unwrap();
    let st_d = client
        .wait_for_orchestration("h40-owner-ends", Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(completed_output(st_d), "owner-done");

    rt.shutdown(None).await;

    // Verify no lingering worker_queue row for OwnerEnds.
    let depths = store.get_queue_depths().await.unwrap();
    assert_eq!(
        depths.worker_queue, 0,
        "owner-end must delete running owned activity row"
    );
}

/// Rule H41: expired lease rejects stale ack, redelivery preserves original key/handle and
/// succeeds once; activity poison sends a marked failure settled as handle data.
#[tokio::test]
async fn expired_lease_does_not_lose_or_duplicate_result() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));

    let orchestrations = OrchestrationRegistry::builder()
        .register("LeaseOwner", |ctx: OrchestrationContext, name: String| async move {
            let h = ctx.schedule_activity(name, "payload").detach_handle()?;
            let res = ctx.wait_on(&h).await?.take();
            match res {
                Ok(v) => Ok(format!("ok:{v}")),
                Err(DurableHandleError::Failed(ErrorDetails::Poison { .. })) => Ok("poison-as-data".to_string()),
                Err(e) => Err(format!("unexpected: {e}")),
            }
        })
        .build();

    // Part 1: Stale lease ack rejected, second worker redelivers and wins.
    let mut orch_only = fast_options();
    orch_only.worker_concurrency = 0;
    let rt1 = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(),
        orchestrations.clone(),
        orch_only,
    )
    .await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("h41-lease", "LeaseOwner", "DoWork")
        .await
        .unwrap();

    // Fetch with a short 80ms lease (Worker 1).
    let (item1, tok1, att1) = loop {
        if let Some(res) = store
            .fetch_work_item(Duration::from_millis(80), Duration::ZERO, None, &TagFilter::Any)
            .await
            .unwrap()
        {
            break res;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    };
    assert_eq!(att1, 1);
    let (inst, exec_id, act_id, handle_id) = match &item1 {
        WorkItem::ActivityExecute {
            instance,
            execution_id,
            id,
            owned: Some(meta),
            ..
        } => (instance.clone(), *execution_id, *id, meta.handle.clone()),
        other => panic!("expected owned ActivityExecute, got {other:?}"),
    };

    // Wait for Worker 1's lease to expire, then Worker 2 fetches redelivery.
    tokio::time::sleep(Duration::from_millis(130)).await;
    let (item2, tok2, att2) = store
        .fetch_work_item(Duration::from_secs(5), Duration::ZERO, None, &TagFilter::Any)
        .await
        .unwrap()
        .expect("redelivered item");
    assert_eq!(att2, 2);
    assert_eq!(
        item2, item1,
        "redelivery must keep exact original key and owned metadata"
    );

    // Stale Worker 1 attempts to ack -> MUST fail permanently and enqueue nothing!
    let stale_err = store
        .ack_work_item(
            &tok1,
            Some(WorkItem::ActivityCompleted {
                instance: inst.clone(),
                execution_id: exec_id,
                id: act_id,
                result: "stale-result".to_string(),
                handle: Some(handle_id.clone()),
            }),
        )
        .await;
    assert!(stale_err.is_err(), "stale worker ack must be rejected");

    // Worker 2 commits real result.
    store
        .ack_work_item(
            &tok2,
            Some(WorkItem::ActivityCompleted {
                instance: inst,
                execution_id: exec_id,
                id: act_id,
                result: "worker2-ok".to_string(),
                handle: Some(handle_id),
            }),
        )
        .await
        .unwrap();

    let st = client
        .wait_for_orchestration("h41-lease", Duration::from_secs(5))
        .await
        .unwrap();
    rt1.shutdown(None).await;
    assert_eq!(completed_output(st), "ok:worker2-ok");

    // Part 2: Poisoned owned activity sends marked ActivityFailed(Poison) settled as data.
    let mut poison_opts = fast_options();
    poison_opts.max_attempts = 2;
    poison_opts.unregistered_backoff = duroxide::runtime::UnregisteredBackoffConfig {
        base_delay: Duration::from_millis(10),
        max_delay: Duration::from_millis(20),
    };
    let rt2 = runtime::Runtime::start_with_options(
        store.clone(),
        ActivityRegistry::builder().build(), // "MissingAct" is unregistered -> poisons after 2 attempts
        orchestrations,
        poison_opts,
    )
    .await;

    client
        .start_orchestration("h41-poison", "LeaseOwner", "MissingAct")
        .await
        .unwrap();
    let st_poison = client
        .wait_for_orchestration("h41-poison", Duration::from_secs(10))
        .await
        .unwrap();
    rt2.shutdown(None).await;
    assert_eq!(completed_output(st_poison), "poison-as-data");

    // Part 3: Transient lock-renewal failure stops the first worker attempt and abandons for
    // redelivery WITHOUT deleting live owned work (rule H41).
    struct RenewFailOnceProvider {
        inner: Arc<SqliteProvider>,
        fail_renew: AtomicBool,
    }

    #[async_trait]
    impl Provider for RenewFailOnceProvider {
        fn supports_owned_activities(&self) -> bool {
            self.inner.supports_owned_activities()
        }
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
        async fn ack_orchestration_item_with_owned_cancels(
            &self,
            lock_token: &str,
            execution_id: u64,
            history_delta: Vec<Event>,
            worker_items: Vec<WorkItem>,
            orchestrator_items: Vec<WorkItem>,
            metadata: ExecutionMetadata,
            cancelled_activities: Vec<ScheduledActivityIdentifier>,
            owned_activity_cancels: Vec<OwnedActivityCancel>,
        ) -> Result<(), ProviderError> {
            self.inner
                .ack_orchestration_item_with_owned_cancels(
                    lock_token,
                    execution_id,
                    history_delta,
                    worker_items,
                    orchestrator_items,
                    metadata,
                    cancelled_activities,
                    owned_activity_cancels,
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
            if self.fail_renew.swap(false, Ordering::SeqCst) {
                return Err(ProviderError::permanent(
                    "renew_work_item_lock",
                    "injected renewal failure",
                ));
            }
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
        async fn enqueue_for_orchestrator(&self, item: WorkItem, delay: Option<Duration>) -> Result<(), ProviderError> {
            self.inner.enqueue_for_orchestrator(item, delay).await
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

    let renew_inner = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let renew_store = Arc::new(RenewFailOnceProvider {
        inner: renew_inner,
        fail_renew: AtomicBool::new(true),
    });
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_c = attempts.clone();
    let renew_acts = ActivityRegistry::builder()
        .register("SlowThenFast", move |ctx: ActivityContext, _: String| {
            let attempts = attempts_c.clone();
            async move {
                let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    // Wait for renewal failure cancellation signal.
                    let _ = tokio::time::timeout(Duration::from_secs(5), ctx.cancelled()).await;
                    return Err("attempt-1-cancelled".to_string());
                }
                Ok(format!("redelivered-ok-{n}"))
            }
        })
        .build();
    let renew_orchs = OrchestrationRegistry::builder()
        .register("RenewOwner", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("SlowThenFast", "1").detach_handle()?;
            let out = ctx.wait_on(&h).await?.take()?;
            Ok(out)
        })
        .build();
    let mut renew_opts = fast_options();
    renew_opts.worker_lock_timeout = Duration::from_secs(2);
    renew_opts.activity_cancellation_grace_period = Duration::from_millis(200);
    let rt3 = runtime::Runtime::start_with_options(renew_store.clone(), renew_acts, renew_orchs, renew_opts).await;
    let client3 = Client::new(renew_store.clone());
    client3
        .start_orchestration("h41-renew-fail", "RenewOwner", "")
        .await
        .unwrap();
    let st3 = client3
        .wait_for_orchestration("h41-renew-fail", Duration::from_secs(10))
        .await
        .unwrap();
    rt3.shutdown(None).await;
    assert_eq!(completed_output(st3), "redelivered-ok-2");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

/// Rules H22, H23, H40: every remaining owner-end path cancels running owned activities
/// (silently deleting their worker_queue rows):
/// - Failed (application error)
/// - Cancelled (client cancel_instance)
/// - Cap-exceeded ContinueAsNew (>256 records)
/// - Size-limit failure (fail_orchestration_for_limit, including after same-turn release)
/// - Fallback commit (permanent ack failure)
/// - Poison (fail_orchestration_as_poison on E1 and on E2 with carried owned activity)
#[tokio::test]
async fn owner_end_cancels_running_owned_activities_on_all_paths() {
    let wait_for_worker_rows = |store: Arc<SqliteProvider>, expected: usize| async move {
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if store.get_queue_depths().await.unwrap().worker_queue == expected {
                return;
            }
            assert!(
                tokio::time::Instant::now() < dl,
                "timed out waiting for worker_queue == {expected}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    };

    // 1. Failed + Cancelled + Cap-exceeded CAN + Size-limit failure (with same-turn release).
    {
        let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
        let orchs = OrchestrationRegistry::builder()
            .register("FailOwner", |ctx: OrchestrationContext, _| async move {
                let _h = ctx.schedule_activity("Hold", "1").detach_handle()?;
                let _ = ctx.schedule_wait("end").await;
                Err("owner-failed".to_string())
            })
            .register("CancelOwner", |ctx: OrchestrationContext, _| async move {
                let _h = ctx.schedule_activity("Hold", "1").detach_handle()?;
                let _ = ctx.schedule_wait("forever").await;
                Ok("never".to_string())
            })
            .register("CapOwner", |ctx: OrchestrationContext, _| async move {
                let _a = ctx.schedule_activity("Hold", "1").detach_handle()?;
                let _ = ctx.schedule_wait("overflow").await;
                for i in 0..256 {
                    let _ = ctx.schedule_activity("Hold", format!("x{i}")).detach_handle()?;
                }
                ctx.continue_as_new("next").await
            })
            .register("LimitOwner", |ctx: OrchestrationContext, _| async move {
                let h = ctx.schedule_activity("Hold", "1").detach_handle()?;
                let _ = ctx.schedule_wait("boom").await;
                // Release in the same turn before triggering custom-status limit failure (H15 + H23).
                ctx.release_handle(&h)?;
                ctx.set_custom_status("x".repeat(300 * 1024));
                Ok("never".to_string())
            })
            .build();

        let mut opts = fast_options();
        opts.worker_concurrency = 0; // Keep work rows in worker_queue so owner-end deletion is directly observable.
        let rt =
            runtime::Runtime::start_with_options(store.clone(), ActivityRegistry::builder().build(), orchs, opts).await;
        let client = Client::new(store.clone());

        // (a) Application failure
        client.start_orchestration("end-fail", "FailOwner", "").await.unwrap();
        wait_for_worker_rows(store.clone(), 1).await;
        client.raise_event("end-fail", "end", "1").await.unwrap();
        let st = client
            .wait_for_orchestration("end-fail", Duration::from_secs(5))
            .await
            .unwrap();
        assert!(matches!(st, OrchestrationStatus::Failed { .. }));
        assert_eq!(store.get_queue_depths().await.unwrap().worker_queue, 0);

        // (b) Client cancellation
        client
            .start_orchestration("end-cancel", "CancelOwner", "")
            .await
            .unwrap();
        wait_for_worker_rows(store.clone(), 1).await;
        client.cancel_instance("end-cancel", "user-stop").await.unwrap();
        let st = client
            .wait_for_orchestration("end-cancel", Duration::from_secs(5))
            .await
            .unwrap();
        assert!(matches!(st, OrchestrationStatus::Failed { .. }));
        assert_eq!(store.get_queue_depths().await.unwrap().worker_queue, 0);

        // (c) Carry cap failure (>256 records)
        client.start_orchestration("end-cap", "CapOwner", "").await.unwrap();
        wait_for_worker_rows(store.clone(), 1).await;
        client.raise_event("end-cap", "overflow", "1").await.unwrap();
        let st = client
            .wait_for_orchestration("end-cap", Duration::from_secs(5))
            .await
            .unwrap();
        assert!(matches!(st, OrchestrationStatus::Failed { .. }));
        assert_eq!(store.get_queue_depths().await.unwrap().worker_queue, 0);

        // (d) Size-limit failure after same-turn release (H15 + H23)
        client.start_orchestration("end-limit", "LimitOwner", "").await.unwrap();
        wait_for_worker_rows(store.clone(), 1).await;
        client.raise_event("end-limit", "boom", "1").await.unwrap();
        let st = client
            .wait_for_orchestration("end-limit", Duration::from_secs(5))
            .await
            .unwrap();
        assert!(matches!(st, OrchestrationStatus::Failed { .. }));
        assert_eq!(store.get_queue_depths().await.unwrap().worker_queue, 0);

        rt.shutdown(None).await;
    }

    // 2. Fallback commit after permanent ack error cancels running owned activity.
    {
        struct FallbackActProvider {
            inner: Arc<SqliteProvider>,
            fail_once: AtomicBool,
        }

        #[async_trait]
        impl Provider for FallbackActProvider {
            fn supports_owned_activities(&self) -> bool {
                self.inner.supports_owned_activities()
            }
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
            async fn ack_orchestration_item_with_owned_cancels(
                &self,
                lock_token: &str,
                execution_id: u64,
                history_delta: Vec<Event>,
                worker_items: Vec<WorkItem>,
                orchestrator_items: Vec<WorkItem>,
                metadata: ExecutionMetadata,
                cancelled_activities: Vec<ScheduledActivityIdentifier>,
                owned_activity_cancels: Vec<OwnedActivityCancel>,
            ) -> Result<(), ProviderError> {
                let is_second_turn = history_delta
                    .iter()
                    .any(|e| matches!(e.kind, EventKind::ExternalEvent { .. }))
                    && !history_delta
                        .iter()
                        .any(|e| matches!(e.kind, EventKind::OrchestrationFailed { .. }));
                if is_second_turn && self.fail_once.swap(false, Ordering::SeqCst) {
                    return Err(ProviderError::permanent(
                        "ack_orchestration_item_with_owned_cancels",
                        "injected permanent ack error",
                    ));
                }
                self.inner
                    .ack_orchestration_item_with_owned_cancels(
                        lock_token,
                        execution_id,
                        history_delta,
                        worker_items,
                        orchestrator_items,
                        metadata,
                        cancelled_activities,
                        owned_activity_cancels,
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
            async fn read(&self, instance: &str) -> Result<Vec<Event>, ProviderError> {
                self.inner.read(instance).await
            }
            async fn read_with_execution(
                &self,
                instance: &str,
                execution_id: u64,
            ) -> Result<Vec<Event>, ProviderError> {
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
            async fn renew_orchestration_item_lock(
                &self,
                token: &str,
                extend_for: Duration,
            ) -> Result<(), ProviderError> {
                self.inner.renew_orchestration_item_lock(token, extend_for).await
            }
            async fn enqueue_for_orchestrator(
                &self,
                item: WorkItem,
                delay: Option<Duration>,
            ) -> Result<(), ProviderError> {
                self.inner.enqueue_for_orchestrator(item, delay).await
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

        let inner = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
        let store = Arc::new(FallbackActProvider {
            inner: inner.clone(),
            fail_once: AtomicBool::new(true),
        });
        let orchs = OrchestrationRegistry::builder()
            .register("FallbackOwner", |ctx: OrchestrationContext, _| async move {
                let _h = ctx.schedule_activity("Hold", "1").detach_handle()?;
                let _ = ctx.schedule_wait("poke").await;
                let _ = ctx.schedule_wait("more").await;
                Ok("never".to_string())
            })
            .build();
        let mut opts = fast_options();
        opts.worker_concurrency = 0;
        let rt =
            runtime::Runtime::start_with_options(store.clone(), ActivityRegistry::builder().build(), orchs, opts).await;
        let client = Client::new(store.clone());
        client
            .start_orchestration("end-fallback", "FallbackOwner", "")
            .await
            .unwrap();
        wait_for_worker_rows(inner.clone(), 1).await;
        client.raise_event("end-fallback", "poke", "1").await.unwrap();
        let st = client
            .wait_for_orchestration("end-fallback", Duration::from_secs(5))
            .await
            .unwrap();
        rt.shutdown(None).await;
        assert!(matches!(st, OrchestrationStatus::Failed { .. }));
        assert_eq!(inner.get_queue_depths().await.unwrap().worker_queue, 0);
    }

    // 3. Poison on running E1 AND poison on E2 (carried owned activity) both delete the work row.
    {
        let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
        let orchs = OrchestrationRegistry::builder()
            .register("PoisonE1", |ctx: OrchestrationContext, _| async move {
                let _h = ctx.schedule_activity("Hold", "1").detach_handle()?;
                let _ = ctx.schedule_wait("never").await;
                Ok("x".to_string())
            })
            .register("PoisonE2", |ctx: OrchestrationContext, inp: String| async move {
                if inp == "e1" {
                    let _h = ctx.schedule_activity("Hold", "1").detach_handle()?;
                    ctx.continue_as_new("e2").await
                } else {
                    Ok("never".to_string())
                }
            })
            .build();

        // Phase 1: seed both instances (PoisonE1 parked in E1; PoisonE2 rolls over into E2).
        let mut opts = fast_options();
        opts.worker_concurrency = 0;
        let rt1 = runtime::Runtime::start_with_options(
            store.clone(),
            ActivityRegistry::builder().build(),
            orchs,
            opts.clone(),
        )
        .await;
        let client = Client::new(store.clone());
        client
            .start_orchestration("poison-act-e1", "PoisonE1", "")
            .await
            .unwrap();
        wait_for_worker_rows(store.clone(), 1).await;
        rt1.shutdown(None).await;

        // Start a runtime WITHOUT "PoisonE1" registered (max_attempts = 1) and wake it -> poisons E1!
        let mut poison_opts = fast_options();
        poison_opts.worker_concurrency = 0;
        poison_opts.max_attempts = 1;
        poison_opts.unregistered_backoff = duroxide::runtime::UnregisteredBackoffConfig {
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(20),
        };
        client.raise_event("poison-act-e1", "never", "1").await.unwrap();
        let rt_poison = runtime::Runtime::start_with_options(
            store.clone(),
            ActivityRegistry::builder().build(),
            OrchestrationRegistry::builder().build(),
            poison_opts.clone(),
        )
        .await;
        let st_p1 = client
            .wait_for_orchestration("poison-act-e1", Duration::from_secs(5))
            .await
            .unwrap();
        rt_poison.shutdown(None).await;
        assert!(matches!(st_p1, OrchestrationStatus::Failed { .. }));
        assert_eq!(
            store.get_queue_depths().await.unwrap().worker_queue,
            0,
            "poison on E1 must cancel running owned activity"
        );

        // Now test poison on E2 with carried owned activity (unregistered version on E2).
        let store2 = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
        let orchs2 = OrchestrationRegistry::builder()
            .register("PoisonE2", |ctx: OrchestrationContext, _| async move {
                let _h = ctx.schedule_activity("Hold", "1").detach_handle()?;
                ctx.continue_as_new_versioned("e2", "9.9.9").await
            })
            .build();
        let rt2 = runtime::Runtime::start_with_options(
            store2.clone(),
            ActivityRegistry::builder().build(),
            orchs2,
            poison_opts,
        )
        .await;
        let client2 = Client::new(store2.clone());
        client2
            .start_orchestration("poison-act-e2", "PoisonE2", "e1")
            .await
            .unwrap();
        let st_p2 = client2
            .wait_for_orchestration("poison-act-e2", Duration::from_secs(5))
            .await
            .unwrap();
        rt2.shutdown(None).await;
        assert!(matches!(st_p2, OrchestrationStatus::Failed { .. }));
        assert_eq!(
            store2.get_queue_depths().await.unwrap().worker_queue,
            0,
            "poison on E2 must cancel carried owned activity"
        );
    }
}

/// Rule H40: a lost commit response (transaction commits on storage, then caller receives a
/// transient error) neither loses nor duplicates the single activity outcome for either
/// `ack_orchestration_item_with_owned_cancels` (cancel) or `ack_work_item` (completion).
#[tokio::test]
async fn lost_commit_response_preserves_single_activity_outcome() {
    struct LostCommitResponseProvider {
        inner: Arc<SqliteProvider>,
        lose_orch_cancel_ack: AtomicBool,
        lose_work_ack: AtomicBool,
    }

    #[async_trait]
    impl Provider for LostCommitResponseProvider {
        fn supports_owned_activities(&self) -> bool {
            self.inner.supports_owned_activities()
        }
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
        async fn ack_orchestration_item_with_owned_cancels(
            &self,
            lock_token: &str,
            execution_id: u64,
            history_delta: Vec<Event>,
            worker_items: Vec<WorkItem>,
            orchestrator_items: Vec<WorkItem>,
            metadata: ExecutionMetadata,
            cancelled_activities: Vec<ScheduledActivityIdentifier>,
            owned_activity_cancels: Vec<OwnedActivityCancel>,
        ) -> Result<(), ProviderError> {
            let has_cancel = !owned_activity_cancels.is_empty();
            self.inner
                .ack_orchestration_item_with_owned_cancels(
                    lock_token,
                    execution_id,
                    history_delta,
                    worker_items,
                    orchestrator_items,
                    metadata,
                    cancelled_activities,
                    owned_activity_cancels,
                )
                .await?;
            if has_cancel && self.lose_orch_cancel_ack.swap(false, Ordering::SeqCst) {
                return Err(ProviderError::retryable(
                    "ack_orchestration_item_with_owned_cancels",
                    "simulated lost commit response after commit",
                ));
            }
            Ok(())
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
            self.inner.ack_work_item(token, completion).await?;
            if self.lose_work_ack.swap(false, Ordering::SeqCst) {
                return Err(ProviderError::retryable(
                    "ack_work_item",
                    "simulated lost commit response after commit",
                ));
            }
            Ok(())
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
        async fn enqueue_for_orchestrator(&self, item: WorkItem, delay: Option<Duration>) -> Result<(), ProviderError> {
            self.inner.enqueue_for_orchestrator(item, delay).await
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

    // Part A: Lost commit response on `ack_work_item` (worker commits completion, response is lost).
    let inner_a = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let store_a = Arc::new(LostCommitResponseProvider {
        inner: inner_a.clone(),
        lose_orch_cancel_ack: AtomicBool::new(false),
        lose_work_ack: AtomicBool::new(true),
    });
    let acts = ActivityRegistry::builder()
        .register("Echo", |_ctx: ActivityContext, inp: String| async move {
            Ok(format!("echo:{inp}"))
        })
        .build();
    let orchs = OrchestrationRegistry::builder()
        .register("WorkLost", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("Echo", "once").detach_handle()?;
            let out = ctx.wait_on(&h).await?.take()?;
            Ok(out)
        })
        .register("CancelLost", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("Echo", "never").detach_handle()?;
            ctx.cancel_handle(&h, "lost-resp")?;
            match ctx.wait_on(&h).await?.take() {
                Err(DurableHandleError::Failed(ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { reason },
                    ..
                })) => Ok(format!("cancelled:{reason}")),
                other => panic!("expected Cancelled, got {other:?}"),
            }
        })
        .build();

    let rt_a = runtime::Runtime::start_with_options(store_a.clone(), acts.clone(), orchs.clone(), fast_options()).await;
    let client_a = Client::new(store_a.clone());
    client_a
        .start_orchestration("lost-work-ack", "WorkLost", "")
        .await
        .unwrap();
    let st_a = client_a
        .wait_for_orchestration("lost-work-ack", Duration::from_secs(5))
        .await
        .unwrap();
    rt_a.shutdown(None).await;
    assert_eq!(completed_output(st_a), "echo:once");
    assert!(!store_a.lose_work_ack.load(Ordering::SeqCst));

    // Part B: Lost commit response on `ack_orchestration_item_with_owned_cancels`.
    let inner_b = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let store_b = Arc::new(LostCommitResponseProvider {
        inner: inner_b.clone(),
        lose_orch_cancel_ack: AtomicBool::new(true),
        lose_work_ack: AtomicBool::new(false),
    });
    let rt_b = runtime::Runtime::start_with_options(store_b.clone(), acts, orchs, fast_options()).await;
    let client_b = Client::new(store_b.clone());
    client_b
        .start_orchestration("lost-cancel-ack", "CancelLost", "")
        .await
        .unwrap();
    let st_b = client_b
        .wait_for_orchestration("lost-cancel-ack", Duration::from_secs(5))
        .await
        .unwrap();
    rt_b.shutdown(None).await;
    assert_eq!(completed_output(st_b), "cancelled:lost-resp");
    assert!(!store_b.lose_orch_cancel_ack.load(Ordering::SeqCst));
    let settled_count = inner_b
        .read("lost-cancel-ack")
        .await
        .unwrap()
        .iter()
        .filter(|e| matches!(e.kind, EventKind::HandleSettled { .. }))
        .count();
    assert_eq!(settled_count, 1, "exactly one HandleSettled event must be recorded");
}

/// Rule H42: unsupported provider or pre-0.4.0 execution returns Unsupported before any start,
/// while child handles still work; rollback to an incapable provider with marked activity
/// history refuses to run the execution.
#[tokio::test]
async fn unsupported_activity_provider_rejects_before_start() {
    let inner = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let supported = Arc::new(AtomicBool::new(false));
    let provider = Arc::new(CapabilityToggleProvider::new(inner.clone(), supported.clone(), true));
    let activity_runs = Arc::new(AtomicUsize::new(0));
    let activity_runs_c = activity_runs.clone();

    let activities = ActivityRegistry::builder()
        .register("NoStart", move |_ctx: ActivityContext, _: String| {
            let runs = activity_runs_c.clone();
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok("started".to_string())
            }
        })
        .register("Slow", |_ctx: ActivityContext, _: String| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok("slow".to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Child",
            |_ctx: OrchestrationContext, inp: String| async move { Ok(inp) },
        )
        .register("IncapableCheck", |ctx: OrchestrationContext, _| async move {
            let err = ctx.schedule_activity("NoStart", "1").detach_handle();
            assert_eq!(err, Err(DurableHandleError::Unsupported));
            // Child handle still works even when provider lacks owned-activity support.
            let h_child = ctx.schedule_sub_orchestration("Child", "ok-child").detach_handle()?;
            let out = ctx.wait_on(&h_child).await?.take()?;
            Ok(format!("unsupported-act|{out}"))
        })
        .register("RollbackOwner", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_activity("Slow", "1").detach_handle()?;
            let _ = ctx.schedule_wait("poke").await;
            ctx.cancel_handle(&h, "after-restore")?;
            match ctx.wait_on(&h).await?.take() {
                Err(DurableHandleError::Failed(ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { reason },
                    ..
                })) => Ok(format!("restored:{reason}")),
                other => panic!("expected Cancelled after restore, got {other:?}"),
            }
        })
        .build();

    // 1. Unsupported provider rejects activity detach before any start; child handle succeeds.
    let rt1 = runtime::Runtime::start_with_options(
        provider.clone(),
        activities.clone(),
        orchestrations.clone(),
        fast_options(),
    )
    .await;
    let client = Client::new(provider.clone());
    client
        .start_orchestration("h42-incapable", "IncapableCheck", "")
        .await
        .unwrap();
    let st1 = client
        .wait_for_orchestration("h42-incapable", Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(completed_output(st1), "unsupported-act|ok-child");
    assert_eq!(activity_runs.load(Ordering::SeqCst), 0);
    let hist1 = inner.read("h42-incapable").await.unwrap();
    assert!(
        !hist1
            .iter()
            .any(|e| matches!(e.kind, EventKind::ActivityScheduled { .. })),
        "rejected detach must not write ActivityScheduled"
    );
    rt1.shutdown(None).await;

    // 2. Pre-0.4.0 execution returns Unsupported even on a capable provider (and replay does not infer capability).
    supported.store(true, Ordering::SeqCst);
    let mut old_start = Event::with_event_id(
        1,
        "h42-old-exec",
        INITIAL_EXECUTION_ID,
        None,
        EventKind::OrchestrationStarted {
            name: "IncapableCheck".to_string(),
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
        "h42-old-exec".to_string(),
        INITIAL_EXECUTION_ID,
        vec![old_start],
    );
    let h = Arc::new(duroxide::runtime::FnOrchestration(
        |ctx: OrchestrationContext, _input: String| async move {
            let err = ctx.schedule_activity("NoStart", "1").detach_handle();
            assert_eq!(err, Err(DurableHandleError::Unsupported));
            Ok("old-unsupported".to_string())
        },
    ));
    let res = engine.execute_orchestration(
        h,
        String::new(),
        "IncapableCheck".to_string(),
        "1.0.0".to_string(),
        "w1",
    );
    assert!(
        matches!(res, duroxide::runtime::replay_engine::TurnResult::Completed(ref s) if s == "old-unsupported"),
        "got {res:?}"
    );
    assert!(
        !engine
            .history_delta()
            .iter()
            .any(|e| matches!(e.kind, EventKind::ActivityScheduled { .. }))
    );

    // 3. Rollback with marked activity outstanding (fetch-loop refusal site):
    // Execution started with capability, then provider loses capability -> dispatcher refuses
    // to run it with ignore_attempt=true so holding the refusal past max_attempts NEVER
    // poisons the instance. Once capability is restored, the instance completes cleanly!
    let mut orch_only = fast_options();
    orch_only.worker_concurrency = 0;
    orch_only.max_attempts = 2;
    let rt2 = runtime::Runtime::start_with_options(
        provider.clone(),
        activities.clone(),
        orchestrations.clone(),
        orch_only.clone(),
    )
    .await;
    client
        .start_orchestration("h42-rollback", "RollbackOwner", "")
        .await
        .unwrap();
    let dl = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let h = inner.read("h42-rollback").await.unwrap();
        if h.iter()
            .any(|e| matches!(e.kind, EventKind::ActivityScheduled { handle: Some(_), .. }))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < dl,
            "timed out waiting for marked activity"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    rt2.shutdown(None).await;

    // Flip provider capability off and enqueue an event for the execution.
    provider.abandon_count.store(0, Ordering::SeqCst);
    supported.store(false, Ordering::SeqCst);
    client.raise_event("h42-rollback", "poke", "1").await.unwrap();

    let rt3 = runtime::Runtime::start_with_options(provider.clone(), activities, orchestrations, orch_only).await;
    // Wait until the fetch-loop capability refusal has abandoned >= 4 times (> max_attempts = 2).
    let dl_rb = tokio::time::Instant::now() + Duration::from_secs(5);
    while provider.abandon_count.load(Ordering::SeqCst) < 4 {
        assert!(
            tokio::time::Instant::now() < dl_rb,
            "expected >= 4 capability refusals, got {}",
            provider.abandon_count.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    // The execution must NOT have progressed or been poisoned while capability was missing.
    let hist_rb = inner.read("h42-rollback").await.unwrap();
    assert!(
        !hist_rb.iter().any(|e| matches!(
            e.kind,
            EventKind::ExternalEvent { ref name, .. } if name == "poke"
        ) || matches!(e.kind, EventKind::OrchestrationFailed { .. })),
        "incapable provider must refuse without consuming poison budget: {hist_rb:?}"
    );
    assert_eq!(inner.get_queue_depths().await.unwrap().worker_queue, 1);

    // Restore capability after crossing max_attempts -> instance completes cleanly (not poisoned!).
    supported.store(true, Ordering::SeqCst);
    let st_rb = client
        .wait_for_orchestration("h42-rollback", Duration::from_secs(10))
        .await
        .unwrap();
    rt3.shutdown(None).await;
    assert_eq!(completed_output(st_rb), "restored:after-restore");

    // 4. Mid-execution capability upgrade (05-plan.md H42, "capability changes on replay"):
    // Start a 0.4.0 execution on an incapable provider -> detach_handle returns Unsupported ->
    // user code falls back to ordinary schedule_activity (writing ActivityScheduled { handle: None }).
    // Then upgrade the provider mid-execution (supported = true): replay MUST read the pinned
    // `owned_activities_unsupported: Some(true)` from OrchestrationStarted (zero Nondeterminism!),
    // complete the fallback, and after continue_as_new E2 records fresh capability (None) so
    // activity detach_handle() succeeds in E2!
    let inner_upg = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let sup_upg = Arc::new(AtomicBool::new(false));
    let prov_upg = Arc::new(CapabilityToggleProvider::new(inner_upg.clone(), sup_upg.clone(), false));
    let upg_acts = ActivityRegistry::builder()
        .register("Work", |_ctx: ActivityContext, inp: String| async move {
            Ok(format!("work:{inp}"))
        })
        .build();
    let upg_orchs = OrchestrationRegistry::builder()
        .register("UpgradeOwner", |ctx: OrchestrationContext, stage: String| async move {
            let res = match ctx.schedule_activity("Work", &stage).detach_handle() {
                Ok(h) => {
                    let v = ctx.wait_on(&h).await?.take()?;
                    format!("owned:{v}")
                }
                Err(DurableHandleError::Unsupported) => {
                    // Fallback to ordinary activity when pinned unsupported.
                    let _ = ctx.schedule_wait("proceed").await;
                    let v = ctx.schedule_activity("Work", &stage).await?;
                    format!("fallback:{v}")
                }
                Err(e) => return Err(e.to_string()),
            };
            if stage == "e1" {
                ctx.continue_as_new(format!("e2:{res}")).await
            } else {
                Ok(format!("{stage}|{res}"))
            }
        })
        .build();

    let rt_u1 =
        runtime::Runtime::start_with_options(prov_upg.clone(), upg_acts.clone(), upg_orchs.clone(), fast_options())
            .await;
    let client_u = Client::new(prov_upg.clone());
    client_u
        .start_orchestration("h42-mid-upgrade", "UpgradeOwner", "e1")
        .await
        .unwrap();
    // Wait until E1 commits OrchestrationStarted { owned_activities_unsupported: Some(true) } + ExternalSubscribed.
    let dl_u = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let h = inner_upg.read_with_execution("h42-mid-upgrade", 1).await.unwrap();
        if h.iter()
            .any(|e| matches!(e.kind, EventKind::ExternalSubscribed { ref name } if name == "proceed"))
        {
            assert!(
                matches!(
                    &h[0].kind,
                    EventKind::OrchestrationStarted {
                        owned_activities_unsupported: Some(true),
                        ..
                    }
                ),
                "E1 started on incapable provider must record owned_activities_unsupported: Some(true), got {:?}",
                h[0].kind
            );
            break;
        }
        assert!(tokio::time::Instant::now() < dl_u, "timed out waiting for E1 park");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    rt_u1.shutdown(None).await;

    // Upgrade provider mid-execution BEFORE waking E1!
    sup_upg.store(true, Ordering::SeqCst);
    client_u.raise_event("h42-mid-upgrade", "proceed", "1").await.unwrap();

    let rt_u2 = runtime::Runtime::start_with_options(prov_upg.clone(), upg_acts, upg_orchs, fast_options()).await;
    let st_u = client_u
        .wait_for_orchestration("h42-mid-upgrade", Duration::from_secs(10))
        .await
        .unwrap();
    rt_u2.shutdown(None).await;

    // E1 replayed pinned Unsupported (no Nondeterminism!) and rolled over; E2 recorded capable (None) and detached!
    assert_eq!(
        completed_output(st_u),
        "e2:fallback:work:e1|owned:work:e2:fallback:work:e1"
    );
    let h_e2 = inner_upg.read_with_execution("h42-mid-upgrade", 2).await.unwrap();
    assert!(
        matches!(
            &h_e2[0].kind,
            EventKind::OrchestrationStarted {
                owned_activities_unsupported: None,
                ..
            }
        ),
        "E2 started after provider upgrade must record owned_activities_unsupported: None, got {:?}",
        h_e2[0].kind
    );

    // 5. Lost capability BEFORE first owned activity detach (UnsupportedCapability refusal site):
    // E1 starts on a capable provider (owned_activities_unsupported: None) and parks BEFORE
    // detaching any activity. Provider then loses capability. Turn 2 attempts to detach an
    // activity -> runtime refuses and abandons with ignore_attempt=true so holding the refusal
    // past max_attempts NEVER poisons the instance. Once capability is restored, it completes!
    let inner_lost = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let sup_lost = Arc::new(AtomicBool::new(true));
    let prov_lost = Arc::new(CapabilityToggleProvider::new(
        inner_lost.clone(),
        sup_lost.clone(),
        true,
    ));
    let lost_acts = ActivityRegistry::builder()
        .register("LaterWork", |_ctx: ActivityContext, inp: String| async move {
            Ok(format!("later:{inp}"))
        })
        .build();
    let lost_orchs = OrchestrationRegistry::builder()
        .register("LostCapOwner", |ctx: OrchestrationContext, _| async move {
            let _ = ctx.schedule_wait("begin").await;
            let h = ctx.schedule_activity("LaterWork", "ok").detach_handle()?;
            let out = ctx.wait_on(&h).await?.take()?;
            Ok(out)
        })
        .build();

    let mut lost_opts = fast_options();
    lost_opts.max_attempts = 2;
    let rt_l1 = runtime::Runtime::start_with_options(
        prov_lost.clone(),
        lost_acts.clone(),
        lost_orchs.clone(),
        lost_opts.clone(),
    )
    .await;
    let client_l = Client::new(prov_lost.clone());
    client_l
        .start_orchestration("h42-lost-before-detach", "LostCapOwner", "")
        .await
        .unwrap();
    let dl_l = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let h = inner_lost.read("h42-lost-before-detach").await.unwrap();
        if h.iter()
            .any(|e| matches!(e.kind, EventKind::ExternalSubscribed { ref name } if name == "begin"))
        {
            assert!(matches!(
                &h[0].kind,
                EventKind::OrchestrationStarted {
                    owned_activities_unsupported: None,
                    ..
                }
            ));
            break;
        }
        assert!(tokio::time::Instant::now() < dl_l, "timed out waiting for E1 park");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    rt_l1.shutdown(None).await;

    // Provider loses capability, then "begin" arrives so Turn 2 tries to detach an owned activity.
    prov_lost.abandon_count.store(0, Ordering::SeqCst);
    sup_lost.store(false, Ordering::SeqCst);
    client_l
        .raise_event("h42-lost-before-detach", "begin", "1")
        .await
        .unwrap();

    let rt_l2 =
        runtime::Runtime::start_with_options(prov_lost.clone(), lost_acts.clone(), lost_orchs.clone(), lost_opts).await;
    // Wait until UnsupportedCapability has abandoned >= 4 times (> max_attempts = 2).
    let dl_l2 = tokio::time::Instant::now() + Duration::from_secs(5);
    while prov_lost.abandon_count.load(Ordering::SeqCst) < 4 {
        assert!(
            tokio::time::Instant::now() < dl_l2,
            "expected >= 4 UnsupportedCapability refusals, got {}",
            prov_lost.abandon_count.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let hist_lost = inner_lost.read("h42-lost-before-detach").await.unwrap();
    assert!(
        !hist_lost.iter().any(|e| matches!(
            e.kind,
            EventKind::ActivityScheduled { .. } | EventKind::OrchestrationFailed { .. }
        )),
        "lost-capability provider must refuse without writing ActivityScheduled or poisoning: {hist_lost:?}"
    );
    assert_eq!(inner_lost.get_queue_depths().await.unwrap().worker_queue, 0);

    // Restore capability after crossing max_attempts -> the abandoned turn retries and completes cleanly!
    sup_lost.store(true, Ordering::SeqCst);
    let st_l = client_l
        .wait_for_orchestration("h42-lost-before-detach", Duration::from_secs(10))
        .await
        .unwrap();
    rt_l2.shutdown(None).await;
    assert_eq!(completed_output(st_l), "later:ok");
}
