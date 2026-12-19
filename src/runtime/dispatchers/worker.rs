// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Worker (activity) dispatcher implementation for Runtime
//!
//! This module contains the worker dispatcher logic that:
//! - Spawns concurrent activity workers
//! - Fetches and executes activity work items
//! - Handles activity completion and failure atomically
//! - Supports cooperative activity cancellation
//!
//! # Architecture
//!
//! The worker dispatcher spawns N concurrent worker tasks, each of which:
//! 1. Fetches activity work items from the provider
//! 2. Checks if the orchestration is still running (cancellation support)
//! 3. Spawns an activity manager task for lock renewal and cancellation detection
//! 4. Executes the activity handler

// Worker dispatcher uses Mutex locks - poison indicates a panic and should propagate
#![allow(clippy::expect_used)]
#![allow(clippy::unwrap_used)]
#![allow(clippy::clone_on_ref_ptr)]
//! 5. Handles completion, failure, or cancellation outcomes
//!
//! # Cancellation Flow
//!
//! When an orchestration reaches a terminal state while an activity is running:
//! 1. The activity manager detects the terminal state during lock renewal
//! 2. It signals the activity's cancellation token
//! 3. The worker dispatcher waits up to the grace period for the activity to complete
//! 4. If the activity doesn't complete, it's aborted and the work item is dropped

use crate::providers::{OwnedActivityMetadata, ProviderError, WorkItem, instrumented::instrument_provider_operation};
use futures_util::FutureExt;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::{error, warn};

use super::super::task_safety::{TaskFailure, TaskRole, UserOperation, contain_user_panic, dispose_user_payload};
use super::super::{ActivityAdmission, Runtime, registry};

// ============================================================================
// Types
// ============================================================================

/// Tracks distinct active sessions across all worker slots in a single runtime.
///
/// A single `SessionTracker` instance is shared by every `worker_concurrency`
/// slot spawned from the same `Runtime`. It maps session_id → in-flight
/// activity count. The number of keys gives the distinct session count,
/// which is compared against `max_sessions_per_runtime`. When a session's
/// activity count reaches 0 the entry is removed, freeing a session slot.
struct SessionTracker {
    inner: std::sync::Mutex<std::collections::HashMap<String, usize>>,
}

impl SessionTracker {
    fn new() -> Self {
        Self {
            inner: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// Number of distinct sessions currently in flight.
    fn distinct_count(&self) -> usize {
        self.inner.lock().expect("SessionTracker lock poisoned").len()
    }

    /// Increment the in-flight activity count for `session_id`.
    /// Inserts a new entry if this is the first activity for the session.
    fn increment(&self, session_id: &str) {
        let mut map = self.inner.lock().expect("SessionTracker lock poisoned");
        *map.entry(session_id.to_string()).or_insert(0) += 1;
    }

    /// Decrement the count for `session_id`, removing the entry when it reaches 0.
    fn decrement(&self, session_id: &str) {
        let mut map = self.inner.lock().expect("SessionTracker lock poisoned");
        if let std::collections::hash_map::Entry::Occupied(mut entry) = map.entry(session_id.to_string()) {
            let count = entry.get_mut();
            *count -= 1;
            if *count == 0 {
                entry.remove();
            }
        }
    }
}

/// RAII guard that releases a session slot on drop.
///
/// Created via `SessionGuard::new()`. Increments the tracker's count for
/// the session on creation; decrements (and removes at zero) on drop.
struct SessionGuard {
    tracker: Arc<SessionTracker>,
    session_id: String,
}

impl SessionGuard {
    /// Create a guard that increments the tracker for `session_id`.
    fn new(tracker: &Arc<SessionTracker>, session_id: &str) -> Self {
        tracker.increment(session_id);
        Self {
            tracker: Arc::clone(tracker),
            session_id: session_id.to_string(),
        }
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.tracker.decrement(&self.session_id);
    }
}

/// Outcome of activity execution, used for metrics and ack handling.
#[derive(Debug, Clone, Copy)]
enum ActivityOutcome {
    /// Activity completed successfully
    Success,
    /// Activity failed with an application error
    AppError,
    /// Orchestration was cancelled, activity result dropped
    Cancelled,
    /// Admission deferred without executing the handler
    Deferred(Duration),
}

#[derive(Debug, PartialEq, Eq)]
enum ActivityInvocation {
    Completed(String),
    Deferred(Duration),
}

enum ActivityAckError {
    Failed(ProviderError),
    Uncertain(ProviderError),
}

/// Context for processing a single activity work item.
///
/// Groups together all the data needed to execute an activity,
/// reducing parameter count in helper functions.
struct ActivityWorkContext {
    /// The orchestration instance ID
    instance: String,
    /// The execution ID within the instance
    execution_id: u64,
    /// The activity's unique ID within the execution
    activity_id: u64,
    /// The activity handler name
    activity_name: String,
    /// Serialized input for the activity
    input: String,
    /// Lock token for the work item
    lock_token: String,
    /// Number of times this message has been fetched
    attempt_count: u32,
    /// Serialized work item (for poison message reporting)
    item_serialized: String,
    /// Worker ID for logging
    worker_id: String,
    /// Optional session ID for worker affinity routing
    session_id: Option<String>,
    /// Optional activity tag for worker specialization
    tag: Option<String>,
    /// Owned handle metadata when this activity was detached (rules H39-H41)
    owned: Option<OwnedActivityMetadata>,
    /// Monotonic timestamp when this work item's initial lease was acquired
    lease_acquired_at: tokio::time::Instant,
}

// ============================================================================
// Runtime Implementation
// ============================================================================

impl Runtime {
    /// Start the worker dispatcher with N concurrent workers for executing activities.
    ///
    /// Each worker runs in a loop, fetching and processing activity work items.
    /// Workers share the same activity registry and cancellation token.
    ///
    /// Returns one handle per spawned task (workers plus the session manager). The caller
    /// must track them all: there is no supervisor task, because aborting a supervisor
    /// would only detach its children.
    pub(in crate::runtime) fn start_work_dispatcher(
        self: Arc<Self>,
        activities: Arc<registry::ActivityRegistry>,
    ) -> Vec<JoinHandle<()>> {
        let concurrency = self.options.worker_concurrency;
        let cancel = self.cancel.clone();

        let mut worker_handles = Vec::with_capacity(concurrency + 1);
        let mut session_owner_ids: Vec<String> = Vec::new();

        // Tracks distinct active sessions across all worker slots in this
        // runtime. When distinct_count() reaches max_sessions_per_runtime,
        // ALL slots stop claiming new sessions by switching to non-session mode.
        let session_tracker = Arc::new(SessionTracker::new());

        // Derive per-slot identities:
        //   worker_id      – unique per slot, used for logging/tracing
        //   session_owner  – identity used for session lock claims
        //
        // With a stable worker_node_id all slots share the same session
        // owner so any idle slot can serve any owned session.
        // Without one, each slot gets an ephemeral identity.
        let stable_node_id = self.options.worker_node_id.clone();

        for worker_idx in 0..concurrency {
            let rt = Arc::clone(&self);
            let activities = Arc::clone(&activities);
            let cancel = cancel.clone();
            let session_tracker_clone = Arc::clone(&session_tracker);

            let suffix = stable_node_id.as_deref().unwrap_or(&self.runtime_id);
            let worker_id = format!("work-{worker_idx}-{suffix}");
            let session_owner = stable_node_id.clone().unwrap_or_else(|| worker_id.clone());

            // Collect unique session owner IDs for the session manager
            if !session_owner_ids.contains(&session_owner) {
                session_owner_ids.push(session_owner.clone());
            }

            let handle = self.clone().spawn_tracked(TaskRole::WorkerSlot, async move {
                let mut consecutive_retryable_errors: u32 = 0;

                loop {
                    if cancel.is_cancelled() {
                        break;
                    }

                    let min_interval = rt.options.dispatcher_min_poll_interval;
                    let start_time = std::time::Instant::now();

                    let work_found = match process_next_work_item(
                        &rt,
                        &activities,
                        &cancel,
                        &worker_id,
                        &session_owner,
                        &session_tracker_clone,
                    )
                    .await
                    {
                        Ok(found) => {
                            consecutive_retryable_errors = 0;
                            found
                        }
                        Err(e) => {
                            let backoff = if e.is_retryable() {
                                // Exponential backoff for retryable errors (database locks, etc.)
                                consecutive_retryable_errors += 1;
                                let backoff_ms = (100 * 2_u64.pow(consecutive_retryable_errors)).min(3000);
                                warn!(
                                    "Error fetching work item (retryable, attempt {}): {:?}, backing off {}ms",
                                    consecutive_retryable_errors, e, backoff_ms
                                );
                                Duration::from_millis(backoff_ms)
                            } else {
                                // Permanent errors - log and continue with normal polling
                                warn!("Error fetching work item (permanent): {:?}", e);
                                consecutive_retryable_errors = 0;
                                Duration::from_millis(100)
                            };

                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(backoff) => {}
                            }
                            continue;
                        }
                    };

                    // Enforce minimum polling interval to prevent hot loops
                    if !work_found && !enforce_min_poll_interval(start_time, min_interval, &cancel).await {
                        break;
                    }
                }
            });
            worker_handles.push(handle);
        }

        // Spawn a single session manager background task for heartbeat + cleanup
        let session_rt = Arc::clone(&self);
        let session_cancel = cancel.clone();
        let session_handle = self.clone().spawn_tracked(TaskRole::SessionManager, async move {
            run_session_manager(session_rt, session_cancel, session_owner_ids).await;
        });
        worker_handles.push(session_handle);

        worker_handles
    }
}

/// Process the next available work item from the queue.
///
/// Returns:
/// - `Ok(true)` if work was found and processed
/// - `Ok(false)` if no work was available
/// - `Err(e)` if fetch failed (caller handles backoff)
async fn process_next_work_item(
    rt: &Arc<Runtime>,
    activities: &Arc<registry::ActivityRegistry>,
    cancel: &CancellationToken,
    worker_id: &str,
    session_worker_id: &str,
    session_tracker: &Arc<SessionTracker>,
) -> Result<bool, crate::providers::ProviderError> {
    // Check session capacity: if at limit, only fetch non-session items
    let at_session_capacity = session_tracker.distinct_count() >= rt.options.max_sessions_per_runtime;

    let session_config = if at_session_capacity {
        None
    } else {
        Some(crate::providers::SessionFetchConfig {
            owner_id: session_worker_id.to_string(),
            lock_timeout: rt.options.session_lock_timeout,
        })
    };

    // Only the fetch is raced against cancellation. Once an item is locked, the
    // activity runs to completion so it can be acked.
    let fetch = rt.history_store.fetch_work_item(
        rt.options.worker_lock_timeout,
        rt.options.dispatcher_long_poll_timeout,
        session_config.as_ref(),
        &rt.options.worker_tag_filter,
    );

    let fetched = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Ok(false),
        result = fetch => result?,
    };

    // TLA+: docs/formal/activity-lock-renewal/ActivityLockRenewal.tla FetchWorkItem
    let (item, token, attempt_count) = match fetched {
        Some(result) => result,
        None => return Ok(false),
    };
    let lease_acquired_at = tokio::time::Instant::now();

    let item_serialized = serde_json::to_string(&item).unwrap_or_default();

    match item {
        WorkItem::ActivityExecute {
            instance,
            execution_id,
            id,
            name,
            input,
            session_id,
            tag,
            owned,
        } => {
            // If this is a session-bound item, acquire a session slot via a guard.
            // The guard releases the slot on drop (when activity processing completes).
            // Multiple activities on the same session share one slot.
            let _session_guard = if let Some(ref sid) = session_id {
                let guard = SessionGuard::new(session_tracker, sid);
                // Re-check capacity after acquiring. The pre-fetch check is a hint
                // to avoid unnecessary fetches, but two workers can race past it.
                // If we're now over capacity (another worker won the race for a
                // different session), abandon this item so it retries later.
                if session_tracker.distinct_count() > rt.options.max_sessions_per_runtime {
                    drop(guard);
                    tracing::debug!(
                        target: "duroxide::runtime",
                        session_id = %sid,
                        worker_id = %worker_id,
                        "Session capacity exceeded after fetch (race), abandoning work item"
                    );
                    let _ = rt
                        .history_store
                        .abandon_work_item(&token, Some(Duration::from_millis(100)), true)
                        .await;
                    return Ok(true);
                }
                Some(guard)
            } else {
                None
            };

            let ctx = ActivityWorkContext {
                instance,
                execution_id,
                activity_id: id,
                activity_name: name,
                input,
                lock_token: token,
                attempt_count,
                item_serialized,
                worker_id: worker_id.to_string(),
                session_id,
                tag,
                owned,
                lease_acquired_at,
            };

            // Cancellation is detected during lock renewal (lock stealing).
            if ctx.attempt_count > rt.options.max_attempts {
                // Handle poison messages
                handle_poison_message(rt, &ctx).await;
            } else {
                // Execute activity with cancellation support
                execute_activity(rt, activities, ctx).await;
            }
        }
        other => {
            error!(?other, "unexpected WorkItem in Worker dispatcher; state corruption");
            panic!("unexpected WorkItem in Worker dispatcher");
        }
    }

    Ok(true)
}

/// Enforce minimum polling interval to prevent hot loops.
///
/// Returns `false` if cancellation was signalled while waiting, meaning the caller
/// should stop polling.
async fn enforce_min_poll_interval(
    start_time: std::time::Instant,
    min_interval: Duration,
    cancel: &CancellationToken,
) -> bool {
    let elapsed = start_time.elapsed();
    if elapsed < min_interval {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return false,
            _ = tokio::time::sleep(min_interval - elapsed) => {}
        }
    } else {
        tokio::task::yield_now().await;
    }
    true
}

// ============================================================================
// Activity Processing
// ============================================================================

/// Handle a poison message (activity fetched too many times).
async fn handle_poison_message(rt: &Arc<Runtime>, ctx: &ActivityWorkContext) {
    warn!(
        instance = %ctx.instance,
        activity_name = %ctx.activity_name,
        activity_id = ctx.activity_id,
        attempt_count = ctx.attempt_count,
        max_attempts = rt.options.max_attempts,
        "Activity message exceeded max attempts, marking as poison"
    );

    let error = crate::ErrorDetails::Poison {
        attempt_count: ctx.attempt_count,
        max_attempts: rt.options.max_attempts,
        message_type: crate::PoisonMessageType::Activity {
            instance: ctx.instance.clone(),
            execution_id: ctx.execution_id,
            activity_name: ctx.activity_name.clone(),
            activity_id: ctx.activity_id,
        },
        message: ctx.item_serialized.clone(),
    };

    let _ = rt
        .history_store
        .ack_work_item(
            &ctx.lock_token,
            Some(WorkItem::ActivityFailed {
                instance: ctx.instance.clone(),
                execution_id: ctx.execution_id,
                id: ctx.activity_id,
                details: error,
                handle: ctx.owned.as_ref().map(|o| o.handle.clone()),
            }),
        )
        .await;

    rt.record_activity_poison();
}

// ============================================================================
// Activity Execution
// ============================================================================

/// Execute an activity with full cancellation support.
async fn execute_activity(rt: &Arc<Runtime>, activities: &Arc<registry::ActivityRegistry>, ctx: ActivityWorkContext) {
    // Distinct from the runtime shutdown signal: cancelling this token means
    // "the orchestration is terminal, discard the result", which is not what a
    // runtime shutdown implies.
    let cancellation_token = CancellationToken::new();

    let manager_handle = spawn_activity_manager(
        rt,
        Arc::clone(&rt.history_store),
        ctx.lock_token.clone(),
        rt.options.worker_lock_timeout,
        rt.options.worker_lock_renewal_buffer,
        rt.options.activity_cancellation_grace_period,
        ctx.lease_acquired_at,
        cancellation_token.clone(),
    );

    let activity_ctx = match build_activity_context(rt, &ctx, cancellation_token.clone()).await {
        Ok(activity_ctx) => activity_ctx,
        Err(error) => {
            warn!(
                instance = %ctx.instance,
                execution_id = ctx.execution_id,
                activity_id = ctx.activity_id,
                worker_id = %ctx.worker_id,
                %error,
                "worker: activity metadata read failed, abandoning work item"
            );
            abandon_after_activity_failure(rt, &ctx, Duration::from_millis(100), false).await;
            return;
        }
    };

    let start_time = std::time::Instant::now();

    let (ack_result, outcome) = match activities.resolve_handler(&ctx.activity_name) {
        Some((_version, handler)) => {
            run_activity_with_cancellation(
                rt,
                &ctx,
                handler,
                activity_ctx,
                cancellation_token,
                manager_handle,
                start_time,
            )
            .await
        }
        None => {
            abandon_unregistered_activity(rt, &ctx).await;
            // Early return after abandonment - no ack_result needed since we abandoned
            return;
        }
    };

    handle_activity_outcome(rt, &ctx, ack_result, outcome).await;
}

/// Build the ActivityContext with orchestration metadata.
// TLA+: docs/formal/activity-handles/ActivityDetach.tla Fetch
async fn build_activity_context(
    rt: &Arc<Runtime>,
    ctx: &ActivityWorkContext,
    cancellation_token: CancellationToken,
) -> Result<crate::ActivityContext, crate::providers::ProviderError> {
    let (orch_name, orch_version) = if let Some(ref owned) = ctx.owned {
        // Rule H39: owned activities carry their originating orchestration metadata in the
        // work item so redelivery after history pruning never reads origin history.
        (owned.orchestration_name.clone(), owned.orchestration_version.clone())
    } else {
        let metadata = if let Some(admin) = rt.history_store.as_management_capability() {
            match instrument_provider_operation(
                rt.metrics_provider(),
                "get_instance_info",
                admin.get_instance_info(&ctx.instance),
            )
            .await
            {
                Ok(info)
                    if info.current_execution_id == ctx.execution_id && info.orchestration_version != "unknown" =>
                {
                    Some((info.orchestration_name, info.orchestration_version))
                }
                Ok(_) => None,
                Err(error) => {
                    warn!(
                        instance = %ctx.instance,
                        execution_id = ctx.execution_id,
                        %error,
                        "Failed to read activity metadata; falling back to execution history"
                    );
                    None
                }
            }
        } else {
            None
        };
        match metadata {
            Some(metadata) => metadata,
            None => {
                let history = rt
                    .history_store
                    .read_with_execution(&ctx.instance, ctx.execution_id)
                    .await?;
                history
                    .iter()
                    .find_map(|event| match &event.kind {
                        crate::EventKind::OrchestrationStarted { name, version, .. } => {
                            Some((name.clone(), version.clone()))
                        }
                        _ => None,
                    })
                    .unwrap_or_else(|| {
                        warn!(
                            instance = %ctx.instance,
                            execution_id = ctx.execution_id,
                            "Orchestration metadata missing for activity"
                        );
                        ("unknown".to_string(), "unknown".to_string())
                    })
            }
        }
    };

    Ok(crate::ActivityContext::new_with_cancellation(
        ctx.instance.clone(),
        ctx.execution_id,
        orch_name,
        orch_version,
        ctx.activity_name.clone(),
        ctx.activity_id,
        ctx.worker_id.clone(),
        ctx.session_id.clone(),
        ctx.tag.clone(),
        cancellation_token,
        Arc::clone(&rt.history_store),
    ))
}

/// Run an activity with cancellation support using `tokio::select!`.
async fn run_activity_with_cancellation(
    rt: &Arc<Runtime>,
    ctx: &ActivityWorkContext,
    handler: Arc<dyn crate::runtime::ActivityHandler>,
    activity_ctx: crate::ActivityContext,
    cancellation_token: CancellationToken,
    _manager_handle: AbortOnDropHandle<()>,
    start_time: std::time::Instant,
) -> (Result<(), ActivityAckError>, ActivityOutcome) {
    let input = ctx.input.clone();
    let activity_id = ctx.activity_id;
    // Abort-on-drop so the invocation cannot outlive this task if the worker is
    // aborted mid-activity during shutdown.
    let mut activity_handle =
        AbortOnDropHandle::new(spawn_activity_invocation(rt, handler, activity_ctx, input, activity_id));

    tokio::select! {
        joined = &mut activity_handle => {
            // Keep the renewal guard until acknowledgement finishes, not just invocation.
            // Handle normal activity completion (success, error, or panic)
            match joined {
                Ok(Ok(ActivityInvocation::Completed(result))) => {
                    handle_activity_success(rt, ctx, result, start_time).await
                }
                Ok(Ok(ActivityInvocation::Deferred(delay))) => {
                    tracing::debug!(
                        instance = %ctx.instance,
                        activity_name = %ctx.activity_name,
                        activity_id = ctx.activity_id,
                        retry_after_ms = delay.as_millis(),
                        "Activity admission deferred"
                    );
                    let result = rt.history_store
                        .abandon_work_item(&ctx.lock_token, Some(delay), true)
                        .await;
                    (result.map_err(ActivityAckError::Failed), ActivityOutcome::Deferred(delay))
                }
                Ok(Err(error)) => handle_activity_error(rt, ctx, error, start_time).await,
                Err(join_error) => handle_activity_error(rt, ctx, join_error.to_string(), start_time).await,
            }
        }
        _ = cancellation_token.cancelled() => {
            // TLA+: docs/formal/activity-lock-renewal/ActivityLockRenewal.tla HandlerFinishOrAbortOnCancel
            // Handle cancellation: wait grace period, then drop result
            let grace = rt.options.activity_cancellation_grace_period;

            tracing::info!(
                target: "duroxide::runtime",
                instance = %ctx.instance,
                execution_id = %ctx.execution_id,
                activity_name = %ctx.activity_name,
                activity_id = %ctx.activity_id,
                worker_id = %ctx.worker_id,
                activity_tag = ?ctx.tag,
                grace_ms = %grace.as_millis(),
                "Activity cancellation signaled, waiting for grace period"
            );

            // Wait for activity to finish within grace period, or abort it
            let finished_in_time = tokio::time::timeout(grace, &mut activity_handle).await.is_ok();
            if !finished_in_time {
                tracing::debug!(
                    target: "duroxide::runtime",
                    instance_id = %ctx.instance,
                    activity_name = %ctx.activity_name,
                    activity_id = %ctx.activity_id,
                    "Activity did not finish within grace period; aborting"
                );
                activity_handle.abort();
                let _ = activity_handle.await;
            }

            let duration_seconds = start_time.elapsed().as_secs_f64();
            rt.record_activity_execution(&ctx.activity_name, "cancelled", duration_seconds, 0, ctx.tag.as_deref());

            abandon_cancelled_activity(rt, ctx).await;
            (Ok(()), ActivityOutcome::Cancelled)
        }
    }
}

enum ActivityInvocationOutcome {
    Returned(Result<ActivityInvocation, String>),
    Panicked(Option<String>),
}

struct ActivityUserValue<'a, T> {
    runtime: &'a Arc<Runtime>,
    value: Option<T>,
    identity: &'a UserOperation,
    stage: &'static str,
}

impl<T> Drop for ActivityUserValue<'_, T> {
    fn drop(&mut self) {
        // A second failing destructor must not abort an already-unwinding invocation.
        if let Some(value) = self.value.take()
            && let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(value)))
        {
            let failures = contain_user_panic(self.identity, self.stage, payload);
            self.runtime.record_faults(&failures);
        }
    }
}

fn spawn_activity_invocation(
    runtime: &Arc<Runtime>,
    handler: Arc<dyn crate::runtime::ActivityHandler>,
    context: crate::ActivityContext,
    input: String,
    activity_id: u64,
) -> JoinHandle<Result<ActivityInvocation, String>> {
    let invocation = runtime.clone().tracked_task(
        TaskRole::ActivityInvocation,
        invoke_activity(runtime.clone(), handler, context, input, activity_id),
    );
    runtime.task_tracker.spawn(async move {
        let outcome = invocation.await;
        // Let Tokio preserve its JoinError format after protected cleanup.
        // Only strings/unit may leave the guard, never an opaque panic payload.
        match outcome {
            ActivityInvocationOutcome::Returned(result) => result,
            ActivityInvocationOutcome::Panicked(Some(message)) => std::panic::resume_unwind(Box::new(message)),
            ActivityInvocationOutcome::Panicked(None) => std::panic::resume_unwind(Box::new(())),
        }
    })
}

async fn invoke_activity(
    runtime: Arc<Runtime>,
    handler: Arc<dyn crate::runtime::ActivityHandler>,
    context: crate::ActivityContext,
    input: String,
    activity_id: u64,
) -> ActivityInvocationOutcome {
    let identity = UserOperation {
        instance: context.instance_id().to_string(),
        execution_id: context.execution_id(),
        name: context.activity_name().to_string(),
        activity_id: Some(activity_id),
    };
    let mut failures = Vec::new();
    let guard = match catch_unwind(AssertUnwindSafe(|| handler.try_admit(&context, &input))) {
        Ok(Ok(ActivityAdmission::Admit(guard))) => guard,
        Ok(Ok(ActivityAdmission::Defer(delay))) if delay.is_zero() => {
            return ActivityInvocationOutcome::Returned(Err(
                "Activity admission deferral requires a positive retry delay".to_string(),
            ));
        }
        Ok(Ok(ActivityAdmission::Defer(delay))) => {
            return ActivityInvocationOutcome::Returned(Ok(ActivityInvocation::Deferred(
                delay.clamp(Duration::from_millis(1), ActivityAdmission::MAX_DEFER_DELAY),
            )));
        }
        Ok(Err(error)) => return ActivityInvocationOutcome::Returned(Err(error)),
        Err(payload) => {
            let outcome = activity_panic_outcome(payload, &identity, &mut failures);
            runtime.record_faults(&failures);
            return outcome;
        }
    };
    let _admission_guard = ActivityUserValue {
        runtime: &runtime,
        value: Some(guard),
        identity: &identity,
        stage: "activity-admission",
    };
    tracing::debug!(
        target: "duroxide::runtime",
        instance_id = %context.instance_id(),
        execution_id = context.execution_id(),
        activity_name = %context.activity_name(),
        activity_id,
        worker_id = %context.worker_id(),
        activity_tag = ?context.tag(),
        "Activity started"
    );
    let mut future = ActivityUserValue {
        runtime: &runtime,
        value: Some(handler.invoke(context, input)),
        identity: &identity,
        stage: "activity-invocation",
    };
    let result = AssertUnwindSafe(future.value.as_mut().expect("live activity future").as_mut())
        .catch_unwind()
        .await;
    let result = match result {
        Ok(result) => ActivityInvocationOutcome::Returned(result.map(ActivityInvocation::Completed)),
        Err(payload) => activity_panic_outcome(payload, &identity, &mut failures),
    };
    drop(future);
    runtime.record_faults(&failures);
    result
}

fn activity_panic_outcome(
    payload: Box<dyn Any + Send>,
    identity: &UserOperation,
    failures: &mut Vec<TaskFailure>,
) -> ActivityInvocationOutcome {
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_string()));
    // User panics remain durable application errors, not runtime failures.
    failures.extend(dispose_user_payload(identity, "activity-panic-payload", payload));
    ActivityInvocationOutcome::Panicked(message)
}

// ============================================================================
// Activity Completion Handlers
// ============================================================================

/// Maximum number of attempts when acking an activity completion.
const MAX_ACK_ATTEMPTS: u32 = 5;

/// Ack an activity completion, retrying transient provider failures with exponential backoff.
///
/// Activities have at-least-once semantics, so an ack failure is not a correctness
/// violation — but it is expensive: the caller abandons the work item, the activity is
/// redelivered, and the handler runs again. Retryable provider errors (database lock
/// contention, transient connection failures) usually clear within milliseconds, so
/// retrying here avoids most redundant re-executions. Unlike fetch retries, these
/// retries are bounded and retain the activity's lock renewal.
async fn ack_activity_completion_with_retry(
    rt: &Arc<Runtime>,
    ctx: &ActivityWorkContext,
    completion: WorkItem,
) -> Result<(), ActivityAckError> {
    // TLA+: docs/formal/activity-lock-renewal/ActivityLockRenewal.tla AckCompletionOk, AckCompletionCommitReplyLost, AckCompletionFailRetryable, AckCompletionFailPermanent
    let mut attempt = 1;
    loop {
        match rt
            .history_store
            .ack_work_item(&ctx.lock_token, Some(completion.clone()))
            .await
        {
            Ok(()) => return Ok(()),
            Err(e) if e.is_retryable() && attempt < MAX_ACK_ATTEMPTS => {
                let backoff_ms = 50 * 2_u64.pow(attempt);
                warn!(
                    instance = %ctx.instance,
                    execution_id = ctx.execution_id,
                    activity_id = ctx.activity_id,
                    worker_id = %ctx.worker_id,
                    attempt = attempt,
                    max_attempts = MAX_ACK_ATTEMPTS,
                    error = %e,
                    "worker: ack failed (retryable), backing off {}ms",
                    backoff_ms
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                attempt += 1;
            }
            // A missing token after a transient error can mean the earlier ack committed.
            // ProviderError cannot distinguish that from lock loss or other permanent errors.
            Err(e) if !e.is_retryable() && attempt > 1 => return Err(ActivityAckError::Uncertain(e)),
            Err(e) => return Err(ActivityAckError::Failed(e)),
        }
    }
}

/// Handle successful activity completion.
async fn handle_activity_success(
    rt: &Arc<Runtime>,
    ctx: &ActivityWorkContext,
    result: String,
    start_time: std::time::Instant,
) -> (Result<(), ActivityAckError>, ActivityOutcome) {
    let duration_ms = start_time.elapsed().as_millis() as u64;
    let duration_seconds = duration_ms as f64 / 1000.0;

    tracing::debug!(
        target: "duroxide::runtime",
        instance_id = %ctx.instance,
        execution_id = %ctx.execution_id,
        activity_name = %ctx.activity_name,
        activity_id = %ctx.activity_id,
        worker_id = %ctx.worker_id,
        activity_tag = ?ctx.tag,
        outcome = "success",
        duration_ms = %duration_ms,
        result_size = %result.len(),
        "Activity completed"
    );

    rt.record_activity_execution(&ctx.activity_name, "success", duration_seconds, 0, ctx.tag.as_deref());

    let ack_result = ack_activity_completion_with_retry(
        rt,
        ctx,
        WorkItem::ActivityCompleted {
            instance: ctx.instance.clone(),
            execution_id: ctx.execution_id,
            id: ctx.activity_id,
            result,
            handle: ctx.owned.as_ref().map(|o| o.handle.clone()),
        },
    )
    .await;

    (ack_result, ActivityOutcome::Success)
}

/// Handle activity application error.
async fn handle_activity_error(
    rt: &Arc<Runtime>,
    ctx: &ActivityWorkContext,
    error: String,
    start_time: std::time::Instant,
) -> (Result<(), ActivityAckError>, ActivityOutcome) {
    let duration_ms = start_time.elapsed().as_millis() as u64;
    let duration_seconds = duration_ms as f64 / 1000.0;

    tracing::warn!(
        target: "duroxide::runtime",
        instance_id = %ctx.instance,
        execution_id = %ctx.execution_id,
        activity_name = %ctx.activity_name,
        activity_id = %ctx.activity_id,
        worker_id = %ctx.worker_id,
        activity_tag = ?ctx.tag,
        outcome = "app_error",
        duration_ms = %duration_ms,
        error = %error,
        "Activity failed (application error)"
    );

    rt.record_activity_execution(&ctx.activity_name, "app_error", duration_seconds, 0, ctx.tag.as_deref());

    let ack_result = ack_activity_completion_with_retry(
        rt,
        ctx,
        WorkItem::ActivityFailed {
            instance: ctx.instance.clone(),
            execution_id: ctx.execution_id,
            id: ctx.activity_id,
            details: crate::ErrorDetails::Application {
                kind: crate::AppErrorKind::ActivityFailed,
                message: error,
                retryable: false,
            },
            handle: ctx.owned.as_ref().map(|o| o.handle.clone()),
        },
    )
    .await;

    (ack_result, ActivityOutcome::AppError)
}

/// Abandon unregistered activity with exponential backoff for rolling deployment support.
///
/// The poison message handling will eventually fail the activity if genuinely missing.
async fn abandon_unregistered_activity(rt: &Arc<Runtime>, ctx: &ActivityWorkContext) {
    let backoff = rt.options.unregistered_backoff.delay(ctx.attempt_count);
    let remaining_attempts = rt.options.attempts_until_poison(ctx.attempt_count);

    tracing::warn!(
        target: "duroxide::runtime",
        instance = %ctx.instance,
        execution_id = %ctx.execution_id,
        activity_name = %ctx.activity_name,
        activity_id = %ctx.activity_id,
        worker_id = %ctx.worker_id,
        activity_tag = ?ctx.tag,
        attempt_count = %ctx.attempt_count,
        max_attempts = %rt.options.max_attempts,
        remaining_attempts = %remaining_attempts,
        backoff_secs = %backoff.as_secs_f32(),
        "Activity not registered, abandoning with {:.1}s backoff (will poison in {} more attempts)",
        backoff.as_secs_f32(),
        remaining_attempts
    );

    // Abandon with delay - poison handling will eventually terminate if genuinely missing
    let _ = rt
        .history_store
        .abandon_work_item(&ctx.lock_token, Some(backoff), false)
        .await;
}

// ============================================================================
// Outcome Handling
// ============================================================================

/// Handle the final outcome of activity execution.
async fn handle_activity_outcome(
    rt: &Arc<Runtime>,
    ctx: &ActivityWorkContext,
    ack_result: Result<(), ActivityAckError>,
    outcome: ActivityOutcome,
) {
    match ack_result {
        Ok(()) => match outcome {
            ActivityOutcome::Success => rt.record_activity_success(),
            ActivityOutcome::AppError => rt.record_activity_app_error(),
            ActivityOutcome::Deferred(_) => {
                rt.record_activity_admission_deferral(&ctx.activity_name, ctx.tag.as_deref())
            }
            ActivityOutcome::Cancelled => {}
        },
        Err(ActivityAckError::Uncertain(e)) => {
            warn!(
                instance = %ctx.instance,
                execution_id = ctx.execution_id,
                activity_id = ctx.activity_id,
                worker_id = %ctx.worker_id,
                ack_outcome = "uncertain",
                error = %e,
                "worker: acknowledgement outcome uncertain after retry; an earlier attempt may have committed or the lock may have been lost"
            );
            rt.record_activity_ack_uncertain();
        }
        Err(ActivityAckError::Failed(e)) => {
            warn!(
                instance = %ctx.instance,
                execution_id = ctx.execution_id,
                activity_id = ctx.activity_id,
                worker_id = %ctx.worker_id,
                error = %e,
                outcome = ?outcome,
                "worker: activity acknowledgment or deferral failed, abandoning work item"
            );
            let (delay, ignore_attempt) = match outcome {
                ActivityOutcome::Deferred(delay) => (delay, true),
                _ => (Duration::from_millis(100), false),
            };
            if abandon_after_activity_failure(rt, ctx, delay, ignore_attempt).await
                && matches!(outcome, ActivityOutcome::Deferred(_))
            {
                rt.record_activity_admission_deferral(&ctx.activity_name, ctx.tag.as_deref());
            }
        }
    }
}

async fn abandon_after_activity_failure(
    rt: &Arc<Runtime>,
    ctx: &ActivityWorkContext,
    delay: Duration,
    ignore_attempt: bool,
) -> bool {
    // TLA+: docs/formal/activity-lock-renewal/ActivityLockRenewal.tla AbandonAfterAckFailure
    let result = rt
        .history_store
        .abandon_work_item(&ctx.lock_token, Some(delay), ignore_attempt)
        .await;
    if let Err(error) = &result {
        warn!(
            instance = %ctx.instance,
            activity_id = ctx.activity_id,
            %error,
            "Failed to abandon activity work item; waiting for lock expiry"
        );
    }
    rt.record_activity_infra_error();
    result.is_ok()
}

/// Abandon a cancelled activity's work item under its lock token instead of deleting it.
///
/// If the row was already removed (genuine cancellation via lock stealing) or
/// reassigned to another worker, the fenced abandon returns a permanent error and
/// does nothing. If the row still carries this worker's lock token (whether still
/// valid or expired and not yet claimed), abandoning releases it for redelivery
/// instead of deleting live work.
async fn abandon_cancelled_activity(rt: &Arc<Runtime>, ctx: &ActivityWorkContext) {
    // TLA+: docs/formal/activity-lock-renewal/ActivityLockRenewal.tla AbandonOnCancelOk, AbandonOnCancelCommitReplyLost, AbandonOnCancelPermanentErr, AbandonOnCancelRetryableErr
    match rt
        .history_store
        .abandon_work_item(&ctx.lock_token, Some(CANCELLED_ACTIVITY_ABANDON_DELAY), false)
        .await
    {
        Ok(()) => {
            tracing::info!(
                target: "duroxide::runtime",
                instance = %ctx.instance,
                execution_id = %ctx.execution_id,
                activity_name = %ctx.activity_name,
                activity_id = %ctx.activity_id,
                worker_id = %ctx.worker_id,
                "Cancelled activity work item still carried this lock token; abandoned for redelivery"
            );
        }
        Err(e) if !e.is_retryable() => {
            tracing::debug!(
                target: "duroxide::runtime",
                instance = %ctx.instance,
                execution_id = %ctx.execution_id,
                activity_name = %ctx.activity_name,
                activity_id = %ctx.activity_id,
                worker_id = %ctx.worker_id,
                error = %e,
                "Cancelled activity work item already removed or reassigned"
            );
        }
        Err(e) => {
            tracing::warn!(
                target: "duroxide::runtime",
                instance = %ctx.instance,
                execution_id = %ctx.execution_id,
                activity_name = %ctx.activity_name,
                activity_id = %ctx.activity_id,
                worker_id = %ctx.worker_id,
                error = %e,
                "Failed to abandon cancelled activity work item; waiting for lock expiry"
            );
            rt.record_activity_infra_error();
        }
    }
}

// ============================================================================
// Activity Manager (Lock Renewal + Cancellation Detection)
// ============================================================================

/// Initial backoff delay before retrying a retryable activity lock renewal failure.
const INITIAL_RENEWAL_RETRY_BACKOFF: Duration = Duration::from_millis(200);

/// Maximum backoff delay between retries of a retryable activity lock renewal failure.
const MAX_RENEWAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);

/// Visibility delay when abandoning a cancelled activity whose lock is still valid.
const CANCELLED_ACTIVITY_ABANDON_DELAY: Duration = Duration::from_millis(100);

/// Calculate the renewal interval based on lock timeout and buffer settings.
///
/// - If timeout >= 15s: renew at `(timeout - buffer)`, minimum 1s
/// - If timeout < 15s: renew at `0.5 * timeout`, minimum 1s
fn calculate_renewal_interval(lock_timeout: Duration, buffer: Duration) -> Duration {
    if lock_timeout >= Duration::from_secs(15) {
        let buffer = buffer.min(lock_timeout);
        lock_timeout
            .checked_sub(buffer)
            .unwrap_or(Duration::from_secs(1))
            .max(Duration::from_secs(1))
    } else {
        let half = (lock_timeout.as_secs_f64() * 0.5).ceil().max(1.0);
        Duration::from_secs_f64(half)
    }
}

/// Spawn a background task to manage an in-flight activity.
///
/// Handles: lock renewal, cancellation detection, and cancellation signaling.
#[allow(clippy::too_many_arguments)]
fn spawn_activity_manager(
    runtime: &Arc<Runtime>,
    store: Arc<dyn crate::providers::Provider>,
    token: String,
    lock_timeout: Duration,
    buffer: Duration,
    grace_period: Duration,
    lease_acquired_at: tokio::time::Instant,
    cancellation_token: CancellationToken,
) -> AbortOnDropHandle<()> {
    let renewal_interval = calculate_renewal_interval(lock_timeout, buffer);

    tracing::debug!(
        target: "duroxide::runtime::worker",
        lock_token = %token,
        lock_timeout_secs = %lock_timeout.as_secs(),
        renewal_interval_secs = %renewal_interval.as_secs(),
        grace_period_secs = %grace_period.as_secs(),
        "Spawning activity manager"
    );

    // Note: grace_period is passed but not used here - the grace period waiting
    // is handled by run_activity_with_cancellation() after this task signals cancellation.
    // This task's only jobs are: (1) renew locks, (2) detect terminal state and signal.
    let _ = grace_period;

    // Deliberately does not observe the runtime shutdown signal: the activity it is
    // renewing may still be running, and releasing the lock early would let another
    // node steal the work item and execute it twice. The owning worker stops this
    // task instead (this handle aborts on drop).
    AbortOnDropHandle::new(runtime.clone().spawn_tracked(TaskRole::ActivityManager, async move {
        // TLA+: docs/formal/activity-lock-renewal/ActivityLockRenewal.tla RenewStart, RenewCommitOk, RenewCommitReplyLost, RenewFailRetryable, RenewFailPermanent
        let mut lease_deadline = lease_acquired_at + lock_timeout;
        let mut next_renewal_at = lease_acquired_at + renewal_interval;
        let mut retry_delay = INITIAL_RENEWAL_RETRY_BACKOFF;

        loop {
            tokio::time::sleep_until(next_renewal_at).await;

            let attempt_started_at = tokio::time::Instant::now();
            match store.renew_work_item_lock(&token, lock_timeout).await {
                Ok(()) => {
                    // Lock renewed successfully - orchestration is still running.
                    // Anchor the new deadline conservatively to attempt_started_at.
                    lease_deadline = attempt_started_at + lock_timeout;
                    next_renewal_at = attempt_started_at + renewal_interval;
                    retry_delay = INITIAL_RENEWAL_RETRY_BACKOFF;
                    tracing::trace!(
                        target: "duroxide::runtime::worker",
                        lock_token = %token,
                        extend_secs = %lock_timeout.as_secs(),
                        "Work item lock renewed"
                    );
                }
                Err(e) if e.is_retryable() => {
                    let now = tokio::time::Instant::now();
                    if let Some(remaining) = lease_deadline.checked_duration_since(now)
                        && retry_delay < remaining
                    {
                        tracing::warn!(
                            target: "duroxide::runtime::worker",
                            lock_token = %token,
                            retry_in_ms = %retry_delay.as_millis(),
                            remaining_lease_ms = %remaining.as_millis(),
                            error = %e,
                            "Work item lock renewal failed (retryable), retrying before lease expiry"
                        );
                        next_renewal_at = now + retry_delay;
                        retry_delay = (retry_delay * 2).min(MAX_RENEWAL_RETRY_BACKOFF);
                        continue;
                    }
                    tracing::info!(
                        target: "duroxide::runtime::worker",
                        lock_token = %token,
                        error = %e,
                        "Work item lock renewal failed (retryable) with no safe retry window before lease expiry, signaling activity cancellation"
                    );
                    cancellation_token.cancel();
                    break;
                }
                Err(e) => {
                    // Permanent error - activity was cancelled (lock stolen) or lock expired
                    tracing::info!(
                        target: "duroxide::runtime::worker",
                        lock_token = %token,
                        error = %e,
                        "Lock renewal failed, signaling activity cancellation (lock was stolen or expired)"
                    );
                    cancellation_token.cancel();
                    break;
                }
            }
        }

        tracing::debug!(
            target: "duroxide::runtime::worker",
            lock_token = %token,
            "Activity manager stopped"
        );
    }))
}

// ============================================================================
// Session Manager (Lock Renewal + Cleanup)
// ============================================================================

/// Background task that periodically:
/// 1. Renews session locks for all non-idle sessions owned by this runtime's workers
/// 2. Cleans up orphaned session rows (expired locks, no pending work items)
async fn run_session_manager(rt: Arc<Runtime>, cancel: CancellationToken, worker_ids: Vec<String>) {
    let renewal_interval =
        calculate_renewal_interval(rt.options.session_lock_timeout, rt.options.session_lock_renewal_buffer);
    let cleanup_interval = rt.options.session_cleanup_interval;

    let mut renewal_ticker = tokio::time::interval(renewal_interval);
    renewal_ticker.tick().await; // Skip immediate first tick

    let mut cleanup_ticker = tokio::time::interval(cleanup_interval);
    cleanup_ticker.tick().await; // Skip immediate first tick

    // Pre-compute the &str slice for the batched provider call
    let owner_refs: Vec<&str> = worker_ids.iter().map(|s| s.as_str()).collect();

    tracing::debug!(
        target: "duroxide::runtime::worker",
        renewal_interval_secs = %renewal_interval.as_secs(),
        cleanup_interval_secs = %cleanup_interval.as_secs(),
        worker_count = %worker_ids.len(),
        "Session manager started"
    );

    loop {
        tokio::select! {
            biased;
            // Cancellation is observed directly rather than via a polling ticker, so
            // shutdown is prompt even when renewal/cleanup intervals are minutes long.
            _ = cancel.cancelled() => break,
            _ = renewal_ticker.tick() => {
                // Single batched call for all worker IDs
                match rt.history_store.renew_session_lock(
                    &owner_refs,
                    rt.options.session_lock_timeout,
                    rt.options.session_idle_timeout,
                ).await {
                    Ok(count) => {
                        if count > 0 {
                            tracing::trace!(
                                target: "duroxide::runtime::worker",
                                sessions_renewed = %count,
                                "Session locks renewed"
                            );
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            target: "duroxide::runtime::worker",
                            error = %e,
                            "Session lock renewal failed"
                        );
                    }
                }
            }
            _ = cleanup_ticker.tick() => {
                match rt.history_store.cleanup_orphaned_sessions(
                    rt.options.session_idle_timeout,
                ).await {
                    Ok(count) => {
                        if count > 0 {
                            tracing::debug!(
                                target: "duroxide::runtime::worker",
                                sessions_cleaned = %count,
                                "Orphaned sessions cleaned up"
                            );
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            target: "duroxide::runtime::worker",
                            error = %e,
                            "Session cleanup failed"
                        );
                    }
                }
            }
        }
    }

    tracing::debug!(
        target: "duroxide::runtime::worker",
        "Session manager stopped"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attempts_until_poison_counts_the_poisoning_fetch() {
        let options = crate::runtime::RuntimeOptions {
            max_attempts: 10,
            ..Default::default()
        };
        assert_eq!(options.attempts_until_poison(1), 10);
        assert_eq!(options.attempts_until_poison(10), 1, "the next fetch poisons");
        let widest = crate::runtime::RuntimeOptions {
            max_attempts: u32::MAX,
            ..Default::default()
        };
        assert_eq!(widest.attempts_until_poison(u32::MAX), 1, "no overflow at the limit");
    }

    #[test]
    fn tracker_starts_empty() {
        let tracker = SessionTracker::new();
        assert_eq!(tracker.distinct_count(), 0);
    }

    #[test]
    fn guard_increments_and_decrements() {
        let tracker = Arc::new(SessionTracker::new());
        {
            let _g = SessionGuard::new(&tracker, "s1");
            assert_eq!(tracker.distinct_count(), 1);
        }
        // Guard dropped — session removed
        assert_eq!(tracker.distinct_count(), 0);
    }

    #[test]
    fn same_session_counts_as_one() {
        let tracker = Arc::new(SessionTracker::new());
        let _g1 = SessionGuard::new(&tracker, "s1");
        let _g2 = SessionGuard::new(&tracker, "s1");
        // Two activities, but same session → 1 distinct
        assert_eq!(tracker.distinct_count(), 1);
    }

    #[test]
    fn different_sessions_counted_separately() {
        let tracker = Arc::new(SessionTracker::new());
        let _g1 = SessionGuard::new(&tracker, "s1");
        let _g2 = SessionGuard::new(&tracker, "s2");
        assert_eq!(tracker.distinct_count(), 2);
    }

    #[test]
    fn drop_one_of_two_same_session_keeps_session() {
        let tracker = Arc::new(SessionTracker::new());
        let _g1 = SessionGuard::new(&tracker, "s1");
        {
            let _g2 = SessionGuard::new(&tracker, "s1");
            assert_eq!(tracker.distinct_count(), 1);
        }
        // g2 dropped, but g1 still alive → session still present
        assert_eq!(tracker.distinct_count(), 1);
    }

    #[test]
    fn drop_all_removes_session() {
        let tracker = Arc::new(SessionTracker::new());
        {
            let _g1 = SessionGuard::new(&tracker, "s1");
            let _g2 = SessionGuard::new(&tracker, "s1");
            let _g3 = SessionGuard::new(&tracker, "s2");
            assert_eq!(tracker.distinct_count(), 2);
        }
        // All dropped
        assert_eq!(tracker.distinct_count(), 0);
    }

    #[test]
    fn mixed_acquire_release_sequence() {
        let tracker = Arc::new(SessionTracker::new());
        let g1 = SessionGuard::new(&tracker, "a");
        let g2 = SessionGuard::new(&tracker, "b");
        let g3 = SessionGuard::new(&tracker, "a");
        assert_eq!(tracker.distinct_count(), 2); // a, b

        drop(g1);
        assert_eq!(tracker.distinct_count(), 2); // a(1), b(1) — a still has g3

        drop(g3);
        assert_eq!(tracker.distinct_count(), 1); // b only

        drop(g2);
        assert_eq!(tracker.distinct_count(), 0);
    }

    #[cfg(all(feature = "sqlite", feature = "test-hooks"))]
    mod panic_compatibility {
        use super::*;
        use crate::providers::{Provider, sqlite::SqliteProvider};
        use crate::runtime::{ActivityHandler, FnActivity, ObservabilityConfig, RuntimeOptions, ShutdownOutcome};
        use crate::{ActivityContext, OrchestrationRegistry};
        use std::any::Any;
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        };
        use std::task::{Context, Poll};

        type PanicPayload = Box<dyn Any + Send>;
        type PanicFactory = fn() -> PanicPayload;
        const LIMIT: Duration = Duration::from_secs(5);

        async fn bounded<T>(future: impl Future<Output = T>) -> T {
            tokio::time::timeout(LIMIT, future)
                .await
                .expect("prototype fixture made progress")
        }

        async fn runtime() -> Arc<Runtime> {
            let provider: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
            let runtime = Runtime::prepare(
                provider,
                registry::ActivityRegistry::builder().build(),
                OrchestrationRegistry::builder().build(),
                RuntimeOptions {
                    orchestration_concurrency: 1,
                    worker_concurrency: 1,
                    dispatcher_long_poll_timeout: Duration::from_millis(50),
                    dispatcher_min_poll_interval: Duration::from_millis(5),
                    observability: ObservabilityConfig {
                        log_level: "off".to_string(),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
            runtime.clone().start_execution().await.unwrap();
            runtime
        }

        fn context(runtime: &Runtime) -> ActivityContext {
            ActivityContext::new_with_cancellation(
                "prototype".into(),
                1,
                "flow".into(),
                "1.0.0".into(),
                "work".into(),
                1,
                "worker".into(),
                None,
                None,
                CancellationToken::new(),
                runtime.history_store.clone(),
            )
        }

        fn panic_handler(factory: impl Fn() -> PanicPayload + Send + Sync + 'static) -> Arc<dyn ActivityHandler> {
            Arc::new(FnActivity(move |_: ActivityContext, _: String| {
                let payload = factory();
                async move {
                    std::panic::resume_unwind(payload);
                    #[allow(unreachable_code)]
                    Ok::<String, String>(String::new())
                }
            }))
        }

        fn message_without_task_id(error: &tokio::task::JoinError) -> String {
            let message = error.to_string();
            message
                .strip_prefix(&format!("task {} ", error.id()))
                .expect("actual Tokio task identity is present")
                .to_owned()
        }

        #[tokio::test(flavor = "current_thread")]
        async fn activity_panics_match_real_tokio_errors_without_poisoning_runtime() {
            let runtime = runtime().await;
            let cases: [(&str, PanicFactory); 7] = [
                ("borrowed", || Box::new("borrowed panic")),
                ("owned", || Box::new(String::from("owned panic"))),
                ("empty borrowed", || Box::new("")),
                ("empty owned", || Box::new(String::new())),
                ("escaping", || Box::new(String::from("task 123 \"quoted\"\\\n\r\t\0"))),
                ("unicode", || Box::new(String::from("\u{2603} \u{1f680}"))),
                ("non-string", || Box::new(42_u32)),
            ];
            for (name, factory) in cases {
                let reference = bounded(tokio::spawn(async move {
                    std::panic::resume_unwind(factory());
                }))
                .await
                .unwrap_err();
                let task =
                    spawn_activity_invocation(&runtime, panic_handler(factory), context(&runtime), String::new(), 1);
                let task_id = task.id();
                let actual = bounded(task).await.unwrap_err();
                assert!(actual.is_panic(), "{name}");
                assert_eq!(actual.id(), task_id, "{name}");
                assert_eq!(
                    message_without_task_id(&actual),
                    message_without_task_id(&reference),
                    "{name}"
                );
                assert!(runtime.lifecycle.lock().unwrap().failures.is_empty(), "{name}");
            }
            for result in [Ok("success".to_owned()), Err("business failure".to_owned())] {
                let expected = result.clone();
                let handler = Arc::new(FnActivity(move |_: ActivityContext, _: String| {
                    let result = result.clone();
                    async move { result }
                }));
                assert_eq!(
                    bounded(spawn_activity_invocation(
                        &runtime,
                        handler,
                        context(&runtime),
                        String::new(),
                        1
                    ))
                    .await
                    .unwrap(),
                    expected.map(ActivityInvocation::Completed)
                );
            }
            assert_eq!(
                bounded(runtime.shutdown_with_grace(Duration::from_secs(1))).await,
                Ok(ShutdownOutcome::Drained)
            );
        }

        struct FailingPayload(Arc<AtomicUsize>);

        impl Drop for FailingPayload {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
                panic!("prototype payload destructor");
            }
        }

        #[tokio::test(flavor = "current_thread")]
        async fn user_cleanup_payload_failure_preserves_tokio_error() {
            let runtime = runtime().await;
            let drops = Arc::new(AtomicUsize::new(0));
            let observed = drops.clone();
            let error = bounded(spawn_activity_invocation(
                &runtime,
                panic_handler(move || Box::new(FailingPayload(observed.clone()))),
                context(&runtime),
                String::new(),
                1,
            ))
            .await
            .unwrap_err();
            assert!(error.into_panic().is::<()>(), "opaque payload must not escape to Tokio");
            assert_eq!(drops.load(Ordering::SeqCst), 1);
            assert_eq!(runtime.stop_status(), crate::runtime::RuntimeStopStatus::NotRequested);
            assert_eq!(
                bounded(runtime.clone().shutdown_with_grace(Duration::from_secs(1))).await,
                Ok(ShutdownOutcome::Drained)
            );
            assert!(runtime.lifecycle.lock().unwrap().failures.is_empty());
        }

        struct DirectFutureHandler<F>(F);

        // Avoid an async-trait wrapper so the probe exercises the returned future's own Drop.
        impl<F, Fut> ActivityHandler for DirectFutureHandler<F>
        where
            F: Fn() -> Fut + Send + Sync + 'static,
            Fut: Future<Output = Result<String, String>> + Send + 'static,
        {
            fn invoke<'life0, 'async_trait>(
                &'life0 self,
                _context: ActivityContext,
                _input: String,
            ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'async_trait>>
            where
                'life0: 'async_trait,
                Self: 'async_trait,
            {
                Box::pin((self.0)())
            }
        }

        struct FailingFutureDrop {
            drops: Arc<AtomicUsize>,
            result: Option<Result<String, String>>,
        }

        impl Future for FailingFutureDrop {
            type Output = Result<String, String>;

            fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
                Poll::Ready(self.result.take().expect("outer result returns once"))
            }
        }

        impl Drop for FailingFutureDrop {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
                panic!("prototype future destructor");
            }
        }

        #[tokio::test(flavor = "current_thread")]
        async fn user_cleanup_actual_activity_returns_survive_future_destruction() {
            let runtime = runtime().await;
            let drops = Arc::new(AtomicUsize::new(0));
            for result in [Ok("completed".to_owned()), Err("actual failure".to_owned())] {
                let expected = result.clone().map(ActivityInvocation::Completed);
                let observed = Arc::clone(&drops);
                let handler = Arc::new(DirectFutureHandler(move || FailingFutureDrop {
                    drops: Arc::clone(&observed),
                    result: Some(result.clone()),
                }));
                for _ in 0..2 {
                    assert_eq!(
                        bounded(spawn_activity_invocation(
                            &runtime,
                            handler.clone(),
                            context(&runtime),
                            String::new(),
                            1
                        ))
                        .await
                        .unwrap(),
                        expected
                    );
                    assert_eq!(runtime.stop_status(), crate::runtime::RuntimeStopStatus::NotRequested);
                }
            }
            assert_eq!(drops.load(Ordering::SeqCst), 4);
            assert_eq!(
                bounded(runtime.clone().shutdown_with_grace(Duration::from_secs(1))).await,
                Ok(ShutdownOutcome::Drained)
            );
            assert!(runtime.lifecycle.lock().unwrap().failures.is_empty());
        }

        struct CountedPayload(Arc<AtomicUsize>);

        impl Drop for CountedPayload {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct HeldFutureDrop {
            payload_drops: Arc<AtomicUsize>,
            future_drops: Arc<AtomicUsize>,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<Mutex<mpsc::Receiver<()>>>,
        }

        impl Future for HeldFutureDrop {
            type Output = Result<String, String>;

            fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
                std::panic::resume_unwind(Box::new(CountedPayload(self.payload_drops.clone())))
            }
        }

        impl Drop for HeldFutureDrop {
            fn drop(&mut self) {
                self.entered.notify_one();
                tokio::task::block_in_place(|| {
                    self.release
                        .lock()
                        .unwrap()
                        .recv_timeout(LIMIT)
                        .expect("release held destructor");
                });
                self.future_drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn dropped_observer_cannot_publish_cleanup_before_destructor_returns() {
            for _ in 0..100 {
                let runtime = runtime().await;
                let payload_drops = Arc::new(AtomicUsize::new(0));
                let future_drops = Arc::new(AtomicUsize::new(0));
                let entered = Arc::new(tokio::sync::Notify::new());
                let (release, receiver) = mpsc::channel();
                let receiver = Arc::new(Mutex::new(receiver));
                let handler = {
                    let payload_drops = payload_drops.clone();
                    let future_drops = future_drops.clone();
                    let entered = entered.clone();
                    Arc::new(DirectFutureHandler(move || HeldFutureDrop {
                        payload_drops: payload_drops.clone(),
                        future_drops: future_drops.clone(),
                        entered: entered.clone(),
                        release: receiver.clone(),
                    }))
                };
                let activity = spawn_activity_invocation(&runtime, handler, context(&runtime), String::new(), 1);
                bounded(entered.notified()).await;
                assert_eq!(payload_drops.load(Ordering::SeqCst), 1);
                activity.abort();
                drop(activity);
                let mut stopped = tokio::spawn(runtime.clone().shutdown_with_grace(Duration::ZERO));
                bounded(async {
                    while !(runtime.task_tracker.is_closed()
                        && runtime.task_tracker.len() == 1
                        && runtime
                            .hooks()
                            .hits(crate::runtime::test_hooks::LifecyclePoint::ForceRequested)
                            == 1)
                    {
                        assert!(!stopped.is_finished(), "shutdown completed while destruction was held");
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                assert!(
                    tokio::time::timeout(Duration::from_millis(20), &mut stopped)
                        .await
                        .is_err()
                );
                assert_eq!(future_drops.load(Ordering::SeqCst), 0);
                release.send(()).unwrap();
                assert_eq!(bounded(stopped).await.unwrap(), Ok(ShutdownOutcome::Forced));
                assert_eq!(payload_drops.load(Ordering::SeqCst), 1);
                assert_eq!(future_drops.load(Ordering::SeqCst), 1);
                assert_eq!(runtime.task_tracker.len(), 0);
                assert!(runtime.lifecycle.lock().unwrap().failures.is_empty());
            }
        }
    }
}
