// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Orchestration dispatcher implementation for Runtime
//!
//! This module contains the orchestration dispatcher logic that:
//! - Spawns concurrent orchestration workers
//! - Fetches and processes orchestration items from the queue
//! - Handles orchestration execution and atomic commits
//! - Renews locks during long-running orchestration turns

// Dispatcher uses Mutex locks - poison indicates a panic and should propagate
#![allow(clippy::expect_used)]
#![allow(clippy::unwrap_used)]
#![allow(clippy::clone_on_ref_ptr)]

use crate::providers::{ExecutionMetadata, OwnedActivityCancel, ProviderError, ScheduledActivityIdentifier, WorkItem};
use crate::{Event, EventKind};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

use super::super::invocation_scope::InvocationGuard;
use super::super::task_safety::TaskRole;
use super::super::{HistoryManager, Runtime, WorkItemReader};

/// Exponential delay for a `CancelInstance` targeting an instance with no history:
/// 1 s on attempt 1, doubled each attempt, capped at 60 s.
fn missing_instance_cancel_delay(attempt_count: u32) -> Duration {
    const BASE_DELAY: Duration = Duration::from_secs(1);
    const MAX_DELAY: Duration = Duration::from_secs(60);
    const MAX_EXPONENT: u32 = 6;
    let exponent = attempt_count.saturating_sub(1).min(MAX_EXPONENT);
    BASE_DELAY.saturating_mul(1u32 << exponent).min(MAX_DELAY)
}

impl Runtime {
    /// Validate runtime limits on the history delta and fail the orchestration if any are exceeded.
    ///
    /// Currently enforces:
    /// - Custom status size limit ([`crate::runtime::limits::MAX_CUSTOM_STATUS_BYTES`])
    /// - Tag name size limit ([`crate::runtime::limits::MAX_TAG_NAME_BYTES`])
    /// - KV value size limit ([`crate::runtime::limits::MAX_KV_VALUE_BYTES`])
    /// - KV key count limit ([`crate::runtime::limits::MAX_KV_KEYS`])
    ///
    /// Returns `true` if a limit was violated (orchestration marked as failed).
    #[allow(clippy::too_many_arguments)]
    async fn validate_limits(
        &self,
        history_delta: &[Event],
        persisted_history: &[Event],
        is_continue_as_new: bool,
        history_mgr: &mut HistoryManager,
        metadata: &mut ExecutionMetadata,
        worker_items: &mut Vec<WorkItem>,
        orchestrator_items: &mut Vec<WorkItem>,
        owned_activity_cancels: &mut Vec<OwnedActivityCancel>,
        handle_telemetry: &mut crate::runtime::handles::HandleTurnTelemetry,
        instance: &str,
        execution_id: u64,
        kv_snapshot: &std::collections::HashMap<String, crate::providers::KvEntry>,
    ) -> bool {
        // --- Custom status size ---
        let last_custom_status = history_delta.iter().rev().find_map(|e| {
            if let EventKind::CustomStatusUpdated { status: Some(ref s) } = e.kind {
                Some(s.clone())
            } else {
                None
            }
        });

        if let Some(ref s) = last_custom_status
            && s.len() > crate::runtime::limits::MAX_CUSTOM_STATUS_BYTES
        {
            tracing::error!(
                target: "duroxide::runtime",
                instance_id = %instance,
                execution_id = %execution_id,
                custom_status_bytes = s.len(),
                max_bytes = crate::runtime::limits::MAX_CUSTOM_STATUS_BYTES,
                "Custom status exceeds size limit, failing orchestration"
            );
            self.fail_orchestration_for_limit(
                format!(
                    "Custom status size ({} bytes) exceeds limit ({} bytes)",
                    s.len(),
                    crate::runtime::limits::MAX_CUSTOM_STATUS_BYTES,
                ),
                persisted_history,
                is_continue_as_new,
                history_mgr,
                metadata,
                worker_items,
                orchestrator_items,
                owned_activity_cancels,
                handle_telemetry,
                instance,
                execution_id,
            )
            .await;
            return true;
        }

        // --- Tag name size ---
        let oversized_tag = history_delta.iter().find_map(|e| {
            if let EventKind::ActivityScheduled {
                tag: Some(ref t),
                ref name,
                ..
            } = e.kind
            {
                if t.len() > crate::runtime::limits::MAX_TAG_NAME_BYTES {
                    Some((name.clone(), t.len()))
                } else {
                    None
                }
            } else {
                None
            }
        });

        if let Some((ref activity_name, tag_len)) = oversized_tag {
            tracing::error!(
                target: "duroxide::runtime",
                instance_id = %instance,
                execution_id = %execution_id,
                activity_name = %activity_name,
                tag_bytes = tag_len,
                max_bytes = crate::runtime::limits::MAX_TAG_NAME_BYTES,
                "Activity tag exceeds size limit, failing orchestration"
            );
            self.fail_orchestration_for_limit(
                format!(
                    "Activity '{}' tag size ({} bytes) exceeds limit ({} bytes)",
                    activity_name,
                    tag_len,
                    crate::runtime::limits::MAX_TAG_NAME_BYTES,
                ),
                persisted_history,
                is_continue_as_new,
                history_mgr,
                metadata,
                worker_items,
                orchestrator_items,
                owned_activity_cancels,
                handle_telemetry,
                instance,
                execution_id,
            )
            .await;
            return true;
        }

        // --- KV value size ---
        let oversized_kv = history_delta.iter().find_map(|e| {
            if let EventKind::KeyValueSet { ref key, ref value, .. } = e.kind {
                if value.len() > crate::runtime::limits::MAX_KV_VALUE_BYTES {
                    Some((key.clone(), value.len()))
                } else {
                    None
                }
            } else {
                None
            }
        });

        if let Some((ref key, value_len)) = oversized_kv {
            tracing::error!(
                target: "duroxide::runtime",
                instance_id = %instance,
                execution_id = %execution_id,
                key = %key,
                value_bytes = value_len,
                max_bytes = crate::runtime::limits::MAX_KV_VALUE_BYTES,
                "KV value exceeds size limit, failing orchestration"
            );
            self.fail_orchestration_for_limit(
                format!(
                    "KV value for key '{}' ({} bytes) exceeds limit ({} bytes)",
                    key,
                    value_len,
                    crate::runtime::limits::MAX_KV_VALUE_BYTES,
                ),
                persisted_history,
                is_continue_as_new,
                history_mgr,
                metadata,
                worker_items,
                orchestrator_items,
                owned_activity_cancels,
                handle_telemetry,
                instance,
                execution_id,
            )
            .await;
            return true;
        }

        // --- KV key count ---
        // Compute effective key count by applying delta events to the snapshot
        let mut effective_keys: std::collections::HashSet<String> = kv_snapshot.keys().cloned().collect();
        for event in history_delta {
            match &event.kind {
                EventKind::KeyValueSet { key, .. } => {
                    effective_keys.insert(key.clone());
                }
                EventKind::KeyValueCleared { key } => {
                    effective_keys.remove(key);
                }
                EventKind::KeyValuesCleared => {
                    effective_keys.clear();
                }
                _ => {}
            }
        }

        let user_key_count = effective_keys.len();

        if user_key_count > crate::runtime::limits::MAX_KV_KEYS {
            tracing::error!(
                target: "duroxide::runtime",
                instance_id = %instance,
                execution_id = %execution_id,
                kv_key_count = user_key_count,
                max_keys = crate::runtime::limits::MAX_KV_KEYS,
                "KV key count exceeds limit, failing orchestration"
            );
            self.fail_orchestration_for_limit(
                format!(
                    "KV key count ({}) exceeds limit ({})",
                    user_key_count,
                    crate::runtime::limits::MAX_KV_KEYS,
                ),
                persisted_history,
                is_continue_as_new,
                history_mgr,
                metadata,
                worker_items,
                orchestrator_items,
                owned_activity_cancels,
                handle_telemetry,
                instance,
                execution_id,
            )
            .await;
            return true;
        }

        false
    }

    /// Shared helper to fail an orchestration due to a limit violation.
    #[allow(clippy::too_many_arguments)]
    async fn fail_orchestration_for_limit(
        &self,
        message: String,
        persisted_history: &[Event],
        is_continue_as_new: bool,
        history_mgr: &mut HistoryManager,
        metadata: &mut ExecutionMetadata,
        worker_items: &mut Vec<WorkItem>,
        orchestrator_items: &mut Vec<WorkItem>,
        owned_activity_cancels: &mut Vec<OwnedActivityCancel>,
        handle_telemetry: &mut crate::runtime::handles::HandleTurnTelemetry,
        instance: &str,
        execution_id: u64,
    ) {
        let error = crate::ErrorDetails::Application {
            kind: crate::AppErrorKind::OrchestrationFailed,
            message,
            retryable: false,
        };

        // Remove any terminal event emitted earlier in this turn so cancel breadcrumbs
        // precede the single replacement OrchestrationFailed with contiguous event IDs.
        history_mgr.pop_trailing_terminal();

        worker_items.clear();
        orchestrator_items.clear();
        owned_activity_cancels.clear();

        // Cancel sub-orchestrations started in earlier committed turns that still have
        // no result in committed history or this turn's delta, recording breadcrumbs
        // consistently with the fallback commit path.
        if !is_continue_as_new {
            let resolved_in_delta: std::collections::HashSet<u64> = history_mgr
                .delta()
                .iter()
                .filter_map(|e| match &e.kind {
                    EventKind::SubOrchestrationCompleted { .. } | EventKind::SubOrchestrationFailed { .. } => {
                        e.source_event_id
                    }
                    _ => None,
                })
                .collect();
            let cancelled_in_delta: std::collections::HashSet<u64> = history_mgr
                .delta()
                .iter()
                .filter_map(|e| match &e.kind {
                    EventKind::SubOrchestrationCancelRequested { .. } => e.source_event_id,
                    _ => None,
                })
                .collect();
            let outstanding = Self::get_outstanding_schedule_ids(persisted_history.iter());
            for (schedule_id, child_suffix) in &outstanding.sub_orchestrations {
                if resolved_in_delta.contains(schedule_id) {
                    continue;
                }
                if !cancelled_in_delta.contains(schedule_id) {
                    let breadcrumb_id = history_mgr.next_event_id();
                    history_mgr.append(Event::with_event_id(
                        breadcrumb_id,
                        instance,
                        execution_id,
                        Some(*schedule_id),
                        EventKind::SubOrchestrationCancelRequested {
                            reason: "parent_failed".to_string(),
                        },
                    ));
                }
                orchestrator_items.push(WorkItem::CancelInstance {
                    instance: crate::build_child_instance_id(instance, child_suffix),
                    reason: "parent failed".to_string(),
                });
            }
        }

        // Rules H22, H23, H24: cancel every pre-turn Running owned operation not settled in
        // this turn's delta (even if user code released it in this turn before hitting the
        // limit and clearing turn messages). Clear any rollover carry telemetry.
        // TLA+: docs/formal/durable-handles/DurableHandles.tla EndCancel
        // TLA+: docs/formal/activity-handles/ActivityDetach.tla GiveUp
        {
            use crate::runtime::handles::{
                HandleTable, emit_owner_end_cancels, plan_owner_end, pre_turn_handle_table, settled_handles_in_delta,
            };
            let effective_persisted: &[Event] = if is_continue_as_new { &[] } else { persisted_history };
            let pre_turn = pre_turn_handle_table(effective_persisted, history_mgr.delta());
            let settled_delta = settled_handles_in_delta(history_mgr.delta());
            let final_table = HandleTable::fold_history(history_mgr.full_history_iter());
            let owner_end = plan_owner_end(&pre_turn, &final_table, &settled_delta);
            emit_owner_end_cancels(
                instance,
                &owner_end,
                "parent failed",
                None,
                orchestrator_items,
                owned_activity_cancels,
            );
            handle_telemetry.carry = None;
            handle_telemetry.owner_end = Some(owner_end);
        }

        history_mgr.append_failed(instance, execution_id, error.clone());

        metadata.status = Some("Failed".to_string());
        metadata.output = Some(error.display_message());

        // Notify parent if this is a sub-orchestration so it does not wait forever.
        let (_, parent_link) = history_mgr.extract_context();
        if let Some((parent_instance, parent_execution_id, parent_id)) = parent_link {
            tracing::debug!(
                target: "duroxide::runtime::execution",
                instance = %instance,
                parent_instance = %parent_instance,
                parent_id = %parent_id,
                "Enqueue SubOrchFailed to parent (size limit violation)"
            );
            let parent_execution_id = self
                .resolve_parent_execution_id(&parent_instance, parent_execution_id)
                .await;
            orchestrator_items.push(WorkItem::SubOrchFailed {
                parent_instance,
                parent_execution_id,
                parent_id,
                details: error,
            });
        }
    }
}

/// Error returned when orchestration processing fails before execution
#[derive(Debug)]
pub(crate) enum OrchestrationProcessingError {
    /// The orchestration handler is not registered in the registry.
    /// This typically occurs during rolling deployments when old instances
    /// are processing work before the new handler is registered.
    UnregisteredOrchestration,
    /// The execution requires a provider capability (such as owned activity cancellation)
    /// that the current provider no longer reports (rule H42).
    UnsupportedCapability,
}

/// Calculate the renewal interval based on lock timeout and buffer settings.
///
/// # Logic
/// - If timeout ≥ 15s: renew at (timeout - buffer)
/// - If timeout < 15s: renew at 0.5 × timeout (buffer ignored)
fn calculate_renewal_interval(lock_timeout: Duration, buffer: Duration) -> Duration {
    if lock_timeout >= Duration::from_secs(15) {
        let buffer = buffer.min(lock_timeout);
        let interval = lock_timeout
            .checked_sub(buffer)
            .unwrap_or_else(|| Duration::from_secs(1));
        interval.max(Duration::from_secs(1))
    } else {
        let half = (lock_timeout.as_secs_f64() * 0.5).ceil().max(1.0);
        Duration::from_secs_f64(half)
    }
}

/// Spawn a background task to renew the lock for an in-flight orchestration.
fn spawn_orchestration_lock_renewal_task(
    runtime: &Arc<Runtime>,
    store: Arc<dyn crate::providers::Provider>,
    token: String,
    lock_timeout: Duration,
    buffer: Duration,
) -> AbortOnDropHandle<()> {
    let renewal_interval = calculate_renewal_interval(lock_timeout, buffer);

    tracing::debug!(
        target: "duroxide::runtime::dispatchers::orchestration",
        lock_token = %token,
        lock_timeout_secs = %lock_timeout.as_secs(),
        buffer_secs = %buffer.as_secs(),
        renewal_interval_secs = %renewal_interval.as_secs(),
        "Spawning orchestration lock renewal task"
    );

    // Deliberately does not observe the shutdown signal: the turn it is renewing may
    // still be running, and releasing the lock early would let another node steal the
    // item and execute it twice. The owning poller stops this task instead.
    AbortOnDropHandle::new(
        runtime
            .clone()
            .spawn_tracked(TaskRole::OrchestrationRenewal, async move {
                let mut interval = tokio::time::interval(renewal_interval);
                interval.tick().await; // Skip first immediate tick

                loop {
                    interval.tick().await;

                    match store.renew_orchestration_item_lock(&token, lock_timeout).await {
                        Ok(()) => {
                            tracing::trace!(
                                target: "duroxide::runtime::dispatchers::orchestration",
                                lock_token = %token,
                                extend_secs = %lock_timeout.as_secs(),
                                "Orchestration lock renewed"
                            );
                        }
                        Err(e) => {
                            tracing::debug!(
                                target: "duroxide::runtime::dispatchers::orchestration",
                                lock_token = %token,
                                error = %e,
                                "Failed to renew orchestration lock (may have been acked/abandoned)"
                            );
                            // Stop renewal - lock is gone or expired
                            break;
                        }
                    }
                }

                tracing::debug!(
                    target: "duroxide::runtime::dispatchers::orchestration",
                    lock_token = %token,
                    "Orchestration lock renewal task stopped"
                );
            }),
    )
}

impl Runtime {
    /// Start the orchestration dispatcher with N concurrent workers.
    ///
    /// Returns one handle per spawned worker. The caller must track them all: there is
    /// no supervisor task, because aborting a supervisor would only detach its children.
    pub(in crate::runtime) fn start_orchestration_dispatcher(self: Arc<Self>) -> Vec<JoinHandle<()>> {
        // EXECUTION: spawns N concurrent orchestration workers
        // Instance-level locking in provider prevents concurrent processing of same instance
        let concurrency = self.options.orchestration_concurrency;
        let cancel = self.cancel.clone();

        // Build the capability filter once for all workers (immutable for this runtime's lifetime).
        let capability_filter = if let Some(ref custom_range) = self.options.supported_replay_versions {
            crate::providers::DispatcherCapabilityFilter {
                supported_duroxide_versions: vec![custom_range.clone()],
            }
        } else {
            crate::providers::DispatcherCapabilityFilter::default_for_current_build()
        };
        tracing::info!(
            target: "duroxide::runtime",
            supported_range = %format!("{}", capability_filter.supported_duroxide_versions.iter()
                .map(|r| format!(">={}, <={}", r.min, r.max))
                .collect::<Vec<_>>()
                .join(" | ")),
            "Orchestration dispatcher capability filter configured"
        );

        // The runtime-side supported range is the same as the filter range.
        // Used for defense-in-depth checks after fetch (validates the provider's filtering).
        let runtime_supported_range = if let Some(ref custom_range) = self.options.supported_replay_versions {
            custom_range.clone()
        } else {
            crate::providers::SemverRange::default_for_current_build()
        };

        let mut worker_handles = Vec::with_capacity(concurrency);

        for worker_idx in 0..concurrency {
            let rt = Arc::clone(&self);
            let cancel = cancel.clone();
            let cap_filter = Some(capability_filter.clone());
            let supported_range = runtime_supported_range.clone();
            // Generate unique worker ID: orch-{index}-{runtime_id}
            let worker_id = format!("orch-{worker_idx}-{}", rt.runtime_id);
            let handle = self.clone().spawn_tracked(TaskRole::OrchestrationSlot, async move {
                // debug!("Orchestration worker {} started", worker_id);
                let mut consecutive_retryable_errors = 0u32;
                loop {
                    if cancel.is_cancelled() {
                        // debug!("Orchestration worker {} exiting", worker_id);
                        break;
                    }

                    let min_interval = rt.options.dispatcher_min_poll_interval;
                    let poll_timeout = rt.options.dispatcher_long_poll_timeout;
                    let start_time = std::time::Instant::now();
                    let mut work_found = false;

                    // Only the fetch is raced against cancellation. Once an item is
                    // locked, the turn runs to completion so it can be acked.
                    let fetch = rt.history_store.fetch_orchestration_item(
                        rt.options.orchestrator_lock_timeout,
                        poll_timeout,
                        cap_filter.as_ref(),
                    );

                    let fetched = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        result = fetch => result,
                    };

                    match fetched {
                        Ok(Some((item, lock_token, attempt_count))) => {
                            // Reset error counter on success
                            consecutive_retryable_errors = 0;

                            // Runtime-side compatibility check (defense-in-depth).
                            // Even if the provider filter missed this item (bug, provider ignoring filter),
                            // we validate the pinned version before attempting replay.
                            // The pinned version is extracted from the OrchestrationStarted event
                            // (always event_id=1, always a known event type on any version).
                            let pinned_version = item.history.iter().find_map(|e| {
                                if matches!(&e.kind, crate::EventKind::OrchestrationStarted { .. }) {
                                    semver::Version::parse(&e.duroxide_version).ok()
                                } else {
                                    None
                                }
                            });

                            if let Some(pinned) = pinned_version
                                && !supported_range.contains(&pinned)
                            {
                                tracing::warn!(
                                    target: "duroxide::runtime",
                                    instance = %item.instance,
                                    pinned_version = %pinned,
                                    supported_range = %format!(">={}, <={}", supported_range.min, supported_range.max),
                                    attempt_count = attempt_count,
                                    "Execution pinned at incompatible version, abandoning (runtime-side check)"
                                );
                                // Abandon with a short delay to prevent tight spin loops when
                                // a single runtime encounters incompatible items. The item still
                                // reaches max_attempts quickly (e.g., 10 × 1s = 10s) while
                                // avoiding CPU burn and starvation of compatible work items.
                                let _ = rt
                                    .history_store
                                    .abandon_orchestration_item(&lock_token, Some(Duration::from_secs(1)), false)
                                    .await;
                                continue;
                            }
                            // pinned_version == None means no history yet (brand new instance)
                            // — always compatible, proceed normally.

                            // Rule H42 (03-runtime-design.md §10.1): refuse to run an execution
                            // with owned activity history, carry, or marked replies if the
                            // provider no longer reports owned-activity support. Use
                            // ignore_attempt = true so a temporary capability loss never
                            // consumes the poison budget.
                            if !rt.history_store.supports_owned_activities()
                                && crate::runtime::handles::execution_requires_owned_activities(&item)
                            {
                                tracing::warn!(
                                    target: "duroxide::runtime",
                                    instance = %item.instance,
                                    execution_id = item.execution_id,
                                    attempt_count = attempt_count,
                                    "Execution requires owned activity support, which the provider does not report; abandoning without consuming attempt"
                                );
                                let _ = rt
                                    .history_store
                                    .abandon_orchestration_item(&lock_token, Some(Duration::from_secs(1)), true)
                                    .await;
                                continue;
                            }

                            // Spawn lock renewal task for this orchestration. Held as an
                            // abort-on-drop guard so it cannot outlive this task if the
                            // poller is aborted mid-turn.
                            let _renewal_guard = spawn_orchestration_lock_renewal_task(
                                &rt,
                                Arc::clone(&rt.history_store),
                                lock_token.clone(),
                                rt.options.orchestrator_lock_timeout,
                                rt.options.orchestrator_lock_renewal_buffer,
                            );

                            // TEST HOOK: Inject delay after spawning renewal task
                            // This simulates slow processing to test lock renewal
                            #[cfg(feature = "test-hooks")]
                            if let Some(delay) = crate::runtime::test_hooks::get_orch_processing_delay(&item.instance) {
                                tracing::debug!(
                                    instance = %item.instance,
                                    delay_ms = delay.as_millis(),
                                    "Test hook: injecting orchestration processing delay"
                                );
                                tokio::time::sleep(delay).await;
                            }

                            // Process orchestration item atomically
                            // Provider ensures no other worker has this instance locked
                            rt.process_orchestration_item(item, &lock_token, attempt_count, &worker_id)
                                .await;

                            // Stop lock renewal now that the orchestration turn is complete.
                            drop(_renewal_guard);

                            work_found = true;
                        }
                        Ok(None) => {
                            // No work available - reset error counter
                            consecutive_retryable_errors = 0;
                        }
                        Err(e) => {
                            let backoff = if e.is_retryable() {
                                // Exponential backoff for retryable errors (database locks, etc.)
                                consecutive_retryable_errors += 1;
                                let backoff_ms = (100 * 2_u64.pow(consecutive_retryable_errors)).min(3000);
                                warn!(
                                    "Error fetching orchestration item (retryable, attempt {}): {:?}, backing off {}ms",
                                    consecutive_retryable_errors, e, backoff_ms
                                );
                                Duration::from_millis(backoff_ms)
                            } else {
                                // Permanent errors - log and continue with normal polling
                                warn!("Error fetching orchestration item (permanent): {:?}", e);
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
                    }

                    // Enforce minimum polling interval to prevent hot loops
                    if !work_found {
                        let elapsed = start_time.elapsed();
                        if elapsed < min_interval {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(min_interval - elapsed) => {}
                            }
                        } else {
                            // Waited long enough (e.g. long poll timeout expired), yield to prevent starvation
                            tokio::task::yield_now().await;
                        }
                    }
                }
            });
            worker_handles.push(handle);
        }

        worker_handles
    }

    /// Process a single orchestration item atomically
    pub(in crate::runtime) async fn process_orchestration_item(
        self: &Arc<Self>,
        item: crate::providers::OrchestrationItem,
        lock_token: &str,
        attempt_count: u32,
        worker_id: &str,
    ) {
        // EXECUTION: builds deltas and commits via ack_orchestration_item
        let instance = &item.instance;

        // TLA+: docs/formal/missing-instance-fetch/MissingInstanceFetch.tla DispatcherRetryCancel, DispatcherDropCancelAtBudget, DispatcherDropOtherMissing
        // Unified missing-instance rule: when an instance has no persisted history (and no
        // history deserialization error) and the batch has no StartOrchestration or ContinueAsNew:
        // - CancelInstance waits with exponential delay (1s doubled, max 60s) and drops at the
        //   retry budget (default attempt 10) with a warning and counter.
        // - Any other message (e.g. ExternalRaised or a reply to a deleted parent) drops at once
        //   with a warning.
        let has_start = item
            .messages
            .iter()
            .any(|m| matches!(m, WorkItem::StartOrchestration { .. } | WorkItem::ContinueAsNew { .. }));
        if item.history_error.is_none() && item.history.is_empty() && !has_start {
            let has_cancel = item
                .messages
                .iter()
                .any(|m| matches!(m, WorkItem::CancelInstance { .. }));
            if has_cancel {
                let budget = self
                    .options
                    .missing_instance_cancel_max_attempts
                    .min(self.options.max_attempts);
                if attempt_count < budget {
                    let backoff = missing_instance_cancel_delay(attempt_count);
                    tracing::debug!(
                        target: "duroxide::runtime",
                        instance = %instance,
                        attempt_count,
                        max_attempts = budget,
                        backoff_secs = %backoff.as_secs_f32(),
                        messages = item.messages.len(),
                        "CancelInstance arrived for instance with no history; abandoning with backoff"
                    );
                    let _ = self
                        .history_store
                        .abandon_orchestration_item(lock_token, Some(backoff), false)
                        .await;
                    return;
                }
                warn!(
                    target: "duroxide::runtime",
                    instance = %instance,
                    attempt_count,
                    max_attempts = budget,
                    messages = item.messages.len(),
                    "Dropping CancelInstance for missing instance after retry budget exhausted"
                );
                if self
                    .ack_orchestration_with_changes(
                        lock_token,
                        item.execution_id,
                        vec![],
                        vec![],
                        vec![],
                        ExecutionMetadata::default(),
                        vec![],
                        vec![],
                    )
                    .await
                    .is_ok()
                {
                    self.record_missing_instance_cancel_dropped();
                }
                return;
            }

            warn!(
                target: "duroxide::runtime",
                instance = %instance,
                messages = item.messages.len(),
                "Dropping message(s) for instance with no history"
            );
            let _ = self
                .ack_orchestration_with_changes(
                    lock_token,
                    item.execution_id,
                    vec![],
                    vec![],
                    vec![],
                    ExecutionMetadata::default(),
                    vec![],
                    vec![],
                )
                .await;
            return;
        }

        // Check for poison message - message has been fetched too many times.
        // This handles both normal poison (repeated processing failures) and corrupted
        // history poison (history_error items that exhausted their attempts via the
        // abandon-with-backoff cycle below). The fail_orchestration_as_poison method
        // inspects item.history_error to choose the appropriate termination strategy.
        if attempt_count > self.options.max_attempts {
            warn!(
                instance = %instance,
                attempt_count = attempt_count,
                max_attempts = self.options.max_attempts,
                "Orchestration message exceeded max attempts, marking as poison"
            );

            self.fail_orchestration_as_poison(&item, lock_token, attempt_count)
                .await;
            return;
        }

        // Check for corrupted history — provider successfully fetched and locked the item
        // but could not deserialize its history events (e.g., unknown EventKind from a
        // newer duroxide version). Abandon without resetting attempt_count (ignore_attempt=false)
        // so the count keeps growing. Once attempt_count exceeds max_attempts (checked above),
        // the poison path terminates it.
        if let Some(ref error) = item.history_error {
            // Fixed 1s backoff gives another node (which may run a newer duroxide
            // version capable of deserialising these events) a window to pick it up,
            // without the exponential growth that would slow down the poison path.
            let backoff = Duration::from_secs(1);
            let remaining = self.options.attempts_until_poison(attempt_count);
            warn!(
                instance = %instance,
                error = %error,
                attempt = attempt_count,
                max_attempts = self.options.max_attempts,
                "History deserialization failed, abandoning with 1s backoff ({}/{}, {} remaining)",
                attempt_count, self.options.max_attempts, remaining,
            );
            // ignore_attempt = false: keep the incremented attempt_count so we eventually reach poison
            let _ = self
                .history_store
                .abandon_orchestration_item(lock_token, Some(backoff), false)
                .await;
            return;
        }

        // Extract metadata from history and work items
        let temp_history_mgr = HistoryManager::from_history(&item.history);
        let workitem_reader = WorkItemReader::from_messages(&item.messages, &temp_history_mgr, instance);
        // Runtimes before 0.1.31 poisoned a successor into the previous execution, after its
        // CAN row. That instance is terminal.
        let terminal_after_can = temp_history_mgr.is_continued_as_new
            && item
                .history
                .iter()
                .any(|event| matches!(event.kind, EventKind::OrchestrationFailed { .. }));

        // Between executions nothing can run until the successor's start arrives. The start
        // is committed with the CAN row, but this batch can miss it: the fetch cutoff preceded
        // its visible_at, or a delayed abandon pushed it (for example an old worker without the
        // successor's version). Keep every input and retry with the backoff and attempt budget
        // of an unregistered handler. Successor replay drops stale completions; order against
        // later arrivals is best effort, as with any delayed abandon.
        if temp_history_mgr.is_continued_as_new && !terminal_after_can && !workitem_reader.is_continue_as_new {
            let backoff = self.options.unregistered_backoff.delay(attempt_count);
            let remaining_attempts = self.options.attempts_until_poison(attempt_count);
            warn!(
                instance = %instance,
                attempt_count,
                max_attempts = self.options.max_attempts,
                remaining_attempts,
                backoff_secs = %backoff.as_secs_f32(),
                messages = item.messages.len(),
                "CAN successor start not visible, abandoning instance inputs with {:.1}s backoff (will poison in {} more attempts)",
                backoff.as_secs_f32(),
                remaining_attempts
            );
            // If the abandon fails, the lock expires and the inputs are redelivered.
            let _ = self
                .history_store
                .abandon_orchestration_item(lock_token, Some(backoff), false)
                .await;
            return;
        }

        // Bail on truly terminal histories (Completed/Failed)
        if temp_history_mgr.is_completed || temp_history_mgr.is_failed || terminal_after_can {
            warn!(instance = %instance, "Instance is terminal (completed/failed), acking batch without processing");
            // If this terminal instance receives a StartOrchestration for the same child id,
            // the incoming start is discarded here. When that start belongs to a different
            // scheduling parent than the terminal child originally recorded, notify the
            // incoming parent with SubOrchFailed so it does not wait forever for a child
            // start that was never accepted.
            let orchestrator_items = self.terminal_collision_notifications(&item, &temp_history_mgr).await;
            let _ = self
                .ack_orchestration_with_changes(
                    lock_token,
                    item.execution_id,
                    vec![],
                    vec![],
                    orchestrator_items,
                    ExecutionMetadata::default(),
                    vec![], // cancelled_activities - none for terminal instances
                    vec![], // owned_activity_cancels - none for terminal instances
                )
                .await;
            return;
        }

        // Extract version before moving temp_history_mgr
        let version = temp_history_mgr.version().unwrap_or_else(|| "unknown".to_string());
        let collision_notifications = if !item.history.is_empty() {
            self.terminal_collision_notifications(&item, &temp_history_mgr).await
        } else {
            Vec::new()
        };

        // Decide execution id and history to use for this execution
        let (execution_id_to_use, mut history_mgr) = if workitem_reader.is_continue_as_new {
            // ContinueAsNew - start with empty history for new execution
            (item.execution_id + 1, HistoryManager::from_history(&[]))
        } else {
            // Normal execution - use existing history
            (item.execution_id, temp_history_mgr)
        };

        // Track start time for duration metrics
        let start_time = std::time::Instant::now();
        let mut turn_count = 0u64; // Track turns for this execution

        // Log start for non-empty batches (we'll record metrics after handler resolution)
        if !workitem_reader.has_orchestration_name() && !workitem_reader.completion_messages.is_empty() {
            // Empty orchestration name with completion messages - just warn and skip
            tracing::warn!(instance = %item.instance, "empty effective batch - this should not happen");
        }

        // Process the execution (unified path)
        let (
            mut worker_items,
            mut orchestrator_items,
            select_cancelled_activities,
            mut owned_activity_cancels,
            execution_id_for_ack,
            mut handle_telemetry,
        ) = if workitem_reader.has_orchestration_name() {
            // Resolve handler and execute orchestration
            let result = self
                .resolve_and_execute_orchestration_handler(
                    instance,
                    &mut history_mgr,
                    &workitem_reader,
                    execution_id_to_use,
                    worker_id,
                    item.kv_snapshot.clone(),
                )
                .await;

            match result {
                Ok((wi, oi, cancels, owned_cancels, telemetry)) => {
                    // Handler resolved successfully - now record metrics
                    tracing::debug!(
                        target: "duroxide::runtime",
                        instance_id = %instance,
                        execution_id = %execution_id_to_use,
                        orchestration_name = %workitem_reader.orchestration_name,
                        orchestration_version = %version,
                        worker_id = %worker_id,
                        is_continue_as_new = %workitem_reader.is_continue_as_new,
                        "Orchestration started"
                    );

                    // Record orchestration start metric
                    let initiated_by = if workitem_reader.is_continue_as_new {
                        "continueAsNew"
                    } else {
                        "client"
                    };
                    self.record_orchestration_start(&workitem_reader.orchestration_name, &version, initiated_by);

                    // Increment active orchestrations gauge ONLY for brand new orchestrations
                    if history_mgr.is_full_history_empty() && !workitem_reader.is_continue_as_new {
                        self.increment_active_orchestrations();
                    }

                    (wi, oi, cancels, owned_cancels, execution_id_to_use, telemetry)
                }
                Err(OrchestrationProcessingError::UnregisteredOrchestration) => {
                    // Orchestration not registered - abandon with exponential backoff
                    let backoff = self.options.unregistered_backoff.delay(attempt_count);
                    let remaining_attempts = self.options.attempts_until_poison(attempt_count);

                    tracing::warn!(
                        target: "duroxide::runtime",
                        instance = %instance,
                        orchestration_name = %workitem_reader.orchestration_name,
                        version = %workitem_reader.version.as_deref().unwrap_or("latest"),
                        attempt_count = %attempt_count,
                        max_attempts = %self.options.max_attempts,
                        remaining_attempts = %remaining_attempts,
                        backoff_secs = %backoff.as_secs_f32(),
                        "Orchestration not registered, abandoning with {:.1}s backoff (will poison in {} more attempts)",
                        backoff.as_secs_f32(),
                        remaining_attempts
                    );

                    // Abandon with delay - poison handling will eventually terminate if genuinely missing
                    let _ = self
                        .history_store
                        .abandon_orchestration_item(lock_token, Some(backoff), false)
                        .await;
                    return;
                }
                Err(OrchestrationProcessingError::UnsupportedCapability) => {
                    tracing::warn!(
                        target: "duroxide::runtime",
                        instance = %instance,
                        execution_id = execution_id_to_use,
                        attempt_count = attempt_count,
                        "Execution requires owned activity support, which the provider does not report; abandoning without consuming attempt"
                    );
                    let _ = self
                        .history_store
                        .abandon_orchestration_item(lock_token, Some(Duration::from_secs(1)), true)
                        .await;
                    return;
                }
            }
        } else {
            // Empty effective batch
            (
                vec![],
                vec![],
                vec![],
                vec![],
                execution_id_to_use,
                crate::runtime::handles::HandleTurnTelemetry::default(),
            )
        };

        // Snapshot current history delta (used for metadata + logging below).
        // NOTE: We may append additional events (e.g., cancellation requests) later in this method.
        let mut history_delta_snapshot = history_mgr.delta().to_vec();

        // Compute execution metadata from history_delta (runtime responsibility)
        let mut metadata =
            Runtime::compute_execution_metadata(&history_delta_snapshot, &orchestrator_items, item.execution_id);

        // Enforce runtime limits (custom status size, tag name size, KV limits, etc.)
        if self
            .validate_limits(
                &history_delta_snapshot,
                &item.history,
                workitem_reader.is_continue_as_new,
                &mut history_mgr,
                &mut metadata,
                &mut worker_items,
                &mut orchestrator_items,
                &mut owned_activity_cancels,
                &mut handle_telemetry,
                instance,
                execution_id_for_ack,
                &item.kv_snapshot,
            )
            .await
        {
            history_delta_snapshot = history_mgr.delta().to_vec();
        }

        // Calculate metrics
        let duration_seconds = start_time.elapsed().as_secs_f64();
        turn_count += 1; // At least one turn was processed

        // Log orchestration completion/failure and record metrics
        if let Some(ref status) = metadata.status {
            // Use actual orchestration name from work item, not metadata (which may be "unknown")
            let orch_name = if workitem_reader.has_orchestration_name() {
                workitem_reader.orchestration_name.as_str()
            } else {
                "unknown"
            };
            let version = metadata.orchestration_version.as_deref().unwrap_or(&version);
            let event_count = history_mgr.full_history_len();

            match status.as_str() {
                "Completed" => {
                    tracing::debug!(
                        target: "duroxide::runtime",
                        instance_id = %instance,
                        execution_id = %execution_id_for_ack,
                        orchestration_name = %orch_name,
                        orchestration_version = %version,
                        worker_id = %worker_id,
                        history_events = %event_count,
                        "Orchestration completed"
                    );

                    // Record completion metrics with labels
                    self.record_orchestration_completion_with_labels(
                        orch_name,
                        version,
                        "success",
                        duration_seconds,
                        turn_count,
                        event_count as u64,
                    );

                    // Decrement active orchestrations (truly completed)
                    self.decrement_active_orchestrations();
                }
                "Failed" => {
                    // Extract error type from history_delta to determine log level
                    let (error_type, error_category) = history_delta_snapshot
                        .iter()
                        .find_map(|event| {
                            if let EventKind::OrchestrationFailed { details } = &event.kind {
                                let category = details.category();
                                let error_type = match category {
                                    "infrastructure" => "infrastructure_error",
                                    "configuration" => "config_error",
                                    "application" => "app_error",
                                    _ => "unknown",
                                };
                                Some((error_type, category))
                            } else {
                                None
                            }
                        })
                        .unwrap_or(("unknown", "unknown"));

                    // Only log as ERROR for infrastructure/configuration errors
                    // Application errors are expected business logic failures
                    match error_category {
                        "infrastructure" | "configuration" => {
                            tracing::error!(
                                target: "duroxide::runtime",
                                instance_id = %instance,
                                execution_id = %execution_id_for_ack,
                                orchestration_name = %orch_name,
                                orchestration_version = %version,
                                worker_id = %worker_id,
                                history_events = %event_count,
                                error_type = %error_category,
                                error = metadata.output.as_deref().unwrap_or("unknown"),
                                "Orchestration failed"
                            );
                        }
                        "application" => {
                            tracing::warn!(
                                target: "duroxide::runtime",
                                instance_id = %instance,
                                execution_id = %execution_id_for_ack,
                                orchestration_name = %orch_name,
                                orchestration_version = %version,
                                worker_id = %worker_id,
                                history_events = %event_count,
                                error_type = %error_category,
                                error = metadata.output.as_deref().unwrap_or("unknown"),
                                "Orchestration failed (application error)"
                            );
                        }
                        _ => {
                            tracing::error!(
                                target: "duroxide::runtime",
                                instance_id = %instance,
                                execution_id = %execution_id_for_ack,
                                orchestration_name = %orch_name,
                                orchestration_version = %version,
                                worker_id = %worker_id,
                                history_events = %event_count,
                                error_type = %error_category,
                                error = metadata.output.as_deref().unwrap_or("unknown"),
                                "Orchestration failed (unknown error type)"
                            );
                        }
                    }

                    // Record failure metrics with labels
                    self.record_orchestration_failure_with_labels(orch_name, version, error_type, error_category);

                    // Also record completion with failed status for duration tracking
                    self.record_orchestration_completion_with_labels(
                        orch_name,
                        version,
                        "failed",
                        duration_seconds,
                        turn_count,
                        event_count as u64,
                    );

                    // Decrement active orchestrations (terminal failure)
                    self.decrement_active_orchestrations();
                }
                "ContinuedAsNew" => {
                    tracing::debug!(
                        target: "duroxide::runtime",
                        instance_id = %instance,
                        execution_id = %execution_id_for_ack,
                        orchestration_name = %orch_name,
                        orchestration_version = %version,
                        worker_id = %worker_id,
                        history_events = %event_count,
                        "Orchestration continued as new"
                    );

                    // Record continue-as-new metric
                    self.record_continue_as_new(orch_name, execution_id_for_ack);

                    // Record completion with continue-as-new status
                    self.record_orchestration_completion_with_labels(
                        orch_name,
                        version,
                        "continuedAsNew",
                        duration_seconds,
                        turn_count,
                        event_count as u64,
                    );

                    // NOTE: Do NOT decrement active_orchestrations on continue-as-new!
                    // The orchestration is still active, just starting a new execution.
                    // The increment for the new execution will happen when the ContinueAsNew
                    // message is processed (above in the is_continue_as_new branch).
                }
                _ => {}
            }
        }

        // Compute cancelled activities for terminal orchestrations
        // When an orchestration terminates (Failed, Completed, or ContinuedAsNew), any in-flight
        // activities should be cancelled via lock stealing. This handles:
        // - Failed: Orchestration errored, pending work is no longer needed
        // - Completed: "Select losers" - activities that lost a select race
        // - ContinuedAsNew: Old execution's activities won't be awaited by new execution
        let mut cancelled_activities = select_cancelled_activities;
        match metadata.status.as_deref() {
            Some("Failed") | Some("Completed") | Some("ContinuedAsNew") => {
                let inflight = history_mgr.compute_inflight_activities(instance, execution_id_for_ack);
                if !inflight.is_empty() {
                    tracing::debug!(
                        target: "duroxide::runtime",
                        instance_id = %instance,
                        status = ?metadata.status,
                        count = %inflight.len(),
                        "Cancelling in-flight activities"
                    );
                }

                // Record cancellation decisions in history for terminal lock-stealing cancellations.
                // Avoid duplicates: compute_inflight_activities already excludes activities with an
                // existing ActivityCancelRequested.
                let reason = match metadata.status.as_deref() {
                    Some("Completed") => "orchestration_terminal_completed",
                    Some("Failed") => "orchestration_terminal_failed",
                    Some("ContinuedAsNew") => "orchestration_terminal_continued_as_new",
                    _ => "orchestration_terminal_failed",
                };
                for a in &inflight {
                    let event_id = history_mgr.next_event_id();
                    history_mgr.append(Event::with_event_id(
                        event_id,
                        instance,
                        execution_id_for_ack,
                        Some(a.activity_id),
                        EventKind::ActivityCancelRequested {
                            reason: reason.to_string(),
                        },
                    ));
                }

                cancelled_activities.extend(inflight);
            }
            _ => {}
        }

        // De-dupe in case a select-loser is also in-flight at termination.
        if cancelled_activities.len() > 1 {
            use std::collections::HashSet;
            let mut seen: HashSet<(String, u64, u64)> = HashSet::with_capacity(cancelled_activities.len());
            cancelled_activities.retain(|a| seen.insert((a.instance.clone(), a.execution_id, a.activity_id)));
        }

        // Robust ack with basic retry on any provider error
        let orch_name_for_handles = if workitem_reader.has_orchestration_name() {
            workitem_reader.orchestration_name.as_str()
        } else {
            "unknown"
        };
        orchestrator_items.extend(collision_notifications.iter().cloned());
        match self
            .ack_orchestration_with_changes(
                lock_token,
                execution_id_for_ack,
                history_mgr.delta().to_vec(),
                worker_items,
                orchestrator_items,
                metadata,
                cancelled_activities,
                owned_activity_cancels,
            )
            .await
        {
            Ok(()) => {
                // Success - orchestration committed; emit post-ack handle metrics and logs (rules H35-H37).
                self.record_post_ack_handle_telemetry(
                    orch_name_for_handles,
                    instance,
                    execution_id_for_ack,
                    history_mgr.delta(),
                    &handle_telemetry,
                );
            }
            Err(e) => {
                // Failed to ack - need to fail the orchestration with infrastructure error
                //
                // This error handler is reached in two scenarios:
                // 1. Non-retryable error: Permanent infrastructure issue (data corruption, invalid format, etc.)
                // 2. Retryable error that failed after all retries: Persistent infrastructure issue
                //    (database locked, network failure, etc. that persisted despite retries)
                //
                // In both cases, the infrastructure problem prevents the orchestration from progressing,
                // so we treat it as an infrastructure failure and mark the orchestration as failed.
                warn!(instance = %instance, error = %e, "Failed to ack orchestration item, failing orchestration");

                // Create infrastructure error and commit it
                let infra_error = e.to_infrastructure_error();
                self.record_orchestration_infrastructure_error();

                // Create a new history manager from committed history (empty on CAN successor first turn)
                let mut failure_history_mgr = HistoryManager::from_history(if workitem_reader.is_continue_as_new {
                    &[]
                } else {
                    &item.history
                });

                // On a first turn (E1 or CAN E2), preserve #1 OrchestrationStarted so the
                // execution history is valid and retains its parent link.
                if failure_history_mgr.is_empty()
                    && let Some(started) = history_mgr
                        .delta()
                        .first()
                        .filter(|ev| matches!(ev.kind, EventKind::OrchestrationStarted { .. }))
                {
                    failure_history_mgr.append(started.clone());
                }

                let mut fallback_orchestrator_items = collision_notifications;

                // Cancel sub-orchestrations already started in earlier committed turns.
                if !workitem_reader.is_continue_as_new {
                    let outstanding = Self::get_outstanding_schedule_ids(item.history.iter());
                    for (schedule_id, child_suffix) in &outstanding.sub_orchestrations {
                        let breadcrumb_id = failure_history_mgr.next_event_id();
                        failure_history_mgr.append(Event::with_event_id(
                            breadcrumb_id,
                            &item.instance,
                            execution_id_for_ack,
                            Some(*schedule_id),
                            EventKind::SubOrchestrationCancelRequested {
                                reason: "parent_failed".to_string(),
                            },
                        ));
                        fallback_orchestrator_items.push(WorkItem::CancelInstance {
                            instance: crate::build_child_instance_id(instance, child_suffix),
                            reason: "parent failed".to_string(),
                        });
                    }
                }

                // Rules H22, H23, H24: cancel every Running owned operation from durable pre-turn state
                // (including carried handles preserved on E2's OrchestrationStarted).
                // TLA+: docs/formal/durable-handles/DurableHandles.tla EndCancel
                // TLA+: docs/formal/activity-handles/ActivityDetach.tla GiveUp
                let mut fallback_owned_activity_cancels: Vec<OwnedActivityCancel> = Vec::new();
                let fallback_owner_end = {
                    use crate::runtime::handles::{HandleTable, emit_owner_end_cancels, plan_owner_end};
                    let pre_turn = HandleTable::fold_history(failure_history_mgr.full_history_iter());
                    let plan = plan_owner_end(&pre_turn, &pre_turn, &std::collections::HashSet::new());
                    emit_owner_end_cancels(
                        instance,
                        &plan,
                        "parent failed",
                        None,
                        &mut fallback_orchestrator_items,
                        &mut fallback_owned_activity_cancels,
                    );
                    plan
                };

                failure_history_mgr.append_failed(&item.instance, execution_id_for_ack, infra_error.clone());

                // Notify parent if this is a sub-orchestration so it does not wait forever.
                let (_, parent_link) = failure_history_mgr.extract_context();
                if let Some((parent_instance, parent_execution_id, parent_id)) = parent_link {
                    tracing::debug!(
                        target: "duroxide::runtime::execution",
                        instance = %instance,
                        parent_instance = %parent_instance,
                        parent_id = %parent_id,
                        "Enqueue SubOrchFailed to parent (fallback commit)"
                    );
                    let parent_execution_id = self
                        .resolve_parent_execution_id(&parent_instance, parent_execution_id)
                        .await;
                    fallback_orchestrator_items.push(WorkItem::SubOrchFailed {
                        parent_instance,
                        parent_execution_id,
                        parent_id,
                        details: infra_error.clone(),
                    });
                }

                // Try to commit the failure event
                let failure_delta = failure_history_mgr.delta().to_vec();
                let failure_metadata = Runtime::compute_execution_metadata(
                    &failure_delta,
                    &fallback_orchestrator_items,
                    execution_id_for_ack,
                );

                // Attempt to ack the failure (lock is still valid since we didn't abandon it yet)
                match self
                    .ack_orchestration_with_changes(
                        lock_token,
                        execution_id_for_ack,
                        failure_delta.clone(),
                        vec![],
                        fallback_orchestrator_items,
                        failure_metadata,
                        vec![], // cancelled_activities - none for failure commits
                        fallback_owned_activity_cancels,
                    )
                    .await
                {
                    Ok(()) => {
                        // Successfully committed failure event (ack also releases the lock)
                        warn!(instance = %instance, "Successfully committed orchestration failure event");
                        self.record_post_ack_handle_telemetry(
                            orch_name_for_handles,
                            instance,
                            execution_id_for_ack,
                            &[],
                            &crate::runtime::handles::HandleTurnTelemetry {
                                owner_end: Some(fallback_owner_end),
                                ..Default::default()
                            },
                        );
                    }
                    Err(e2) => {
                        // Failed to commit failure event - abandon lock
                        warn!(instance = %instance, error = %e2, "Failed to commit failure event, abandoning lock");
                        drop(self.history_store.abandon_orchestration_item(
                            lock_token,
                            Some(std::time::Duration::from_millis(50)),
                            false,
                        ));
                    }
                }
            }
        }
    }

    /// Resolves the orchestration handler from the registry and executes the orchestration.
    ///
    /// This function:
    /// 1. Resolves the handler (exact version if specified, or latest via policy)
    /// 2. Creates the OrchestrationStarted event if this is a new instance
    /// 3. Runs the orchestration execution
    ///
    /// Returns `Err(UnregisteredOrchestration)` if the handler is not found in the registry,
    /// which the caller should handle by abandoning with backoff for rolling deployment support.
    #[allow(clippy::type_complexity)]
    pub(in crate::runtime) async fn resolve_and_execute_orchestration_handler(
        self: &Arc<Self>,
        instance: &str,
        history_mgr: &mut HistoryManager,
        workitem_reader: &WorkItemReader,
        execution_id: u64,
        worker_id: &str,
        kv_snapshot: std::collections::HashMap<String, crate::providers::KvEntry>,
    ) -> Result<
        (
            Vec<WorkItem>,
            Vec<WorkItem>,
            Vec<ScheduledActivityIdentifier>,
            Vec<OwnedActivityCancel>,
            crate::runtime::handles::HandleTurnTelemetry,
        ),
        OrchestrationProcessingError,
    > {
        let mut worker_items = Vec::new();
        let mut orchestrator_items = Vec::new();
        let mut cancelled_activities = Vec::new();
        let mut owned_activity_cancels = Vec::new();

        // Resolve handler once - use provided version or resolve from registry policy
        let resolved_handler = if let Some(v_str) = &workitem_reader.version {
            // Use exact version if provided
            if let Ok(v) = semver::Version::parse(v_str) {
                self.orchestration_registry
                    .resolve_handler_exact(&workitem_reader.orchestration_name, &v)
                    .map(|h| (v, h))
            } else {
                None
            }
        } else {
            // Resolve using policy (returns both version and handler)
            self.orchestration_registry
                .resolve_handler(&workitem_reader.orchestration_name)
        };

        let (resolved_version, handler) = match resolved_handler {
            Some((v, h)) => (v, h),
            None => {
                // Handler not registered - return error for caller to handle
                // This is expected during rolling deployments when new orchestrations
                // are started before all nodes have the updated handler
                return Err(OrchestrationProcessingError::UnregisteredOrchestration);
            }
        };

        // Create started event if this is a new instance
        if history_mgr.is_empty() {
            // Extract carry-forward events, custom status, and carried handles from ContinueAsNew.
            let (carry_forward_events, initial_custom_status, carried_handles) = match &workitem_reader.start_item {
                Some(WorkItem::ContinueAsNew {
                    carry_forward_events,
                    initial_custom_status,
                    carried_handles,
                    ..
                }) => (
                    if carry_forward_events.is_empty() {
                        None
                    } else {
                        Some(carry_forward_events.clone())
                    },
                    initial_custom_status.clone(),
                    carried_handles.clone().filter(|v| !v.is_empty()),
                ),
                _ => (None, None, None),
            };

            // Rule H42 (03-runtime-design.md §10.1): record owned-activity capability at the
            // start of each 0.4.0+ execution. Only written as `Some(true)` when the provider
            // lacks owned-activity support so capable providers stay byte-identical (rule H34).
            // TLA+: docs/formal/activity-handles/ActivityDetach.tla StartIncapable
            let owned_activities_unsupported = (crate::providers::current_build_version()
                >= crate::runtime::replay_engine::DURABLE_HANDLES_SINCE
                && !self.history_store.supports_owned_activities())
            .then_some(true);

            history_mgr.append(Event::with_event_id(
                1, // First event always has event_id=1
                instance,
                execution_id,
                None,
                EventKind::OrchestrationStarted {
                    name: workitem_reader.orchestration_name.clone(),
                    version: resolved_version.to_string(),
                    input: workitem_reader.input.clone(),
                    parent_instance: workitem_reader.parent_instance.clone(),
                    parent_id: workitem_reader.parent_id,
                    parent_execution_id: workitem_reader.parent_execution_id,
                    carry_forward_events,
                    initial_custom_status,
                    carried_handles,
                    owned_activities_unsupported,
                },
            ));
        }

        // Re-check owned-activity capability right before executing in case capability changed
        // between fetch and handler execution (rule H42): refuse and abandon instead of failing.
        // TLA+: docs/formal/activity-handles/ActivityDetach.tla ProviderDowngrade
        if !self.history_store.supports_owned_activities()
            && crate::runtime::handles::history_requires_owned_activities(&history_mgr.full_history())
        {
            return Err(OrchestrationProcessingError::UnsupportedCapability);
        }

        // Run the atomic execution to get all changes, passing the resolved handler and version
        let invocation = InvocationGuard::new(Arc::clone(self));
        let (
            _exec_history_delta,
            exec_worker_items,
            exec_orchestrator_items,
            exec_cancelled_activities,
            exec_owned_activity_cancels,
            _result,
            handle_telemetry,
        ) = Arc::clone(self)
            .run_single_execution_scoped(
                instance,
                history_mgr,
                workitem_reader,
                execution_id,
                worker_id,
                handler,
                resolved_version.to_string(),
                kv_snapshot,
                invocation.attachment(),
            )
            .await;

        // Rule H42 (03-runtime-design.md §10.1): if the execution started on a capable provider
        // (field absent) and the live provider later lost owned-activity capability, refuse any
        // turn that would start owned activity work, apply an owned activity reply, or issue an
        // owned activity cancel. Abandon the turn; never silently fall back to ordinary cancellation.
        // TLA+: docs/formal/activity-handles/ActivityDetach.tla ProviderDowngrade
        let turn_uses_owned_activities = !exec_owned_activity_cancels.is_empty()
            || exec_worker_items
                .iter()
                .any(|w| matches!(w, WorkItem::ActivityExecute { owned: Some(_), .. }))
            || history_mgr.delta().iter().any(|e| match &e.kind {
                EventKind::ActivityScheduled { handle: Some(_), .. } => true,
                EventKind::HandleSettled { handle, .. } => crate::runtime::handles::parse_handle_id(handle)
                    .is_some_and(|p| p.kind == crate::runtime::handles::HandleKind::Activity),
                _ => false,
            });
        if !self.history_store.supports_owned_activities() && turn_uses_owned_activities {
            return Err(OrchestrationProcessingError::UnsupportedCapability);
        }

        // Combine all changes (history already in history_mgr via mutation)
        worker_items.extend(exec_worker_items);
        orchestrator_items.extend(exec_orchestrator_items);
        cancelled_activities.extend(exec_cancelled_activities);
        owned_activity_cancels.extend(exec_owned_activity_cancels);

        Ok((
            worker_items,
            orchestrator_items,
            cancelled_activities,
            owned_activity_cancels,
            handle_telemetry,
        ))
    }

    /// Acknowledge an orchestration item with changes, using smart retry logic based on ProviderError
    /// Returns Ok(()) on success, or the ProviderError if all retries failed
    /// Records poison disposition metrics from the final acknowledgement result.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) async fn ack_orchestration_with_changes(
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
        // Invariant: pinned_duroxide_version may only be set on the first turn of an
        // execution, when OrchestrationStarted is in the history delta. The provider
        // stores it unconditionally — the runtime is responsible for never sending it
        // on subsequent turns. This assertion catches bugs in compute_execution_metadata
        // or manual metadata construction.
        debug_assert!(
            metadata.pinned_duroxide_version.is_none()
                || history_delta
                    .iter()
                    .any(|e| matches!(&e.kind, crate::EventKind::OrchestrationStarted { .. })),
            "pinned_duroxide_version must only be set when OrchestrationStarted is in the history delta \
             (first turn of an execution). Setting it on subsequent turns would corrupt the execution's \
             version routing. pinned={:?}, delta_events={:?}",
            metadata.pinned_duroxide_version,
            history_delta
                .iter()
                .map(|e| std::mem::discriminant(&e.kind))
                .collect::<Vec<_>>()
        );

        let mut attempts: u32 = 0;
        let max_attempts: u32 = 5;

        let ack_result = loop {
            match self
                .history_store
                .ack_orchestration_item_with_owned_cancels(
                    lock_token,
                    execution_id,
                    history_delta.clone(),
                    worker_items.clone(),
                    orchestrator_items.clone(),
                    metadata.clone(),
                    cancelled_activities.clone(),
                    owned_activity_cancels.clone(),
                )
                .await
            {
                Ok(()) => {
                    break Ok(());
                }
                Err(e) => {
                    // Check if error is retryable
                    if !e.is_retryable() {
                        // Non-retryable error - don't abandon lock yet, return error
                        // Caller will try to commit failure event, then abandon lock
                        warn!(error = %e, "ack_orchestration_item failed with non-retryable error");
                        break Err(e);
                    }

                    // Retryable error - retry with backoff
                    if attempts < max_attempts {
                        let backoff_ms = 10u64.saturating_mul(1 << attempts);
                        warn!(attempts, backoff_ms, error = %e, "ack_orchestration_item failed; retrying");
                        tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                        attempts += 1;
                        continue;
                    } else {
                        warn!(attempts, error = %e, "Failed to ack_orchestration_item after max retries");
                        // Abandon the item to release lock
                        drop(self.history_store.abandon_orchestration_item(
                            lock_token,
                            Some(std::time::Duration::from_millis(50)),
                            false,
                        ));
                        break Err(e);
                    }
                }
            }
        };

        if let Some((instance, attempt_count, max_attempts)) =
            history_delta.iter().find_map(|event| match &event.kind {
                EventKind::OrchestrationFailed {
                    details:
                        crate::ErrorDetails::Poison {
                            attempt_count,
                            max_attempts,
                            ..
                        },
                } => Some((event.instance_id.as_str(), *attempt_count, *max_attempts)),
                _ => None,
            })
        {
            self.record_poison_disposition(instance, attempt_count, max_attempts, &ack_result);
        }
        ack_result
    }

    /// Fail an orchestration as a poison message.
    ///
    /// This is called when the attempt_count exceeds max_attempts, indicating the message
    /// repeatedly fails to process (crash/abandon cycle).
    async fn fail_orchestration_as_poison(
        self: &Arc<Self>,
        item: &crate::providers::OrchestrationItem,
        lock_token: &str,
        attempt_count: u32,
    ) {
        // Between executions the batch belongs to the successor, which has no history yet.
        // It fails as its own execution, so the previous one still ends in ContinuedAsNew.
        let latest = HistoryManager::from_history(&item.history);
        let successor = latest.is_continued_as_new;
        let execution_id = if successor {
            item.execution_id + 1
        } else {
            item.execution_id
        };
        let error = crate::ErrorDetails::Poison {
            attempt_count,
            max_attempts: self.options.max_attempts,
            message_type: crate::PoisonMessageType::Orchestration {
                instance: item.instance.clone(),
                execution_id,
            },
            message: serde_json::to_string(&item.messages).unwrap_or_default(),
        };

        // --- Corrupted history poison path ---
        // If history_error is set, history in the DB is undeserializable (e.g., unknown
        // EventKind from a newer duroxide version). We cannot read existing events to
        // determine the next event_id, so we use a well-known sentinel (99999) for the
        // OrchestrationFailed event.
        //
        // IMPORTANT: The ack below MUST succeed despite corrupted history rows in the DB.
        // This relies on the provider's ack path being append-only — it only INSERTs new
        // event rows and UPDATEs execution metadata, never re-reads or re-serializes
        // existing history. A provider that does read-all → deserialize → re-serialize
        // during ack would fail here. This contract is validated by
        // test_ack_appends_event_to_corrupted_history (provider validation #45).
        if let Some(ref deser_error) = item.history_error {
            let error = crate::ErrorDetails::Poison {
                attempt_count,
                max_attempts: self.options.max_attempts,
                message_type: crate::PoisonMessageType::FailedDeserialization {
                    instance: item.instance.clone(),
                    execution_id: item.execution_id,
                    error: deser_error.clone(),
                },
                message: deser_error.clone(),
            };

            let failed_event = Event::with_event_id(
                99999,
                &item.instance,
                item.execution_id,
                None,
                EventKind::OrchestrationFailed { details: error.clone() },
            );

            let metadata = ExecutionMetadata {
                status: Some("Failed".to_string()),
                output: Some(error.display_message()),
                orchestration_name: Some(item.orchestration_name.clone()),
                orchestration_version: Some(item.version.clone()),
                parent_instance_id: None,
                pinned_duroxide_version: None,
            };

            let _ = self
                .ack_orchestration_with_changes(
                    lock_token,
                    item.execution_id,
                    vec![failed_event],
                    vec![],
                    vec![],
                    metadata,
                    vec![],
                    vec![],
                )
                .await;

            return;
        }

        // Create failure event and commit
        let mut history_mgr = HistoryManager::from_history(if successor { &[] } else { &item.history });

        // Track parent info for sub-orchestration failure notification
        let mut parent_link: Option<(String, Option<u64>, u64)> = None;
        let mut poison_orch_name = item.orchestration_name.clone();
        let mut pinned_duroxide_version: Option<semver::Version> = None;
        let mut successor_can_carried: Option<Vec<crate::CarriedHandle>> = None;
        let mut has_can_item_in_batch = false;

        // If history is empty, we need to create an OrchestrationStarted event first
        if history_mgr.is_empty() {
            // Try to extract orchestration name from work items
            let (
                orchestration_name,
                input,
                parent_instance,
                parent_id,
                parent_execution_id,
                carry_forward_events,
                carried_handles,
                from_can,
            ) = item
                .messages
                .iter()
                .find_map(|msg| match msg {
                    // A successor starts only from its CAN start, never from a duplicate.
                    WorkItem::StartOrchestration {
                        orchestration,
                        input,
                        parent_instance,
                        parent_id,
                        parent_execution_id,
                        ..
                    } if !successor => Some((
                        orchestration.clone(),
                        input.clone(),
                        parent_instance.clone(),
                        *parent_id,
                        *parent_execution_id,
                        None,
                        None,
                        false,
                    )),
                    WorkItem::ContinueAsNew {
                        orchestration,
                        input,
                        parent_instance,
                        parent_id,
                        parent_execution_id,
                        carry_forward_events,
                        carried_handles,
                        ..
                    } => Some((
                        orchestration.clone(),
                        input.clone(),
                        // The work item is the single source of truth for the parent link.
                        // Messages enqueued by older runtimes don't carry it; `None` leaves
                        // the link unpreserved for that execution rather than guessing.
                        parent_instance.clone(),
                        *parent_id,
                        *parent_execution_id,
                        Some(carry_forward_events.clone()),
                        carried_handles.clone().filter(|v| !v.is_empty()),
                        true,
                    )),
                    _ => None,
                })
                // A successor whose start is missing keeps the previous execution's parent,
                // and writes no carried_handles onto E2 (03-runtime-design.md §8, AckPoison).
                .unwrap_or_else(|| {
                    (
                        item.orchestration_name.clone(),
                        String::new(),
                        latest.parent_instance.clone(),
                        latest.parent_id,
                        latest.parent_execution_id,
                        None,
                        None,
                        false,
                    )
                });

            poison_orch_name = orchestration_name.clone();
            has_can_item_in_batch = from_can;
            successor_can_carried = carried_handles.clone();

            // Save parent link for notification
            if let (Some(pi), Some(pid)) = (&parent_instance, parent_id) {
                parent_link = Some((pi.clone(), parent_execution_id, pid));
            }

            let owned_activities_unsupported = (crate::providers::current_build_version()
                >= crate::runtime::replay_engine::DURABLE_HANDLES_SINCE
                && !self.history_store.supports_owned_activities())
            .then_some(true);

            let started_event = Event::with_event_id(
                crate::INITIAL_EVENT_ID,
                &item.instance,
                execution_id,
                None,
                EventKind::OrchestrationStarted {
                    name: orchestration_name,
                    version: item.version.clone(),
                    input,
                    parent_instance,
                    parent_id,
                    parent_execution_id,
                    carry_forward_events,
                    initial_custom_status: None,
                    carried_handles,
                    owned_activities_unsupported,
                },
            );
            // Task 9 note (05-plan.md §5): pass the version pin whenever a poisoned first turn
            // writes an OrchestrationStarted event so older workers cannot fetch this execution.
            pinned_duroxide_version = semver::Version::parse(&started_event.duroxide_version).ok();
            history_mgr.append(started_event);
        } else {
            // Check existing history for parent link
            for event in &item.history {
                if let EventKind::OrchestrationStarted {
                    parent_instance: Some(pi),
                    parent_id: Some(pid),
                    parent_execution_id,
                    ..
                } = &event.kind
                {
                    parent_link = Some((pi.clone(), *parent_execution_id, *pid));
                    break;
                }
            }
        }

        // Rules H22, H23, H24: cancel every Running owned child on poison (03-runtime-design.md §8).
        // - Poisoned first turn of E2 with ContinueAsNew: use carried_handles from the message.
        // - Poisoned first turn of E2 without ContinueAsNew: fold E1's history (`item.history`).
        // - Normal poisoned execution: fold `item.history`.
        // TLA+: docs/formal/durable-handles/DurableHandles.tla AckPoison
        let poison_owner_end = {
            use crate::runtime::handles::{HandleTable, plan_owner_end};
            let table = if successor && has_can_item_in_batch {
                HandleTable::from_carried(successor_can_carried.as_deref().unwrap_or(&[]))
            } else {
                HandleTable::fold_history(item.history.iter())
            };
            plan_owner_end(&table, &table, &std::collections::HashSet::new())
        };

        history_mgr.append_failed(&item.instance, execution_id, error.clone());

        let metadata = ExecutionMetadata {
            status: Some("Failed".to_string()),
            output: Some(error.display_message()),
            orchestration_name: Some(item.orchestration_name.clone()),
            orchestration_version: Some(item.version.clone()),
            parent_instance_id: parent_link.as_ref().map(|(pi, _, _)| pi.clone()),
            pinned_duroxide_version,
        };

        let mut orchestrator_items: Vec<WorkItem> = Vec::new();
        let mut poison_owned_activity_cancels: Vec<OwnedActivityCancel> = Vec::new();
        crate::runtime::handles::emit_owner_end_cancels(
            &item.instance,
            &poison_owner_end,
            "parent failed",
            None,
            &mut orchestrator_items,
            &mut poison_owned_activity_cancels,
        );

        // If this is a sub-orchestration, notify parent of failure
        if let Some((parent_instance, parent_execution_id, parent_id)) = parent_link {
            tracing::debug!(
                target = "duroxide::runtime::execution",
                instance = %item.instance,
                parent_instance = %parent_instance,
                parent_id = %parent_id,
                "Enqueue SubOrchFailed to parent (poison)"
            );
            let parent_execution_id = self
                .resolve_parent_execution_id(&parent_instance, parent_execution_id)
                .await;
            orchestrator_items.push(WorkItem::SubOrchFailed {
                parent_instance,
                parent_execution_id,
                parent_id,
                details: error.clone(),
            });
        }

        if self
            .ack_orchestration_with_changes(
                lock_token,
                execution_id,
                history_mgr.delta().to_vec(),
                vec![],
                orchestrator_items,
                metadata,
                vec![], // cancelled_activities - none for poison message handling
                poison_owned_activity_cancels,
            )
            .await
            .is_ok()
        {
            self.record_post_ack_handle_telemetry(
                &poison_orch_name,
                &item.instance,
                execution_id,
                &[],
                &crate::runtime::handles::HandleTurnTelemetry {
                    owner_end: Some(poison_owner_end),
                    ..Default::default()
                },
            );
        }
    }

    /// Record the final acknowledgement result, not an assumed storage outcome.
    /// An error can follow a committed write whose response was lost.
    fn record_poison_disposition(
        &self,
        instance: &str,
        attempt_count: u32,
        max_attempts: u32,
        ack_result: &Result<(), ProviderError>,
    ) {
        match ack_result {
            Ok(()) => self.record_orchestration_poison(),
            Err(error) => {
                tracing::error!(
                    instance = %instance,
                    attempt_count = attempt_count,
                    max_attempts = max_attempts,
                    error = %error,
                    "Failed to acknowledge poison disposition; termination was not confirmed \
                     and the message may be redelivered"
                );
                self.record_orchestration_poison_failed();
            }
        }
    }

    /// Build `SubOrchFailed` notifications for a terminal instance that received a
    /// `StartOrchestration` from a scheduling parent.
    ///
    /// The terminal fast-ack path discards the whole batch without processing it. If the batch
    /// contains a child start, that child is never created, and the scheduling parent would
    /// await a completion that never arrives. Notify the parent instead so it fails fast.
    ///
    /// This is reachable whenever a child instance id already names a terminal instance.
    /// Auto-generated ids cannot collide — they embed both the parent instance id and its
    /// execution (see [`crate::auto_sub_orch_suffix`]) — so in practice the id came from
    /// [`crate::OrchestrationContext::schedule_sub_orchestration_with_id`] and some earlier
    /// orchestration already used it.
    ///
    /// Every child start reaching here is a genuine collision, never a redelivery of the
    /// child's own start: child starts are enqueued only from `pending_actions` (replay
    /// matches already-scheduled children against history instead of re-emitting them), and
    /// the provider contract requires `ack_orchestration_item` to delete the batch, append
    /// history, and enqueue outbound work in a single transaction. A child's start is
    /// therefore consumed exactly once, before the child can reach a terminal state.
    /// `history` is the manager already built from `item.history` for this batch.
    async fn terminal_collision_notifications(
        &self,
        item: &crate::providers::OrchestrationItem,
        history: &HistoryManager,
    ) -> Vec<WorkItem> {
        let mut notifications = Vec::new();
        let terminal = history.is_completed || history.is_failed;
        for msg in &item.messages {
            if let WorkItem::StartOrchestration {
                parent_instance: Some(parent_instance),
                parent_id: Some(parent_id),
                parent_execution_id,
                ..
            } = msg
            {
                // Defensive: a parent enqueues a child's start once, in its atomic ack, so a
                // correct provider never redelivers it to the running child. If one does,
                // keep the base behaviour and ignore it. An unknown generation cannot prove
                // it is the same call, so that case is notified.
                if !terminal
                    && history.parent_instance.as_ref() == Some(parent_instance)
                    && history.parent_id == Some(*parent_id)
                    && parent_execution_id.is_some()
                    && history.parent_execution_id == *parent_execution_id
                {
                    continue;
                }
                let state = if terminal { " and is terminal" } else { "" };
                warn!(
                    instance = %item.instance,
                    parent_instance = %parent_instance,
                    parent_id = %parent_id,
                    "Sub-orchestration target instance id already exists; notifying colliding parent of failure"
                );
                // Prefer the execution id stamped on the colliding start; fall back to a
                // durable provider read for work items produced by older runtimes.
                let parent_execution_id = self
                    .resolve_parent_execution_id(parent_instance, *parent_execution_id)
                    .await;
                notifications.push(WorkItem::SubOrchFailed {
                    parent_instance: parent_instance.clone(),
                    parent_execution_id,
                    parent_id: *parent_id,
                    details: crate::ErrorDetails::Application {
                        kind: crate::AppErrorKind::OrchestrationFailed,
                        message: format!(
                            "sub-orchestration instance id '{}' already exists{state}",
                            item.instance,
                        ),
                        retryable: false,
                    },
                });
            }
        }
        notifications
    }
}

#[cfg(test)]
mod missing_instance_tests {
    use super::missing_instance_cancel_delay;
    use std::time::Duration;

    #[test]
    fn missing_instance_cancel_delay_doubles_and_caps_at_60s() {
        let delays: Vec<u64> = (1..=9)
            .map(|attempt| missing_instance_cancel_delay(attempt).as_secs())
            .collect();
        assert_eq!(delays, vec![1, 2, 4, 8, 16, 32, 60, 60, 60]);
        assert_eq!(delays.iter().sum::<u64>(), 243);
        assert_eq!(missing_instance_cancel_delay(0), Duration::from_secs(1));
        assert_eq!(missing_instance_cancel_delay(100), Duration::from_secs(60));
    }
}
