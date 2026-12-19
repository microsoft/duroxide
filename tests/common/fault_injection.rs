// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Fault Injection Providers for Testing
//!
//! Provides wrapper providers that can inject faults for testing error handling,
//! poison message detection, and observability.

// These types are used by poison_message_tests but not by all test files that import common.
#![allow(dead_code)]

use async_trait::async_trait;
use duroxide::providers::error::ProviderError;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{
    DispatcherCapabilityFilter, ExecutionMetadata, OrchestrationItem, Provider, ProviderAdmin,
    ScheduledActivityIdentifier, SessionFetchConfig, TagFilter, WorkItem,
};
use duroxide::{Event, EventKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

/// A provider wrapper that can inject poison conditions by artificially
/// inflating attempt counts on fetch operations.
///
/// This allows testing poison message detection without actually abandoning
/// messages max_attempts times.
pub struct PoisonInjectingProvider {
    inner: Arc<SqliteProvider>,
    /// Orchestration fetch will return this attempt_count (0 = no injection)
    inject_orchestration_attempt_count: AtomicU32,
    /// Activity fetch will return this attempt_count (0 = no injection)
    inject_activity_attempt_count: AtomicU32,
    /// If true, orchestration injection persists across fetches until cleared
    orchestration_injection_persistent: AtomicBool,
    /// If true, activity injection persists across fetches until cleared
    activity_injection_persistent: AtomicBool,
    /// Skip this many orchestration fetches before injecting (0 = immediate)
    orchestration_skip_count: AtomicU32,
    /// Skip this many activity fetches before injecting (0 = immediate)
    activity_skip_count: AtomicU32,
    fail_orchestration_abandon: AtomicBool,
    failed_abandon_calls: AtomicU32,
    fail_next_orchestration_ack: AtomicBool,
    failure_commit_collision_notifications: AtomicU32,
    collision_notices: std::sync::Mutex<Vec<(u64, u64)>>,
    successful_ignored_abandons: AtomicU32,
    counted_abandon_delays: std::sync::Mutex<Vec<Duration>>,
    orchestration_fetches: std::sync::Mutex<Vec<(String, String, u32)>>,
    work_abandons: std::sync::Mutex<Vec<(Option<Duration>, bool)>>,
    work_abandon_failures: AtomicU32,
    history_reads: AtomicU32,
    execution_history_read_failures: AtomicU32,
    hide_management: AtomicBool,
    reject_orchestration_acks: AtomicBool,
    fail_next_orchestration_ack_after_commit: AtomicBool,
    retryable_orchestration_ack_failures_remaining: AtomicU32,
    orchestration_ack_calls: AtomicU32,
}

impl PoisonInjectingProvider {
    pub fn new(inner: Arc<SqliteProvider>) -> Self {
        Self {
            inner,
            inject_orchestration_attempt_count: AtomicU32::new(0),
            inject_activity_attempt_count: AtomicU32::new(0),
            orchestration_injection_persistent: AtomicBool::new(false),
            activity_injection_persistent: AtomicBool::new(false),
            orchestration_skip_count: AtomicU32::new(0),
            activity_skip_count: AtomicU32::new(0),
            fail_orchestration_abandon: AtomicBool::new(false),
            failed_abandon_calls: AtomicU32::new(0),
            fail_next_orchestration_ack: AtomicBool::new(false),
            failure_commit_collision_notifications: AtomicU32::new(0),
            collision_notices: std::sync::Mutex::new(Vec::new()),
            successful_ignored_abandons: AtomicU32::new(0),
            counted_abandon_delays: std::sync::Mutex::new(Vec::new()),
            orchestration_fetches: std::sync::Mutex::new(Vec::new()),
            work_abandons: std::sync::Mutex::new(Vec::new()),
            work_abandon_failures: AtomicU32::new(0),
            history_reads: AtomicU32::new(0),
            execution_history_read_failures: AtomicU32::new(0),
            hide_management: AtomicBool::new(false),
            reject_orchestration_acks: AtomicBool::new(false),
            fail_next_orchestration_ack_after_commit: AtomicBool::new(false),
            retryable_orchestration_ack_failures_remaining: AtomicU32::new(0),
            orchestration_ack_calls: AtomicU32::new(0),
        }
    }

    /// Reject acks without modifying the underlying lease or committing changes.
    pub fn reject_orchestration_acks(&self, reject: bool) {
        self.reject_orchestration_acks.store(reject, Ordering::SeqCst);
    }

    /// Commit the next ack, then return a retryable error to simulate a lost response.
    pub fn fail_next_orchestration_ack_after_commit(&self) {
        self.fail_next_orchestration_ack_after_commit
            .store(true, Ordering::SeqCst);
    }

    /// Reject the next `count` acknowledgements with a retryable error before committing.
    pub fn fail_orchestration_acks_retryably(&self, count: u32) {
        self.retryable_orchestration_ack_failures_remaining
            .store(count, Ordering::SeqCst);
    }

    pub fn orchestration_ack_calls(&self) -> u32 {
        self.orchestration_ack_calls.load(Ordering::SeqCst)
    }

    /// Next orchestration fetch will return this attempt_count instead of real one.
    /// Automatically resets after one fetch.
    pub fn inject_orchestration_poison(&self, attempt_count: u32) {
        self.orchestration_injection_persistent.store(false, Ordering::SeqCst);
        self.orchestration_skip_count.store(0, Ordering::SeqCst);
        self.inject_orchestration_attempt_count
            .store(attempt_count, Ordering::SeqCst);
    }

    /// All orchestration fetches will return this attempt_count until cleared.
    #[allow(dead_code)]
    pub fn inject_orchestration_poison_persistent(&self, attempt_count: u32) {
        self.orchestration_injection_persistent.store(true, Ordering::SeqCst);
        self.orchestration_skip_count.store(0, Ordering::SeqCst);
        self.inject_orchestration_attempt_count
            .store(attempt_count, Ordering::SeqCst);
    }

    /// Skip N orchestration fetches, then inject poison on the NEXT fetch only.
    /// Useful for poisoning sub-orchestrations after parent has been processed.
    pub fn inject_orchestration_poison_after_skip(&self, skip: u32, attempt_count: u32) {
        self.orchestration_injection_persistent.store(false, Ordering::SeqCst);
        self.orchestration_skip_count.store(skip, Ordering::SeqCst);
        self.inject_orchestration_attempt_count
            .store(attempt_count, Ordering::SeqCst);
    }

    /// Next activity fetch will return this attempt_count instead of real one.
    /// Automatically resets after one fetch.
    #[allow(dead_code)]
    pub fn inject_activity_poison(&self, attempt_count: u32) {
        self.activity_injection_persistent.store(false, Ordering::SeqCst);
        self.activity_skip_count.store(0, Ordering::SeqCst);
        self.inject_activity_attempt_count
            .store(attempt_count, Ordering::SeqCst);
    }

    /// All activity fetches will return this attempt_count until cleared.
    pub fn inject_activity_poison_persistent(&self, attempt_count: u32) {
        self.activity_injection_persistent.store(true, Ordering::SeqCst);
        self.activity_skip_count.store(0, Ordering::SeqCst);
        self.inject_activity_attempt_count
            .store(attempt_count, Ordering::SeqCst);
    }

    /// Clear all injections.
    #[allow(dead_code)]
    pub fn clear_injections(&self) {
        self.inject_orchestration_attempt_count.store(0, Ordering::SeqCst);
        self.inject_activity_attempt_count.store(0, Ordering::SeqCst);
        self.orchestration_injection_persistent.store(false, Ordering::SeqCst);
        self.activity_injection_persistent.store(false, Ordering::SeqCst);
        self.orchestration_skip_count.store(0, Ordering::SeqCst);
        self.activity_skip_count.store(0, Ordering::SeqCst);
        self.fail_orchestration_abandon.store(false, Ordering::SeqCst);
        self.reject_orchestration_acks.store(false, Ordering::SeqCst);
        self.fail_next_orchestration_ack_after_commit
            .store(false, Ordering::SeqCst);
        self.retryable_orchestration_ack_failures_remaining
            .store(0, Ordering::SeqCst);
    }

    pub fn fail_orchestration_abandon_persistently(&self) {
        self.failed_abandon_calls.store(0, Ordering::SeqCst);
        self.fail_orchestration_abandon.store(true, Ordering::SeqCst);
    }

    pub fn failed_abandon_calls(&self) -> u32 {
        self.failed_abandon_calls.load(Ordering::SeqCst)
    }

    pub fn fail_next_orchestration_ack(&self) {
        self.fail_next_orchestration_ack.store(true, Ordering::SeqCst);
    }

    pub fn failure_commit_collision_notifications(&self) -> u32 {
        self.failure_commit_collision_notifications.load(Ordering::SeqCst)
    }

    /// (parent_id, parent_execution_id) of every committed `SubOrchFailed`.
    pub fn collision_notices(&self) -> Vec<(u64, u64)> {
        self.collision_notices.lock().expect("notices lock").clone()
    }

    pub fn successful_ignored_abandons(&self) -> u32 {
        self.successful_ignored_abandons.load(Ordering::SeqCst)
    }

    /// (lock token, real attempt count) of every orchestration fetch that returned `instance`.
    pub fn orchestration_fetches(&self, instance: &str) -> Vec<(String, u32)> {
        self.orchestration_fetches
            .lock()
            .expect("fetches lock")
            .iter()
            .filter(|(fetched, _, _)| fetched == instance)
            .map(|(_, lock, attempt)| (lock.clone(), *attempt))
            .collect()
    }

    /// Delays of successful orchestration abandons that kept their attempt (`ignore_attempt = false`).
    pub fn counted_abandon_delays(&self) -> Vec<Duration> {
        self.counted_abandon_delays.lock().expect("delays lock").clone()
    }

    /// (delay, ignore_attempt) for each work item abandonment.
    pub fn work_abandons(&self) -> Vec<(Option<Duration>, bool)> {
        self.work_abandons.lock().expect("work abandons lock").clone()
    }

    pub fn fail_work_abandons(&self, count: u32) {
        self.work_abandon_failures.store(count, Ordering::SeqCst);
    }

    pub fn history_reads(&self) -> u32 {
        self.history_reads.load(Ordering::SeqCst)
    }

    pub fn fail_execution_history_reads(&self, count: u32) {
        self.execution_history_read_failures.store(count, Ordering::SeqCst);
    }

    pub fn hide_management_capability(&self) {
        self.hide_management.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Provider for PoisonInjectingProvider {
    async fn fetch_orchestration_item(
        &self,
        lock_timeout: Duration,
        poll_timeout: Duration,
        filter: Option<&DispatcherCapabilityFilter>,
    ) -> Result<Option<(OrchestrationItem, String, u32)>, ProviderError> {
        let result = self
            .inner
            .fetch_orchestration_item(lock_timeout, poll_timeout, filter)
            .await?;

        if let Some((item, lock_token, real_attempt_count)) = result {
            self.orchestration_fetches.lock().expect("fetches lock").push((
                item.instance.clone(),
                lock_token.clone(),
                real_attempt_count,
            ));
            // Check if we need to skip this fetch
            let skip = self.orchestration_skip_count.load(Ordering::SeqCst);
            if skip > 0 {
                self.orchestration_skip_count.fetch_sub(1, Ordering::SeqCst);
                return Ok(Some((item, lock_token, real_attempt_count)));
            }

            let persistent = self.orchestration_injection_persistent.load(Ordering::SeqCst);
            let injected = if persistent {
                self.inject_orchestration_attempt_count.load(Ordering::SeqCst)
            } else {
                self.inject_orchestration_attempt_count.swap(0, Ordering::SeqCst)
            };
            let attempt_count = if injected > 0 { injected } else { real_attempt_count };
            Ok(Some((item, lock_token, attempt_count)))
        } else {
            Ok(None)
        }
    }

    async fn fetch_work_item(
        &self,
        lock_timeout: Duration,
        poll_timeout: Duration,
        session: Option<&SessionFetchConfig>,
        tag_filter: &TagFilter,
    ) -> Result<Option<(WorkItem, String, u32)>, ProviderError> {
        let result = self
            .inner
            .fetch_work_item(lock_timeout, poll_timeout, session, tag_filter)
            .await?;

        if let Some((item, lock_token, real_attempt_count)) = result {
            // Check if we need to skip this fetch
            let skip = self.activity_skip_count.load(Ordering::SeqCst);
            if skip > 0 {
                self.activity_skip_count.fetch_sub(1, Ordering::SeqCst);
                return Ok(Some((item, lock_token, real_attempt_count)));
            }

            let persistent = self.activity_injection_persistent.load(Ordering::SeqCst);
            let injected = if persistent {
                self.inject_activity_attempt_count.load(Ordering::SeqCst)
            } else {
                self.inject_activity_attempt_count.swap(0, Ordering::SeqCst)
            };
            let attempt_count = if injected > 0 { injected } else { real_attempt_count };
            Ok(Some((item, lock_token, attempt_count)))
        } else {
            Ok(None)
        }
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
        self.orchestration_ack_calls.fetch_add(1, Ordering::SeqCst);
        if self
            .retryable_orchestration_ack_failures_remaining
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Err(ProviderError::retryable(
                "ack_orchestration_item",
                "injected retryable turn-ack failure",
            ));
        }
        if self.reject_orchestration_acks.load(Ordering::SeqCst) {
            return Err(ProviderError::permanent("ack_orchestration_item", "Invalid lock token"));
        }
        if self.fail_next_orchestration_ack.swap(false, Ordering::SeqCst) {
            return Err(ProviderError::permanent(
                "ack_orchestration_item",
                "injected permanent turn-ack failure",
            ));
        }
        let collision_count = if history_delta
            .iter()
            .any(|e| matches!(e.kind, EventKind::OrchestrationFailed { .. }))
        {
            orchestrator_items
                .iter()
                .filter(|w| matches!(w, WorkItem::SubOrchFailed { .. }))
                .count() as u32
        } else {
            0
        };
        let notices: Vec<(u64, u64)> = orchestrator_items
            .iter()
            .filter_map(|w| match w {
                WorkItem::SubOrchFailed {
                    parent_id,
                    parent_execution_id,
                    ..
                } => Some((*parent_id, *parent_execution_id)),
                _ => None,
            })
            .collect();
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
            .await?;
        self.failure_commit_collision_notifications
            .fetch_add(collision_count, Ordering::SeqCst);
        self.collision_notices.lock().expect("notices lock").extend(notices);
        if self
            .fail_next_orchestration_ack_after_commit
            .swap(false, Ordering::SeqCst)
        {
            return Err(ProviderError::retryable(
                "ack_orchestration_item",
                "injected response failure after commit",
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
        if self.fail_orchestration_abandon.load(Ordering::SeqCst) {
            self.failed_abandon_calls.fetch_add(1, Ordering::SeqCst);
            return Err(ProviderError::retryable(
                "abandon_orchestration_item",
                "injected persistent abandon failure",
            ));
        }
        let result = self
            .inner
            .abandon_orchestration_item(lock_token, delay, ignore_attempt)
            .await;
        if ignore_attempt && result.is_ok() {
            self.successful_ignored_abandons.fetch_add(1, Ordering::SeqCst);
        }
        if !ignore_attempt
            && result.is_ok()
            && let Some(delay) = delay
        {
            self.counted_abandon_delays.lock().expect("delays lock").push(delay);
        }
        result
    }

    async fn ack_work_item(&self, token: &str, completion: Option<WorkItem>) -> Result<(), ProviderError> {
        self.inner.ack_work_item(token, completion).await
    }

    async fn renew_work_item_lock(&self, token: &str, extension: Duration) -> Result<(), ProviderError> {
        self.inner.renew_work_item_lock(token, extension).await
    }

    async fn abandon_work_item(
        &self,
        token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        self.work_abandons
            .lock()
            .expect("work abandons lock")
            .push((delay, ignore_attempt));
        if self
            .work_abandon_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Err(ProviderError::retryable(
                "abandon_work_item",
                "injected abandon failure",
            ));
        }
        self.inner.abandon_work_item(token, delay, ignore_attempt).await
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

    async fn renew_orchestration_item_lock(&self, token: &str, extend_for: Duration) -> Result<(), ProviderError> {
        self.inner.renew_orchestration_item_lock(token, extend_for).await
    }

    async fn enqueue_for_orchestrator(&self, item: WorkItem, delay: Option<Duration>) -> Result<(), ProviderError> {
        self.inner.enqueue_for_orchestrator(item, delay).await
    }

    async fn enqueue_for_worker(&self, item: WorkItem) -> Result<(), ProviderError> {
        self.inner.enqueue_for_worker(item).await
    }

    async fn read(&self, instance: &str) -> Result<Vec<Event>, ProviderError> {
        self.history_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read(instance).await
    }

    async fn read_with_execution(&self, instance: &str, execution_id: u64) -> Result<Vec<Event>, ProviderError> {
        self.history_reads.fetch_add(1, Ordering::SeqCst);
        if self
            .execution_history_read_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Err(ProviderError::retryable(
                "read_with_execution",
                "injected history read failure",
            ));
        }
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
        if self.hide_management.load(Ordering::SeqCst) {
            None
        } else {
            self.inner.as_management_capability()
        }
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

/// A provider wrapper that bypasses the capability filter on fetch_orchestration_item.
///
/// This allows testing the runtime's defense-in-depth check by making the
/// provider return items that should have been filtered out. The runtime-side
/// check (in orchestration.rs) should catch and abandon these items.
pub struct FilterBypassProvider {
    inner: Arc<dyn Provider + Send + Sync>,
}

impl FilterBypassProvider {
    pub fn new(inner: Arc<dyn Provider + Send + Sync>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl Provider for FilterBypassProvider {
    async fn fetch_orchestration_item(
        &self,
        lock_timeout: Duration,
        poll_timeout: Duration,
        _filter: Option<&DispatcherCapabilityFilter>,
    ) -> Result<Option<(OrchestrationItem, String, u32)>, ProviderError> {
        // Bypass: always fetch with filter=None, ignoring whatever the runtime passed
        self.inner
            .fetch_orchestration_item(lock_timeout, poll_timeout, None)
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

    async fn ack_work_item(&self, token: &str, completion: Option<WorkItem>) -> Result<(), ProviderError> {
        self.inner.ack_work_item(token, completion).await
    }

    async fn renew_work_item_lock(&self, token: &str, extension: Duration) -> Result<(), ProviderError> {
        self.inner.renew_work_item_lock(token, extension).await
    }

    async fn abandon_work_item(
        &self,
        token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        self.inner.abandon_work_item(token, delay, ignore_attempt).await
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

    async fn renew_orchestration_item_lock(&self, token: &str, extend_for: Duration) -> Result<(), ProviderError> {
        self.inner.renew_orchestration_item_lock(token, extend_for).await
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

// carried_handles on WorkItem::ContinueAsNew (issue #79 p3b) makes Ack exceed clippy's 200-byte variant threshold.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkItemCall {
    Ack {
        token: String,
        completion: Option<WorkItem>,
    },
    Abandon {
        token: String,
    },
}

/// A provider wrapper that can inject transient failures for testing
/// error handling and retry logic.
pub struct FailingProvider {
    inner: Arc<SqliteProvider>,
    fail_next_ack_work_item: AtomicBool,
    /// Number of remaining `ack_work_item` calls to fail with a *retryable* error
    retryable_ack_work_item_failures: AtomicU32,
    work_item_calls: std::sync::Mutex<Vec<WorkItemCall>>,
    fail_next_ack_orchestration_item: AtomicBool,
    fail_next_fetch_orchestration_item: AtomicBool,
    fail_next_fetch_work_item: AtomicBool,
    fail_next_renew_work_item_lock: AtomicBool,
    retryable_renew_work_item_lock_failures: AtomicU32,
    permanent_renew_work_item_lock_failures: AtomicU32,
    renew_work_item_lock_calls: AtomicU32,
    retryable_abandon_work_item_failures: AtomicU32,
    /// If true, allow failure event commits to succeed even when failing acks
    allow_failure_commits: AtomicBool,
    /// If true, do the actual ack before returning error (for testing post-ack failures)
    ack_then_fail: AtomicBool,
}

impl FailingProvider {
    pub fn new(inner: Arc<SqliteProvider>) -> Self {
        Self {
            inner,
            fail_next_ack_work_item: AtomicBool::new(false),
            retryable_ack_work_item_failures: AtomicU32::new(0),
            work_item_calls: std::sync::Mutex::new(Vec::new()),
            fail_next_ack_orchestration_item: AtomicBool::new(false),
            fail_next_fetch_orchestration_item: AtomicBool::new(false),
            fail_next_fetch_work_item: AtomicBool::new(false),
            fail_next_renew_work_item_lock: AtomicBool::new(false),
            retryable_renew_work_item_lock_failures: AtomicU32::new(0),
            permanent_renew_work_item_lock_failures: AtomicU32::new(0),
            renew_work_item_lock_calls: AtomicU32::new(0),
            retryable_abandon_work_item_failures: AtomicU32::new(0),
            allow_failure_commits: AtomicBool::new(false),
            ack_then_fail: AtomicBool::new(false),
        }
    }

    pub fn fail_next_ack_work_item(&self) {
        self.fail_next_ack_work_item.store(true, Ordering::SeqCst);
    }

    /// Fail the next `count` `ack_work_item` calls with a *retryable* error.
    ///
    /// The underlying ack is not performed unless `set_ack_then_fail(true)` is set.
    pub fn fail_next_ack_work_item_retryable(&self, count: u32) {
        self.retryable_ack_work_item_failures.store(count, Ordering::SeqCst);
    }

    /// Number of injected retryable ack failures that have not been consumed yet.
    pub fn remaining_retryable_ack_failures(&self) -> u32 {
        self.retryable_ack_work_item_failures.load(Ordering::SeqCst)
    }

    /// Return work-item acknowledgement and abandonment calls in invocation order.
    pub fn work_item_calls(&self) -> Vec<WorkItemCall> {
        self.work_item_calls.lock().unwrap().clone()
    }

    pub fn fail_next_ack_orchestration_item(&self) {
        self.fail_next_ack_orchestration_item.store(true, Ordering::SeqCst);
    }

    pub fn fail_next_fetch_orchestration_item(&self) {
        self.fail_next_fetch_orchestration_item.store(true, Ordering::SeqCst);
    }

    pub fn fail_next_fetch_work_item(&self) {
        self.fail_next_fetch_work_item.store(true, Ordering::SeqCst);
    }

    pub fn fail_next_renew_work_item_lock(&self) {
        self.fail_next_renew_work_item_lock.store(true, Ordering::SeqCst);
    }

    /// Fail the next `count` `renew_work_item_lock` calls with a *retryable* error
    /// while leaving the underlying lock row intact.
    pub fn fail_next_renew_work_item_lock_retryable(&self, count: u32) {
        self.retryable_renew_work_item_lock_failures
            .store(count, Ordering::SeqCst);
    }

    /// Fail the next `count` `renew_work_item_lock` calls with a *permanent* error
    /// while leaving the underlying lock row intact.
    pub fn fail_next_renew_work_item_lock_permanent(&self, count: u32) {
        self.permanent_renew_work_item_lock_failures
            .store(count, Ordering::SeqCst);
    }

    /// Number of `renew_work_item_lock` calls observed so far.
    pub fn renew_work_item_lock_calls(&self) -> u32 {
        self.renew_work_item_lock_calls.load(Ordering::SeqCst)
    }

    /// Fail the next `count` `abandon_work_item` calls with a *retryable* error
    /// while leaving the underlying lock row intact.
    pub fn fail_next_abandon_work_item_retryable(&self, count: u32) {
        self.retryable_abandon_work_item_failures.store(count, Ordering::SeqCst);
    }

    /// When set, failure event commits (OrchestrationFailed) will succeed
    /// even when ack_orchestration_item is set to fail.
    pub fn set_allow_failure_commits(&self, allow: bool) {
        self.allow_failure_commits.store(allow, Ordering::SeqCst);
    }

    /// When set, ack operations will complete successfully before returning error.
    /// Useful for testing scenarios where ack succeeds but caller thinks it failed.
    pub fn set_ack_then_fail(&self, enabled: bool) {
        self.ack_then_fail.store(enabled, Ordering::SeqCst);
    }
}

#[async_trait]
impl Provider for FailingProvider {
    async fn fetch_orchestration_item(
        &self,
        lock_timeout: Duration,
        poll_timeout: Duration,
        filter: Option<&DispatcherCapabilityFilter>,
    ) -> Result<Option<(OrchestrationItem, String, u32)>, ProviderError> {
        if self.fail_next_fetch_orchestration_item.swap(false, Ordering::SeqCst) {
            Err(ProviderError::retryable(
                "fetch_orchestration_item",
                "simulated transient infrastructure failure",
            ))
        } else {
            self.inner
                .fetch_orchestration_item(lock_timeout, poll_timeout, filter)
                .await
        }
    }

    async fn fetch_work_item(
        &self,
        lock_timeout: Duration,
        poll_timeout: Duration,
        session: Option<&SessionFetchConfig>,
        tag_filter: &TagFilter,
    ) -> Result<Option<(WorkItem, String, u32)>, ProviderError> {
        if self.fail_next_fetch_work_item.swap(false, Ordering::SeqCst) {
            Err(ProviderError::retryable(
                "fetch_work_item",
                "simulated transient infrastructure failure",
            ))
        } else {
            self.inner
                .fetch_work_item(lock_timeout, poll_timeout, session, tag_filter)
                .await
        }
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
        if self.fail_next_ack_orchestration_item.swap(false, Ordering::SeqCst) {
            // Check if this is a failure event commit and we should allow it
            if self.allow_failure_commits.load(Ordering::SeqCst) {
                let is_failure_commit = history_delta
                    .iter()
                    .any(|e| matches!(&e.kind, EventKind::OrchestrationFailed { .. }));
                if is_failure_commit {
                    return self
                        .inner
                        .ack_orchestration_item(
                            lock_token,
                            execution_id,
                            history_delta,
                            worker_items,
                            orchestrator_items,
                            metadata,
                            cancelled_activities,
                        )
                        .await;
                }
            }
            Err(ProviderError::permanent(
                "ack_orchestration_item",
                "simulated infrastructure failure",
            ))
        } else {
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

    async fn ack_work_item(&self, token: &str, completion: Option<WorkItem>) -> Result<(), ProviderError> {
        self.work_item_calls.lock().unwrap().push(WorkItemCall::Ack {
            token: token.to_string(),
            completion: completion.clone(),
        });

        let failure = if self
            .retryable_ack_work_item_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                n.checked_sub(1).filter(|_| n > 0)
            })
            .is_ok()
        {
            Some(ProviderError::retryable(
                "ack_work_item",
                "simulated transient lock contention",
            ))
        } else if self.fail_next_ack_work_item.swap(false, Ordering::SeqCst) {
            Some(ProviderError::permanent(
                "ack_work_item",
                "simulated infrastructure failure",
            ))
        } else {
            None
        };

        if let Some(error) = failure {
            if self.ack_then_fail.load(Ordering::SeqCst) {
                self.inner.ack_work_item(token, completion).await?;
            }
            Err(error)
        } else {
            self.inner.ack_work_item(token, completion).await
        }
    }

    async fn renew_work_item_lock(&self, token: &str, extension: Duration) -> Result<(), ProviderError> {
        self.renew_work_item_lock_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_renew_work_item_lock.swap(false, Ordering::SeqCst) {
            return Err(ProviderError::retryable(
                "renew_work_item_lock",
                "simulated transient renewal failure",
            ));
        }
        if self
            .retryable_renew_work_item_lock_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Err(ProviderError::retryable(
                "renew_work_item_lock",
                "simulated transient renewal failure",
            ));
        }
        if self
            .permanent_renew_work_item_lock_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Err(ProviderError::permanent(
                "renew_work_item_lock",
                "simulated permanent renewal failure",
            ));
        }
        self.inner.renew_work_item_lock(token, extension).await
    }

    async fn abandon_work_item(
        &self,
        token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        self.work_item_calls.lock().unwrap().push(WorkItemCall::Abandon {
            token: token.to_string(),
        });
        if self
            .retryable_abandon_work_item_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Err(ProviderError::retryable(
                "abandon_work_item",
                "simulated transient abandon failure",
            ));
        }
        self.inner.abandon_work_item(token, delay, ignore_attempt).await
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

    async fn renew_orchestration_item_lock(&self, token: &str, extend_for: Duration) -> Result<(), ProviderError> {
        self.inner.renew_orchestration_item_lock(token, extend_for).await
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
