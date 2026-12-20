// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Runtime module: Mutex poisoning indicates a panic - all lock().unwrap()/expect() are intentional.
#![allow(clippy::expect_used)]
#![allow(clippy::unwrap_used)]
#![allow(clippy::clone_on_ref_ptr)]

//
use crate::providers::{ExecutionMetadata, Provider, WorkItem};
use crate::{Event, EventKind, OrchestrationContext};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use task_safety::{FailureKind, TaskFailure, TaskRole};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;

// ============================================================================
// Built-in System Activities
// ============================================================================

/// Inject built-in system activities into the activity registry.
/// This adds the new_guid, utc_now_ms, and get_kv_value activities that are used by
/// `OrchestrationContext::new_guid()`, `OrchestrationContext::utc_now()`,
/// and `OrchestrationContext::get_value_from_instance()`.
fn inject_builtin_activities(user_registry: registry::ActivityRegistry) -> registry::ActivityRegistry {
    registry::ActivityRegistry::builder_from(&user_registry)
        .register_builtin(
            crate::SYSCALL_ACTIVITY_NEW_GUID,
            |_ctx: crate::ActivityContext, _input: String| async move { Ok(crate::generate_guid()) },
        )
        .register_builtin(
            crate::SYSCALL_ACTIVITY_UTC_NOW_MS,
            |_ctx: crate::ActivityContext, _input: String| async move {
                use std::time::{SystemTime, UNIX_EPOCH};
                let ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);
                Ok(ms.to_string())
            },
        )
        .register_builtin(
            crate::SYSCALL_ACTIVITY_GET_KV_VALUE,
            |ctx: crate::ActivityContext, input: String| async move {
                let parsed: serde_json::Value =
                    serde_json::from_str(&input).map_err(|e| format!("get_kv_value: invalid input: {e}"))?;
                let instance_id = parsed["instance_id"]
                    .as_str()
                    .ok_or_else(|| "get_kv_value: missing instance_id".to_string())?;
                let key = parsed["key"]
                    .as_str()
                    .ok_or_else(|| "get_kv_value: missing key".to_string())?;
                let client = ctx.get_client();
                let value = client
                    .get_kv_value(instance_id, key)
                    .await
                    .map_err(|e| format!("get_kv_value client error: {e}"))?;
                serde_json::to_string(&value).map_err(|e| format!("get_kv_value serialization error: {e}"))
            },
        )
        .build_result()
        .expect("builtin syscall activity registration should never fail")
}

/// Configuration for exponential backoff when encountering unregistered orchestrations/activities.
///
/// During rolling deployments, work items for unregistered handlers are abandoned
/// with exponential backoff instead of immediately failing. This allows the runtime
/// to wait for the handler to be registered on upgraded nodes.
///
/// # Backoff Calculation
///
/// For a work item with `attempt_count` (1-based):
/// - Delay = `base_delay * 2^(attempt_count - 1)`, capped at `max_delay`
///
/// # Example with Default Configuration
///
/// With default settings (`base_delay: 1s`, `max_delay: 60s`):
/// - Attempt 1: 1s delay
/// - Attempt 2: 2s delay
/// - Attempt 3: 4s delay
/// - Attempt 4: 8s delay
/// - Attempt 5: 16s delay
/// - Attempt 6: 32s delay
/// - Attempt 7+: 60s delay (capped)
#[derive(Debug, Clone)]
pub struct UnregisteredBackoffConfig {
    /// Base delay for the first backoff attempt.
    /// Default: 1 second
    pub base_delay: Duration,

    /// Maximum delay cap for any backoff attempt.
    /// Default: 60 seconds
    pub max_delay: Duration,
}

impl UnregisteredBackoffConfig {
    /// Maximum exponent for backoff calculation (caps at 64x base delay)
    const MAX_BACKOFF_EXPONENT: u32 = 6;
    /// Default base delay for unregistered handler backoff
    const DEFAULT_BASE_DELAY: Duration = Duration::from_secs(1);
    /// Default maximum delay for unregistered handler backoff
    const DEFAULT_MAX_DELAY: Duration = Duration::from_secs(60);

    /// Calculate the backoff delay for a given attempt count (1-based).
    ///
    /// # Arguments
    ///
    /// * `attempt_count` - The fetch attempt number (1-based from provider)
    ///
    /// # Returns
    ///
    /// The backoff delay, capped at `max_delay`
    pub fn delay(&self, attempt_count: u32) -> Duration {
        // attempt_count is 1-based, so subtract 1 for exponent
        let exponent = attempt_count.saturating_sub(1).min(Self::MAX_BACKOFF_EXPONENT);
        let delay = self.base_delay.saturating_mul(1 << exponent);
        delay.min(self.max_delay)
    }
}

impl Default for UnregisteredBackoffConfig {
    fn default() -> Self {
        Self {
            base_delay: Self::DEFAULT_BASE_DELAY,
            max_delay: Self::DEFAULT_MAX_DELAY,
        }
    }
}

/// Configuration options for the Runtime.
///
/// # Example
///
/// ```rust,no_run
/// # use duroxide::runtime::{RuntimeOptions, ObservabilityConfig, LogFormat};
/// # use std::time::Duration;
/// let options = RuntimeOptions {
///     orchestration_concurrency: 4,
///     worker_concurrency: 8,
///     dispatcher_min_poll_interval: Duration::from_millis(25), // Polling backoff when queues idle
///     dispatcher_long_poll_timeout: Duration::from_secs(30),   // Long polling timeout
///     orchestrator_lock_timeout: Duration::from_secs(10),      // Orchestration turns retry after 10s
///     worker_lock_timeout: Duration::from_secs(300),        // Activities retry after 5 minutes
///     worker_lock_renewal_buffer: Duration::from_secs(30),  // Renew worker locks 30s early
///     observability: ObservabilityConfig {
///         log_format: LogFormat::Compact,
///        log_level: "info".to_string(),
///         ..Default::default()
///     },
///     ..Default::default()
/// };
/// ```
#[derive(Debug, Clone)]
pub struct RuntimeOptions {
    /// Minimum polling cycle duration when idle.
    ///
    /// If a provider returns 'None' (no work) faster than this duration,
    /// the dispatcher will sleep for the remainder of the time.
    /// This prevents hot loops for providers that do not support long polling
    /// or return early.
    ///
    /// Default: 100ms (10 Hz)
    pub dispatcher_min_poll_interval: Duration,

    /// Maximum time to wait for work inside the provider (Long Polling).
    ///
    /// Only used if the provider supports long polling.
    ///
    /// Default: 30 seconds
    pub dispatcher_long_poll_timeout: Duration,

    /// Number of concurrent orchestration workers.
    /// Each worker can process one orchestration turn at a time.
    /// Higher values = more parallel orchestration execution.
    /// Default: 2
    pub orchestration_concurrency: usize,

    /// Number of concurrent worker dispatchers.
    /// Each worker can execute one activity at a time.
    /// Higher values = more parallel activity execution.
    /// Default: 2
    pub worker_concurrency: usize,

    /// Lock timeout for orchestrator queue items.
    /// When an orchestration message is dequeued, it's locked for this duration.
    /// Orchestration turns are typically fast (milliseconds), so a shorter timeout is appropriate.
    /// If processing doesn't complete within this time, the lock expires and the message is retried.
    /// Default: 5 seconds
    pub orchestrator_lock_timeout: Duration,

    /// Buffer time before orchestration lock expiration to trigger renewal.
    ///
    /// Lock renewal strategy:
    /// - If `orchestrator_lock_timeout` ≥ 15s: renew at (`timeout - orchestrator_lock_renewal_buffer`)
    /// - If `orchestrator_lock_timeout` < 15s: renew at 0.5 × timeout (buffer ignored)
    ///
    /// Default: 2 seconds
    pub orchestrator_lock_renewal_buffer: Duration,

    /// Lock timeout for worker queue items (activities).
    /// When an activity is dequeued, it's locked for this duration.
    /// Activities can be long-running (minutes), so a longer timeout is appropriate.
    /// If processing doesn't complete within this time, the lock expires and the activity is retried.
    /// Higher values = more tolerance for long-running activities.
    /// Lower values = faster retry on failures, but may timeout legitimate work.
    /// Default: 30 seconds
    pub worker_lock_timeout: Duration,

    /// Buffer time before lock expiration to trigger renewal.
    ///
    /// Lock renewal strategy:
    /// - If `worker_lock_timeout` ≥ 15s: renew at (`timeout - worker_lock_renewal_buffer`)
    /// - If `worker_lock_timeout` < 15s: renew at 0.5 × timeout (buffer ignored)
    ///
    /// Example with default values (timeout=30s, buffer=5s):
    /// - Initial lock: expires at T+30s
    /// - First renewal: at T+25s (30-5), extends to T+55s
    /// - Second renewal: at T+50s (55-5), extends to T+80s
    ///
    /// Example with short timeout (timeout=10s, buffer ignored):
    /// - Initial lock: expires at T+10s
    /// - First renewal: at T+5s (10*0.5), extends to T+15s
    /// - Second renewal: at T+10s (15*0.5), extends to T+20s
    ///
    /// Default: 5 seconds
    pub worker_lock_renewal_buffer: Duration,

    /// Observability configuration for metrics and logging.
    /// Requires the `observability` feature flag for full functionality.
    /// Default: Disabled with basic logging
    pub observability: ObservabilityConfig,

    /// Configuration for backoff when encountering unregistered orchestrations/activities.
    ///
    /// During rolling deployments, work items for unregistered handlers are abandoned
    /// with exponential backoff instead of immediately failing. This allows the runtime
    /// to wait for the handler to be registered on upgraded nodes.
    ///
    /// Default: 1s base delay, 60s max delay
    pub unregistered_backoff: UnregisteredBackoffConfig,

    /// Maximum fetch attempts before a message is considered poison.
    ///
    /// After this many fetch attempts, the runtime will immediately fail
    /// the orchestration/activity with a Poison error instead of processing.
    /// Fetches can consume this budget before a handler starts, including metadata
    /// read failures and shutdown during an uncommitted admission deferral.
    ///
    /// Default: 10
    pub max_attempts: u32,

    /// Grace period for activity cancellation.
    ///
    /// When an orchestration reaches a terminal state, in-flight activities
    /// are notified via their cancellation token. This setting controls how
    /// long to wait for activities to complete gracefully before aborting
    /// the activity task to free worker capacity.
    ///
    /// After this grace period, if the activity has not completed:
    /// - The activity task is aborted (`JoinHandle::abort()`)
    /// - The worker queue message is dropped without notifying the orchestrator
    /// - A warning is logged
    ///
    /// Note: Child tasks/threads spawned by the activity that do not observe
    /// the cancellation token may outlive the abort (user responsibility).
    ///
    /// Default: 10 seconds
    pub activity_cancellation_grace_period: Duration,

    /// Override the replay-engine version range used for capability filtering.
    ///
    /// By default, the runtime uses `>=0.0.0, <=CURRENT_BUILD_VERSION`, meaning it
    /// can replay any execution pinned at or below its own semver. This is correct for
    /// most deployments since replay engines are backward-compatible.
    ///
    /// Set this to change the range for advanced scenarios:
    /// - **Narrowing:** Restrict a node to only process a specific version band
    ///   (e.g., `>=1.0.0, <=1.9.999` in a mixed-version cluster).
    /// - **Widening:** Requires semantic compatibility, not only successful event
    ///   deserialization. Versions can change replay policy without changing event
    ///   types. Do not admit stamps newer than this build. In particular, never
    ///   widen a pre-0.1.31 runtime beyond 0.1.30 while 0.1.31+ executions exist:
    ///   it cannot reproduce their queue, signal or carry-forward policy.
    ///   The override is not clamped to this build; operators own that boundary.
    ///
    /// Default: `None` (uses `>=0.0.0, <=CURRENT_BUILD_VERSION`)
    pub supported_replay_versions: Option<crate::providers::SemverRange>,

    /// Lock timeout for session heartbeat lease.
    /// Controls crash recovery speed — if a worker dies, its sessions become
    /// claimable after this duration.
    /// Default: 30 seconds
    pub session_lock_timeout: Duration,

    /// Buffer time before session lock expiration to trigger renewal.
    /// Uses the same formula as `worker_lock_renewal_buffer`.
    /// Default: 5 seconds
    pub session_lock_renewal_buffer: Duration,

    /// How long a session stays pinned after the last activity is
    /// fetched, renewed, or completed. The session renewal thread
    /// stops heartbeating idle sessions, so their locks naturally expire.
    /// Default: 5 minutes
    pub session_idle_timeout: Duration,

    /// How often orphaned session rows are swept from the sessions table.
    /// Runs on the same background thread as session lock renewal.
    /// Default: 5 minutes
    pub session_cleanup_interval: Duration,

    /// Maximum number of distinct sessions this runtime will own concurrently,
    /// spanning **all** `worker_concurrency` slots.
    ///
    /// A single `SessionTracker` is shared across every worker slot in this
    /// runtime. When `distinct_count()` reaches this limit, **all** slots stop
    /// claiming new sessions (fetch switches to non-session mode) until an
    /// in-flight session activity completes and frees a session slot.
    ///
    /// Session activities and non-session activities share the same
    /// `worker_concurrency` slots.
    /// Default: 10
    pub max_sessions_per_runtime: usize,

    /// Stable worker identity for session ownership.
    /// If set, used directly as the session `worker_id` for session claims —
    /// all `worker_concurrency` slots share this single identity, so any idle
    /// slot can serve any session owned by this runtime (no head-of-line blocking).
    /// Also allows a restarted worker to reclaim its sessions without waiting
    /// for lock expiry.
    /// Example: Kubernetes StatefulSet pod name.
    /// If `None`, uses ephemeral per-slot identity (`work-{idx}-{runtime_id}`);
    /// sessions are pinned per-slot and cannot survive restarts.
    /// Note: Logging/tracing always includes the per-slot `work-{idx}-{node_id}`
    /// format regardless of this setting.
    /// Default: None
    pub worker_node_id: Option<String>,

    /// Tag filter for worker activity routing.
    ///
    /// Controls which activities this runtime's worker slots will process:
    /// - `DefaultOnly`: Only untagged activities (default)
    /// - `Tags(["gpu"])`: Only activities tagged `"gpu"`
    /// - `DefaultAnd(["gpu"])`: Both untagged and `"gpu"` activities
    /// - `None`: Disable worker (orchestrator-only mode)
    ///
    /// Default: `TagFilter::DefaultOnly` (untagged activities only)
    pub worker_tag_filter: crate::providers::TagFilter,

    /// Maximum fetch attempts before dropping a `CancelInstance` targeting an
    /// instance that has no persisted history and no start item in the batch.
    ///
    /// Attempts `1..(budget)` are abandoned with exponential delay (1s doubled
    /// per attempt, capped at 60s). On attempt `budget`, the cancel is dropped
    /// with a warning and counter increment.
    ///
    /// **Interaction with `max_attempts`:** attempts collected while waiting count
    /// toward the batch `attempt_count` checked against `max_attempts` (poison
    /// detection) once the child's history appears. The runtime clamps the effective
    /// budget to `missing_instance_cancel_max_attempts.min(max_attempts)` so a
    /// waiting cancel cannot exceed `max_attempts` and immediately poison the child
    /// on arrival. Raise `max_attempts` above this value if a delayed start may also
    /// hit transient turn failures.
    ///
    /// Default: 10 (9 backoff delays totaling ~4 minutes before drop)
    pub missing_instance_cancel_max_attempts: u32,

    /// Warning threshold for the number of durable handle records carried across
    /// a `continue_as_new()` boundary (rule H36).
    ///
    /// Rollovers carrying strictly more records than this limit emit a warning log
    /// naming up to five oldest handle ids and increment
    /// `duroxide_handle_carry_warnings_total`.
    ///
    /// Default: 128 (half of [`limits::MAX_CARRIED_HANDLES`])
    pub handle_carry_warn_records: usize,

    /// Warning threshold for the encoded UTF-8 JSON byte size of carried durable
    /// handle records across a `continue_as_new()` boundary (rule H36).
    ///
    /// Rollovers carrying strictly more bytes than this limit emit a warning log
    /// naming up to five oldest handle ids and increment
    /// `duroxide_handle_carry_warnings_total`.
    ///
    /// Default: 524,288 (512 KiB, half of [`limits::MAX_CARRIED_HANDLES_BYTES`])
    pub handle_carry_warn_bytes: usize,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            dispatcher_min_poll_interval: Duration::from_millis(100),
            dispatcher_long_poll_timeout: Duration::from_secs(30), // 30 seconds
            orchestration_concurrency: 2,
            worker_concurrency: 2,
            orchestrator_lock_timeout: Duration::from_secs(5),
            orchestrator_lock_renewal_buffer: Duration::from_secs(2),
            worker_lock_timeout: Duration::from_secs(30),
            worker_lock_renewal_buffer: Duration::from_secs(5),
            observability: ObservabilityConfig::default(),
            unregistered_backoff: UnregisteredBackoffConfig::default(),
            max_attempts: 10,
            activity_cancellation_grace_period: Duration::from_secs(10),
            supported_replay_versions: None,
            session_lock_timeout: Duration::from_secs(30),
            session_lock_renewal_buffer: Duration::from_secs(5),
            session_idle_timeout: Duration::from_secs(300), // 5 minutes
            session_cleanup_interval: Duration::from_secs(300), // 5 minutes
            max_sessions_per_runtime: 10,
            worker_node_id: None,
            worker_tag_filter: crate::providers::TagFilter::default(),
            missing_instance_cancel_max_attempts: 10,
            handle_carry_warn_records: limits::DEFAULT_HANDLE_CARRY_WARN_RECORDS,
            handle_carry_warn_bytes: limits::DEFAULT_HANDLE_CARRY_WARN_BYTES,
        }
    }
}

impl RuntimeOptions {
    /// Fetches left before poison (a message is poisoned once its attempt count
    /// exceeds `max_attempts`). Used in warnings.
    pub(crate) fn attempts_until_poison(&self, attempt_count: u32) -> u64 {
        (u64::from(self.max_attempts) + 1).saturating_sub(u64::from(attempt_count))
    }
}

mod dispatchers;
pub(crate) mod handles;
pub(crate) mod invocation_scope;
pub mod limits;
pub mod observability;
pub mod registry;
mod state_helpers;
mod task_safety;

#[cfg(feature = "test-hooks")]
pub mod test_hooks;

use async_trait::async_trait;
pub use state_helpers::{HistoryManager, WorkItemReader};

pub mod execution;
pub mod replay_engine;

pub use invocation_scope::AttachError as InvocationCleanupError;
pub use observability::{LogFormat, ObservabilityConfig};

static NEXT_LIFECYCLE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Actual retirement of tracked native work and registered foreign cleanup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShutdownOutcome {
    Drained,
    Forced,
}

/// Retained stop/fault state, not readiness or proof of cleanup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeStopStatus {
    /// No stop has been accepted. The runtime can be prepared, starting or running.
    NotRequested,
    /// Stop has been accepted, including fault-free graceful or forced shutdown.
    Requested,
    /// An internal or lifecycle failure was recorded. This state is permanent.
    Faulted,
}

/// Read-only observation that does not retain the runtime or its execution resources.
///
/// Clones observe independently. Intermediate states can coalesce. Neither a
/// status value nor source closure proves that native or foreign cleanup finished.
#[derive(Clone, Debug)]
pub struct RuntimeStopObserver {
    state: watch::Receiver<RuntimeStopStatus>,
}

impl RuntimeStopObserver {
    /// Read the retained state without an executor.
    pub fn state(&self) -> RuntimeStopStatus {
        *self.state.borrow()
    }

    /// Wait for a state different from `last_seen`.
    ///
    /// Returns an unseen final state before returning `None` when the source
    /// closes. With a live source, an unchanged terminal state still waits.
    /// Dropping this future is cancellation-safe: it requests no shutdown and
    /// changes no cleanup ownership or shutdown budget.
    ///
    /// The executor that runs the runtime must keep making progress. In
    /// particular, do not block the sole thread of a current-thread executor.
    pub async fn changed(&mut self, last_seen: RuntimeStopStatus) -> Option<RuntimeStopStatus> {
        loop {
            let current = *self.state.borrow_and_update();
            if current != last_seen {
                return Some(current);
            }
            if self.state.changed().await.is_err() {
                let current = self.state();
                return (current != last_seen).then_some(current);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeStartError {
    InvalidSessionIdleTimeout,
    NoExecutor,
    AlreadyStarted,
    ShutdownRequested,
    StartupFailed,
}

impl std::fmt::Display for RuntimeStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidSessionIdleTimeout => {
                "session_idle_timeout must be greater than the worker lock renewal interval"
            }
            Self::NoExecutor => "runtime execution requires a Tokio executor",
            Self::AlreadyStarted => "runtime execution has already been started",
            Self::ShutdownRequested => "runtime shutdown has been requested; execution cannot start or restart",
            Self::StartupFailed => "runtime startup failed; rollback remains owned until execution is quiescent",
        })
    }
}

impl std::error::Error for RuntimeStartError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeShutdownError {
    Failed { quiescent: bool },
}

impl RuntimeShutdownError {
    pub fn is_quiescent(self) -> bool {
        matches!(self, Self::Failed { quiescent: true })
    }
}

impl std::fmt::Display for RuntimeShutdownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Failed { quiescent: true } => "runtime execution failed; owned cleanup completed and is quiescent",
            Self::Failed { quiescent: false } => "runtime execution failed without proven quiescence",
        })
    }
}

impl std::error::Error for RuntimeShutdownError {}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RuntimePhase {
    Created,
    Starting,
    Running,
    Stopping,
    Stopped,
}

struct Lifecycle {
    phase: RuntimePhase,
    executor: Option<tokio::runtime::Handle>,
    startup_owner: Option<JoinHandle<()>>,
    failures: Vec<TaskFailure>,
    forced: bool,
    rollback_requested: bool,
    pending_foreign_retirements: usize,
}

struct StartWaiter {
    runtime: Arc<Runtime>,
    armed: bool,
}

impl Drop for StartWaiter {
    fn drop(&mut self) {
        if self.armed {
            self.runtime.request_rollback();
        }
    }
}

/// High-level orchestration status derived from history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrchestrationStatus {
    /// Instance does not exist
    NotFound,
    /// Instance is currently executing
    Running {
        /// User-defined progress string set via `ctx.set_custom_status()`
        custom_status: Option<String>,
        /// Monotonically increasing version counter for change detection
        custom_status_version: u64,
    },
    /// Instance completed successfully with output
    Completed {
        output: String,
        /// Last custom status set before completion
        custom_status: Option<String>,
        /// Version at completion time
        custom_status_version: u64,
    },
    /// Instance failed with structured error details.
    /// Use `details.category()` to distinguish infrastructure/configuration/application errors.
    Failed {
        details: crate::ErrorDetails,
        /// Last custom status set before failure
        custom_status: Option<String>,
        /// Version at failure time
        custom_status_version: u64,
    },
}

/// Trait implemented by orchestration handlers that can be invoked by the runtime.
#[async_trait]
pub trait OrchestrationHandler: Send + Sync {
    async fn invoke(&self, ctx: OrchestrationContext, input: String) -> Result<String, String>;
}

/// Function wrapper that implements `OrchestrationHandler`.
pub struct FnOrchestration<F, Fut>(pub F)
where
    F: Fn(OrchestrationContext, String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<String, String>> + Send + 'static;

#[async_trait]
impl<F, Fut> OrchestrationHandler for FnOrchestration<F, Fut>
where
    F: Fn(OrchestrationContext, String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<String, String>> + Send + 'static,
{
    async fn invoke(&self, ctx: OrchestrationContext, input: String) -> Result<String, String> {
        (self.0)(ctx, input).await
    }
}

/// A nonblocking admission decision made before invoking an activity.
#[non_exhaustive]
pub enum ActivityAdmission {
    /// The guard is held until the activity handler returns or its task is dropped.
    Admit(Box<dyn Send>),
    /// Leave the activity pending and retry admission after a positive delay.
    ///
    /// Positive delays are clamped to one millisecond through [`Self::MAX_DEFER_DELAY`].
    /// Deferral releases the worker slot without recording a history event or
    /// consuming a fetch attempt once the deferral commits. Interrupted or failed
    /// deferrals can still consume attempts and be redelivered on lock expiry
    /// before the requested delay. An activity may become poison without starting
    /// its handler. Deferral does not retry an executed activity.
    Defer(Duration),
}

impl std::fmt::Debug for ActivityAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admit(_) => f.debug_tuple("Admit").finish_non_exhaustive(),
            Self::Defer(delay) => f.debug_tuple("Defer").field(delay).finish(),
        }
    }
}

impl ActivityAdmission {
    /// Maximum admission retry delay: 24 hours, independent of the provider.
    pub const MAX_DEFER_DELAY: Duration = Duration::from_secs(24 * 60 * 60);

    /// Admit an activity while retaining ownership of its resource reservation.
    pub fn admit(guard: impl Send + 'static) -> Self {
        Self::Admit(Box::new(guard))
    }
}

/// Trait implemented by activity handlers that can be invoked by the runtime.
#[async_trait]
pub trait ActivityHandler: Send + Sync {
    /// Reserve resources without blocking or performing I/O.
    ///
    /// Called again on each deferred fetch, outside orchestration replay. Use
    /// `Defer` for temporary capacity shortages. An error, panic, or zero-delay
    /// decision produces a durable, non-retryable application failure without
    /// invoking the handler; the worker does not retry faulty admission logic
    /// as infrastructure backpressure. An orchestration can handle that failure.
    /// A returned guard must release its reservation on drop, including
    /// cancellation and panic.
    ///
    /// # Errors
    ///
    /// Return an error when admission configuration is invalid or a required
    /// resource is unavailable permanently, rather than temporarily at capacity.
    fn try_admit(&self, _ctx: &crate::ActivityContext, _input: &str) -> Result<ActivityAdmission, String> {
        Ok(ActivityAdmission::admit(()))
    }

    async fn invoke(&self, ctx: crate::ActivityContext, input: String) -> Result<String, String>;
}

/// Function wrapper that implements `ActivityHandler`.
pub struct FnActivity<F, Fut>(pub F)
where
    F: Fn(crate::ActivityContext, String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<String, String>> + Send + 'static;

#[async_trait]
impl<F, Fut> ActivityHandler for FnActivity<F, Fut>
where
    F: Fn(crate::ActivityContext, String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<String, String>> + Send + 'static,
{
    async fn invoke(&self, ctx: crate::ActivityContext, input: String) -> Result<String, String> {
        (self.0)(ctx, input).await
    }
}

/// Immutable registry mapping orchestration names to versioned handlers.
pub use crate::runtime::registry::{OrchestrationRegistry, OrchestrationRegistryBuilder, VersionPolicy};

pub fn kind_of(msg: &WorkItem) -> &'static str {
    match msg {
        WorkItem::StartOrchestration { .. } => "StartOrchestration",
        WorkItem::ActivityExecute { .. } => "ActivityExecute",
        WorkItem::ActivityCompleted { .. } => "ActivityCompleted",
        WorkItem::ActivityFailed { .. } => "ActivityFailed",
        WorkItem::TimerFired { .. } => "TimerFired",
        WorkItem::ExternalRaised { .. } => "ExternalRaised",
        WorkItem::QueueMessage { .. } => "ExternalRaisedPersistent",
        #[cfg(feature = "replay-version-test")]
        WorkItem::ExternalRaised2 { .. } => "ExternalRaised2",
        WorkItem::SubOrchCompleted { .. } => "SubOrchCompleted",
        WorkItem::SubOrchFailed { .. } => "SubOrchFailed",
        WorkItem::CancelInstance { .. } => "CancelInstance",
        WorkItem::ContinueAsNew { .. } => "ContinueAsNew",
    }
}

/// In-process runtime that executes activities and timers and persists
/// history via a `Provider`.
pub struct Runtime {
    /// Dispatcher handles stay owned here even if a shutdown caller is cancelled.
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Includes per-item child tasks, whose abort guards do not wait for cleanup.
    task_tracker: TaskTracker,
    lifecycle: StdMutex<Lifecycle>,
    lifecycle_id: u64,
    startup_result: watch::Sender<Option<Result<(), RuntimeStartError>>>,
    stop_status: watch::Sender<RuntimeStopStatus>,
    history_store: Arc<dyn Provider>,
    activity_registry: Arc<registry::ActivityRegistry>,
    orchestration_registry: OrchestrationRegistry,
    #[cfg(feature = "test-hooks")]
    lifecycle_hooks: StdMutex<test_hooks::LifecycleHooks>,
    /// Shutdown signal observed by all dispatcher tasks
    cancel: CancellationToken,
    /// Runtime configuration options
    options: RuntimeOptions,
    /// Observability handle for metrics and logging
    observability_handle: Option<observability::ObservabilityHandle>,
    /// Unique runtime instance ID (4-char hex, generated on start)
    runtime_id: String,
}

/// Introspection: descriptor of an orchestration derived from history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestrationDescriptor {
    pub name: String,
    pub version: String,
    pub parent_instance: Option<String>,
    pub parent_id: Option<u64>,
}

impl Runtime {
    /// Helper to get the metrics provider if available.
    #[inline]
    fn metrics_provider(&self) -> Option<&observability::MetricsProvider> {
        self.observability_handle
            .as_ref()
            .map(|h| h.metrics_provider().as_ref())
    }

    // New label-aware metric recording methods
    #[inline]
    fn record_orchestration_start(&self, orchestration_name: &str, version: &str, initiated_by: &str) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_start(orchestration_name, version, initiated_by);
        }
    }

    #[inline]
    fn record_orchestration_completion_with_labels(
        &self,
        orchestration_name: &str,
        version: &str,
        status: &str,
        duration_seconds: f64,
        turn_count: u64,
        history_events: u64,
    ) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_completion(
                orchestration_name,
                version,
                status,
                duration_seconds,
                turn_count,
                history_events,
            );
        }
    }

    #[inline]
    fn record_orchestration_failure_with_labels(
        &self,
        orchestration_name: &str,
        version: &str,
        error_type: &str,
        error_category: &str,
    ) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_failure(orchestration_name, version, error_type, error_category);
        }
    }

    #[inline]
    fn record_continue_as_new(&self, orchestration_name: &str, execution_id: u64) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_continue_as_new(orchestration_name, execution_id);
        }
    }

    #[inline]
    fn increment_active_orchestrations(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.increment_active_orchestrations();
        }
    }

    #[inline]
    fn decrement_active_orchestrations(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.decrement_active_orchestrations();
        }
    }

    #[inline]
    fn record_activity_execution(
        &self,
        activity_name: &str,
        outcome: &str,
        duration_seconds: f64,
        retry_attempt: u32,
        tag: Option<&str>,
    ) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_activity_execution(activity_name, outcome, duration_seconds, retry_attempt, tag);
        }
    }

    // Simple metric recording methods (used by execution.rs and worker.rs)
    // These call MetricsProvider methods which emit both counter!() and atomic increments
    #[inline]
    fn record_orchestration_application_error(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_application_error();
        }
    }

    #[inline]
    fn record_orchestration_infrastructure_error(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_infrastructure_error();
        }
    }

    #[inline]
    fn record_orchestration_configuration_error(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_configuration_error();
        }
    }

    #[inline]
    fn record_activity_success(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_activity_success();
        }
    }

    #[inline]
    fn record_activity_app_error(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_activity_app_error();
        }
    }

    #[inline]
    fn record_activity_infra_error(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_activity_infra_error();
        }
    }

    #[inline]
    fn record_activity_admission_deferral(&self, activity_name: &str, tag: Option<&str>) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_activity_admission_deferral(activity_name, tag);
        }
    }

    #[inline]
    fn record_activity_ack_uncertain(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_activity_ack_uncertain();
        }
    }

    #[inline]
    fn record_orchestration_poison(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_poison();
        }
    }

    #[inline]
    fn record_orchestration_poison_failed(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_orchestration_poison_failed();
        }
    }

    #[inline]
    pub(in crate::runtime) fn record_missing_instance_cancel_dropped(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_missing_instance_cancel_dropped();
        }
    }

    /// Emit all handle metrics and structured carry/owner-end logs ONLY after a provider
    /// acknowledgement has been confirmed (`03-runtime-design.md` §15, rules H35-H37).
    pub(in crate::runtime) fn record_post_ack_handle_telemetry(
        &self,
        orchestration_name: &str,
        instance_id: &str,
        execution_id: u64,
        committed_delta: &[crate::Event],
        telemetry: &handles::HandleTurnTelemetry,
    ) {
        let provider = self.metrics_provider();

        // Per-event counters from the confirmed delta only (replay never records).
        // Rule H4/§15: `duroxide_handle_detached_total` counts owned starts that actually leave
        // the commit (non-terminal Continue / ContinueAsNew turns where `owner_end` is None).
        let sends_owned_starts = telemetry.owner_end.is_none();
        for event in committed_delta {
            match &event.kind {
                crate::EventKind::SubOrchestrationScheduled { handle: Some(_), .. } if sends_owned_starts => {
                    if let Some(p) = provider {
                        p.record_handle_detached(orchestration_name, crate::HandleKind::SubOrchestration.as_str(), 1);
                    }
                }
                crate::EventKind::ActivityScheduled { handle: Some(_), .. } if sends_owned_starts => {
                    if let Some(p) = provider {
                        p.record_handle_detached(orchestration_name, crate::HandleKind::Activity.as_str(), 1);
                    }
                }
                crate::EventKind::HandleSettled { handle, outcome } => {
                    let kind = handles::parse_handle_id(handle)
                        .and_then(|p| p.kind.to_public())
                        .unwrap_or(crate::HandleKind::SubOrchestration);
                    let outcome_label = match outcome {
                        crate::HandleOutcome::Completed { .. } => "completed",
                        crate::HandleOutcome::Failed { .. } => "failed",
                    };
                    if let Some(p) = provider {
                        p.record_handle_settled(orchestration_name, kind.as_str(), outcome_label, 1);
                    }
                }
                crate::EventKind::HandleReleased { handle, reason } => {
                    let kind = handles::parse_handle_id(handle)
                        .and_then(|p| p.kind.to_public())
                        .unwrap_or(crate::HandleKind::SubOrchestration);
                    let reason_label = match reason {
                        crate::HandleReleaseReason::Read => "read",
                        crate::HandleReleaseReason::Explicit => "explicit",
                    };
                    if let Some(p) = provider {
                        p.record_handle_released(orchestration_name, kind.as_str(), reason_label, 1);
                    }
                }
                _ => {}
            }
        }

        // Unmatched replies dropped during prep_completions (rule H26).
        if let Some(p) = provider {
            if telemetry.unmatched_sub_replies > 0 {
                p.record_handle_unmatched_replies(
                    orchestration_name,
                    crate::HandleKind::SubOrchestration.as_str(),
                    telemetry.unmatched_sub_replies,
                );
            }
            if telemetry.unmatched_activity_replies > 0 {
                p.record_handle_unmatched_replies(
                    orchestration_name,
                    crate::HandleKind::Activity.as_str(),
                    telemetry.unmatched_activity_replies,
                );
            }
        }

        // Rollover carry histograms, warning (H36), and cap failure (H20).
        if let Some(carry) = &telemetry.carry {
            if carry.cap_exceeded {
                tracing::error!(
                    target: "duroxide::runtime",
                    instance_id = %instance_id,
                    orchestration_name = %orchestration_name,
                    execution_id = execution_id,
                    record_count = carry.record_count,
                    bytes = carry.bytes,
                    untaken_results = carry.untaken_count,
                    oldest_handles = %handles::format_oldest_handles(&carry.oldest_handles),
                    "Rollover carried handles exceeded hard cap; orchestration failed"
                );
                if let Some(p) = provider {
                    p.record_handle_carry_cap_failure(orchestration_name);
                }
            } else if carry.record_count > 0 {
                if let Some(p) = provider {
                    p.record_handle_carry(
                        orchestration_name,
                        carry.record_count,
                        carry.bytes,
                        carry.untaken_count,
                        carry.oldest_age,
                    );
                }
                if carry.record_count > self.options.handle_carry_warn_records
                    || carry.bytes > self.options.handle_carry_warn_bytes
                {
                    tracing::warn!(
                        target: "duroxide::runtime",
                        instance_id = %instance_id,
                        orchestration_name = %orchestration_name,
                        execution_id = execution_id,
                        record_count = carry.record_count,
                        bytes = carry.bytes,
                        untaken_results = carry.untaken_count,
                        oldest_handles = %handles::format_oldest_handles(&carry.oldest_handles),
                        "Rollover carried handles exceeded warning limit"
                    );
                    if let Some(p) = provider {
                        p.record_handle_carry_warning(orchestration_name);
                    }
                }
            }
        }

        // Owner-end untaken dropped results and cancels sent (rule H37).
        if let Some(owner_end) = &telemetry.owner_end {
            for (kind, count) in &owner_end.untaken_by_kind {
                if let Some(p) = provider {
                    p.record_handle_untaken_dropped(orchestration_name, kind.as_str(), *count);
                }
            }
            for (kind, count) in &owner_end.cancels_by_kind {
                if let Some(p) = provider {
                    p.record_handle_owner_end_cancels(orchestration_name, kind.as_str(), *count);
                }
            }
            let total_untaken = owner_end.total_untaken();
            let total_cancels = owner_end.total_cancels();
            if total_untaken > 0 || total_cancels > 0 {
                tracing::info!(
                    target: "duroxide::runtime",
                    instance_id = %instance_id,
                    orchestration_name = %orchestration_name,
                    execution_id = execution_id,
                    untaken_dropped = total_untaken,
                    owner_end_cancels = total_cancels,
                    "Owner ended with outstanding durable handles"
                );
            }
        }
    }

    #[inline]
    fn record_activity_poison(&self) {
        if let Some(provider) = self.metrics_provider() {
            provider.record_activity_poison();
        }
    }

    pub fn metrics_snapshot(&self) -> Option<observability::MetricsSnapshot> {
        self.observability_handle
            .as_ref()
            .map(|handle| handle.metrics_snapshot())
    }

    /// Returns a reference to the observability handle, if observability is enabled.
    pub fn observability_handle(&self) -> Option<&observability::ObservabilityHandle> {
        self.observability_handle.as_ref()
    }

    /// Initialize all gauges that need to sync with persistent state on startup.
    ///
    /// Gauges (unlike counters) represent current state and must be initialized
    /// from the provider to reflect reality after a restart.
    ///
    /// This initializes:
    /// - `duroxide_active_orchestrations` - Current running orchestrations
    /// - `duroxide_orchestrator_queue_depth` - Current orchestrator queue backlog
    /// - `duroxide_worker_queue_depth` - Current worker queue backlog
    async fn initialize_gauges(self: Arc<Self>) {
        if let Some(admin) = self.history_store.as_management_capability() {
            // Query provider for current state (parallel for efficiency)
            let system_metrics_future = admin.get_system_metrics();
            let queue_depths_future = admin.get_queue_depths();

            let (system_result, queue_result) = tokio::join!(system_metrics_future, queue_depths_future);

            for (gauge, failed) in [
                ("system_metrics", system_result.is_err()),
                ("queue_depths", queue_result.is_err()),
            ] {
                if failed {
                    warn!(target: "duroxide::runtime::lifecycle", category = "gauge_initialization_failed",
                        lifecycle_id = self.lifecycle_id, gauge,
                        "Optional gauge initialization failed; runtime startup continues");
                }
            }

            if let Some(provider) = self.observability_handle.as_ref().map(|h| h.metrics_provider()) {
                // Initialize active orchestrations gauge
                if let Ok(metrics) = system_result {
                    let active_count = metrics.running_instances as i64;
                    provider.set_active_orchestrations(active_count);
                    tracing::debug!(
                        target: "duroxide::runtime",
                        active_count = %active_count,
                        "Initialized active orchestrations gauge"
                    );
                }

                // Initialize queue depth gauges
                if let Ok(depths) = queue_result {
                    provider.update_queue_depths(depths.orchestrator_queue as u64, depths.worker_queue as u64);
                    tracing::debug!(
                        target: "duroxide::runtime",
                        orch_queue = %depths.orchestrator_queue,
                        worker_queue = %depths.worker_queue,
                        "Initialized queue depth gauges"
                    );
                }
            }
        }
    }

    /// Spawn a background task that periodically polls the provider for gauge values.
    ///
    /// Updates `duroxide_active_orchestrations`, `duroxide_orchestrator_queue_depth`,
    /// and `duroxide_worker_queue_depth` gauges from the database at the configured interval.
    fn start_gauge_poller(self: Arc<Self>) -> JoinHandle<()> {
        let interval = self.options.observability.gauge_poll_interval;
        let cancel = self.cancel.clone();
        self.clone().spawn_tracked(TaskRole::GaugePoller, async move {
            tracing::debug!(
                target: "duroxide::runtime",
                interval_secs = interval.as_secs(),
                "Gauge poller started"
            );

            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(interval) => {}
                }

                self.clone().refresh_gauges().await;
            }
        })
    }

    /// Refresh all gauge metrics from the provider.
    async fn refresh_gauges(self: Arc<Self>) {
        let provider = &self
            .observability_handle
            .as_ref()
            .expect("gauge poller only runs when observability is enabled")
            .metrics_provider();
        let admin = match self.history_store.as_management_capability() {
            Some(admin) => admin,
            None => return,
        };

        let (system_result, queue_result) = tokio::join!(admin.get_system_metrics(), admin.get_queue_depths());

        if let Ok(metrics) = system_result {
            provider.set_active_orchestrations(metrics.running_instances as i64);
        }
        if let Ok(depths) = queue_result {
            provider.update_queue_depths(depths.orchestrator_queue as u64, depths.worker_queue as u64);
        }
    }

    /// Compute execution metadata from history delta without inspecting event contents.
    /// This allows the runtime to extract semantic information and pass it to the provider
    /// as pre-computed metadata, preventing the provider from needing orchestration knowledge.
    fn compute_execution_metadata(
        history_delta: &[Event],
        _orchestrator_items: &[WorkItem],
        _current_execution_id: u64,
    ) -> ExecutionMetadata {
        let mut metadata = ExecutionMetadata::default();

        // Scan history_delta for OrchestrationStarted (first event) and terminal events
        for event in history_delta {
            match &event.kind {
                EventKind::OrchestrationStarted {
                    name,
                    version,
                    parent_instance,
                    ..
                } => {
                    // Capture orchestration metadata from start event
                    metadata.orchestration_name = Some(name.clone());
                    metadata.orchestration_version = Some(version.clone());
                    // Capture parent instance for sub-orchestration tracking (cascading delete)
                    metadata.parent_instance_id = parent_instance.clone();
                    // Extract pinned duroxide version from the event's duroxide_version field.
                    // This is the version of the runtime that created this execution.
                    // The provider stores it for capability-filtered fetching.
                    metadata.pinned_duroxide_version = semver::Version::parse(&event.duroxide_version).ok();
                }
                EventKind::OrchestrationCompleted { output } => {
                    metadata.status = Some("Completed".to_string());
                    metadata.output = Some(output.clone());
                    break;
                }
                EventKind::OrchestrationFailed { details } => {
                    metadata.status = Some("Failed".to_string());
                    metadata.output = Some(details.display_message());
                    break;
                }
                EventKind::OrchestrationContinuedAsNew { input } => {
                    metadata.status = Some("ContinuedAsNew".to_string());
                    metadata.output = Some(input.clone());
                    // Don't set create_next_execution - the new execution will be started
                    // by WorkItem::ContinueAsNew being processed like StartOrchestration
                    break;
                }
                _ => {}
            }
        }

        metadata
    }

    // Execution engine: consumes provider queues and persists history atomically.
    /// Return the most recent descriptor `{ name, version, parent_instance?, parent_id? }` for an instance.
    /// Returns `None` if the instance/history does not exist or no OrchestrationStarted is present.
    pub async fn get_orchestration_descriptor(
        &self,
        instance: &str,
    ) -> Option<crate::runtime::OrchestrationDescriptor> {
        let hist = self.history_store.read(instance).await.unwrap_or_default();
        for e in hist.iter().rev() {
            if let EventKind::OrchestrationStarted {
                name,
                version,
                parent_instance,
                parent_id,
                ..
            } = &e.kind
            {
                return Some(crate::runtime::OrchestrationDescriptor {
                    name: name.clone(),
                    version: version.clone(),
                    parent_instance: parent_instance.clone(),
                    parent_id: *parent_id,
                });
            }
        }
        None
    }

    /// Resolve the parent execution id for routing a sub-orchestration completion or
    /// failure back to its parent.
    ///
    /// Prefers the `stamped` value carried durably from schedule time (the exact parent
    /// execution that scheduled this child). When absent — children started by an older
    /// runtime, or work items produced before this field existed — falls back to a durable
    /// provider read via [`Self::parent_execution_id_for_routing`]. This keeps mixed-version
    /// clusters correct during rolling upgrades.
    async fn resolve_parent_execution_id(&self, parent_instance: &str, stamped: Option<u64>) -> u64 {
        match stamped {
            Some(execution_id) => execution_id,
            None => {
                // TODO: Remove this legacy fallback in the next major version and require
                // sub-orchestration parent links to carry parent_execution_id.
                self.parent_execution_id_for_routing(parent_instance).await
            }
        }
    }

    /// Resolve a parent instance's current execution id for routing a sub-orchestration
    /// completion or failure back to it.
    ///
    /// This is the legacy fallback used only when the durable `parent_execution_id` stamp
    /// is missing (old child histories / old work items). It reads the execution id from the
    /// provider rather than process-local memory, so routing is correct when a restarted
    /// runtime or a different dispatcher node emits the notification. A misrouted notification
    /// (e.g. defaulting to execution 1 while the parent is on execution 2+) is filtered out
    /// during replay and would leave the parent awaiting forever. `Provider::read` returns the
    /// parent's current-execution history, so any event's `execution_id` is the current one.
    /// On a read error (or no history yet) we fall back to `INITIAL_EXECUTION_ID`.
    async fn parent_execution_id_for_routing(&self, parent_instance: &str) -> u64 {
        match self.history_store.read(parent_instance).await {
            Ok(events) => events
                .iter()
                .map(|e| e.execution_id)
                .max()
                .unwrap_or(crate::INITIAL_EXECUTION_ID),
            Err(e) => {
                tracing::warn!(
                    parent_instance = %parent_instance,
                    error = %e,
                    "failed to read parent history for sub-orchestration routing; defaulting to INITIAL_EXECUTION_ID"
                );
                crate::INITIAL_EXECUTION_ID
            }
        }
    }

    /// Start a new runtime using the in-memory SQLite provider.
    ///
    /// Requires the `sqlite` feature.
    #[cfg(feature = "sqlite")]
    pub async fn start(
        activity_registry: registry::ActivityRegistry,
        orchestration_registry: OrchestrationRegistry,
    ) -> Arc<Self> {
        let history_store: Arc<dyn Provider> = Arc::new(
            crate::providers::sqlite::SqliteProvider::new_in_memory()
                .await
                .expect("in-memory SQLite provider creation should never fail"),
        );
        Self::start_with_store(history_store, activity_registry, orchestration_registry).await
    }

    /// Start a new runtime with a custom `Provider` implementation.
    pub async fn start_with_store(
        history_store: Arc<dyn Provider>,
        activity_registry: registry::ActivityRegistry,
        orchestration_registry: OrchestrationRegistry,
    ) -> Arc<Self> {
        Self::start_with_options(
            history_store,
            activity_registry,
            orchestration_registry,
            RuntimeOptions::default(),
        )
        .await
    }

    /// Start a new runtime with custom options.
    ///
    /// # Panics
    ///
    /// Panics if `session_idle_timeout` is not greater than the worker lock renewal interval
    /// (`worker_lock_timeout - worker_lock_renewal_buffer`). This prevents sessions from being
    /// unpinned during long-running activity execution.
    pub async fn start_with_options(
        history_store: Arc<dyn Provider>,
        activity_registry: registry::ActivityRegistry,
        orchestration_registry: OrchestrationRegistry,
        options: RuntimeOptions,
    ) -> Arc<Self> {
        let runtime = Self::prepare(history_store, activity_registry, orchestration_registry, options)
            .unwrap_or_else(|error| panic!("{error}"));
        runtime
            .clone()
            .start_execution()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        runtime
    }

    /// Prepare a non-executing runtime without provider I/O.
    ///
    /// The returned handle can accept stop before asynchronous activation begins.
    ///
    /// # Errors
    /// Rejects invalid session timing before any execution is started.
    pub fn prepare(
        history_store: Arc<dyn Provider>,
        activity_registry: registry::ActivityRegistry,
        orchestration_registry: OrchestrationRegistry,
        options: RuntimeOptions,
    ) -> Result<Arc<Self>, RuntimeStartError> {
        let worker_renewal_interval = options
            .worker_lock_timeout
            .checked_sub(options.worker_lock_renewal_buffer)
            .unwrap_or(Duration::from_secs(1));
        if options.session_idle_timeout <= worker_renewal_interval {
            return Err(RuntimeStartError::InvalidSessionIdleTimeout);
        }

        // Inject built-in system activities (new_guid, utc_now_ms, get_kv_value)
        let activity_registry = inject_builtin_activities(activity_registry);

        // Wrap activity registry in Arc for internal sharing across worker threads
        let activity_registry = Arc::new(activity_registry);

        // Initialize observability (metrics + structured logging)
        let observability_handle = match observability::ObservabilityHandle::init(&options.observability) {
            Ok(handle) => Some(handle),
            Err(_) => {
                warn!("Optional observability initialization failed");
                None
            }
        };

        // Wrap provider with metrics instrumentation if metrics are enabled
        let history_store: Arc<dyn Provider> = if let Some(ref handle) = observability_handle {
            let metrics = handle.metrics_provider();
            Arc::new(crate::providers::instrumented::InstrumentedProvider::new(
                history_store,
                Some(metrics.clone()),
            ))
        } else {
            history_store
        };

        // Generate unique runtime instance ID (4-char hex)
        use std::time::{SystemTime, UNIX_EPOCH};
        let runtime_id = format!(
            "{:04x}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| (d.as_nanos() & 0xFFFF) as u16)
                .unwrap_or(0)
        );

        // start request queue + worker
        let runtime = Arc::new(Self {
            tasks: Mutex::new(Vec::new()),
            task_tracker: TaskTracker::new(),
            lifecycle: StdMutex::new(Lifecycle {
                phase: RuntimePhase::Created,
                executor: None,
                startup_owner: None,
                failures: Vec::new(),
                forced: false,
                rollback_requested: false,
                pending_foreign_retirements: 0,
            }),
            lifecycle_id: NEXT_LIFECYCLE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            startup_result: watch::channel(None).0,
            stop_status: watch::channel(RuntimeStopStatus::NotRequested).0,
            history_store,
            activity_registry,
            orchestration_registry,
            cancel: CancellationToken::new(),
            #[cfg(feature = "test-hooks")]
            lifecycle_hooks: StdMutex::new(test_hooks::LifecycleHooks::default()),
            options,
            observability_handle,
            runtime_id,
        });
        tracing::info!(target: "duroxide::runtime::lifecycle", category = "runtime_prepared",
            lifecycle_id = runtime.lifecycle_id, runtime_id = %runtime.runtime_id, "Runtime prepared");
        Ok(runtime)
    }

    /// Activate once. Dropping the start waiter requests independently owned rollback.
    ///
    /// # Errors
    /// Reports invalid state, missing executor, stop during startup or activation failure.
    pub async fn start_execution(self: Arc<Self>) -> Result<(), RuntimeStartError> {
        {
            let mut state = self.lifecycle.lock().unwrap();
            match state.phase {
                RuntimePhase::Created => {}
                RuntimePhase::Starting | RuntimePhase::Running => return Err(RuntimeStartError::AlreadyStarted),
                RuntimePhase::Stopping | RuntimePhase::Stopped => {
                    drop(state);
                    self.request_shutdown();
                    return Err(RuntimeStartError::ShutdownRequested);
                }
            }
            let executor = tokio::runtime::Handle::try_current().map_err(|_| RuntimeStartError::NoExecutor)?;
            state.phase = RuntimePhase::Starting;
            state.executor = Some(executor);
            state.startup_owner = Some(self.task_tracker.spawn(task_safety::TrackedTask::new(
                self.clone(),
                "runtime-startup",
                self.clone().run_startup(),
            )));
        }
        let mut waiter = StartWaiter {
            runtime: self.clone(),
            armed: true,
        };
        let mut result = self.startup_result.subscribe();
        loop {
            let published = *result.borrow_and_update();
            if let Some(result) = published {
                waiter.armed = false;
                return if result.is_ok() && self.cancel.is_cancelled() {
                    self.request_shutdown();
                    Err(if self.lifecycle.lock().unwrap().failures.is_empty() {
                        RuntimeStartError::ShutdownRequested
                    } else {
                        RuntimeStartError::StartupFailed
                    })
                } else {
                    result
                };
            }
            result.changed().await.expect("runtime retains startup sender");
        }
    }

    async fn run_startup(self: Arc<Self>) {
        let result = task_safety::protect_future(
            "runtime-startup",
            async {
                #[cfg(feature = "test-hooks")]
                self.hooks()
                    .checkpoint(test_hooks::LifecyclePoint::StartupBeforeIo)
                    .await;
                tracing::info!(
                    target: "duroxide::runtime",
                    "duroxide runtime ({}) starting with provider {} ({})",
                    env!("CARGO_PKG_VERSION"), self.history_store.name(), self.history_store.version()
                );
                self.clone().initialize_gauges().await;
                {
                    let mut tasks = self.tasks.lock().await;
                    if self.cancel.is_cancelled() {
                        return Ok(());
                    }
                    if self.observability_handle.is_some() {
                        tasks.push(self.clone().start_gauge_poller());
                    }
                }
                #[cfg(feature = "test-hooks")]
                if self.observability_handle.is_some() {
                    self.hooks()
                        .checkpoint(test_hooks::LifecyclePoint::StartupAfterSpawn(TaskRole::GaugePoller))
                        .await;
                }
                {
                    let mut tasks = self.tasks.lock().await;
                    if self.cancel.is_cancelled() {
                        return Ok(());
                    }
                    tasks.extend(self.clone().start_orchestration_dispatcher());
                }
                #[cfg(feature = "test-hooks")]
                self.hooks()
                    .checkpoint(test_hooks::LifecyclePoint::StartupAfterSpawn(
                        TaskRole::OrchestrationSlot,
                    ))
                    .await;
                {
                    let mut tasks = self.tasks.lock().await;
                    if self.cancel.is_cancelled() {
                        return Ok(());
                    }
                    tasks.extend(self.clone().start_work_dispatcher(self.activity_registry.clone()));
                }
                #[cfg(feature = "test-hooks")]
                self.hooks()
                    .checkpoint(test_hooks::LifecyclePoint::StartupAfterSpawn(TaskRole::WorkerSlot))
                    .await;
                let mut state = self.lifecycle.lock().unwrap();
                if state.phase == RuntimePhase::Starting {
                    state.phase = RuntimePhase::Running;
                }
                Ok(())
            },
            &self.cancel,
        )
        .await;
        if let Err(failures) = result {
            self.record_faults(&failures);
        }
        let result = {
            let state = self.lifecycle.lock().unwrap();
            if !state.failures.is_empty() {
                Err(RuntimeStartError::StartupFailed)
            } else if state.phase == RuntimePhase::Running {
                Ok(())
            } else {
                Err(RuntimeStartError::ShutdownRequested)
            }
        };
        if result.is_err() {
            self.request_shutdown();
        }
        self.publish_start(result);
    }

    fn publish_start(&self, result: Result<(), RuntimeStartError>) {
        self.startup_result.send_if_modified(|slot| {
            if slot.is_some() {
                false
            } else {
                *slot = Some(result);
                true
            }
        });
    }

    fn spawn_tracked<F>(self: Arc<Self>, role: TaskRole, future: F) -> JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.task_tracker.spawn(self.clone().tracked_task(role, future))
    }

    fn tracked_task<F>(
        self: Arc<Self>,
        role: TaskRole,
        future: F,
    ) -> impl std::future::Future<Output = F::Output> + Send
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        #[cfg(feature = "test-hooks")]
        let hooks = self.hooks();
        #[cfg(feature = "test-hooks")]
        let work = async move {
            let _guard = hooks.track(role);
            hooks.checkpoint(test_hooks::LifecyclePoint::ParentWork(role)).await;
            future.await
        };
        #[cfg(not(feature = "test-hooks"))]
        let work = future;
        task_safety::TrackedTask::new(self, role.name(), work)
    }

    fn record_faults(self: &Arc<Self>, failures: &[TaskFailure]) {
        if failures.is_empty() {
            return;
        }
        {
            let mut state = self.lifecycle.lock().unwrap();
            for failure in failures {
                if !state.failures.contains(failure) {
                    state.failures.push(failure.clone());
                }
            }
        }
        self.request_rollback();
        let reported = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for failure in failures {
                tracing::error!(
                    target: "duroxide::runtime::lifecycle",
                    category = "owned_execution_failed", lifecycle_id = self.lifecycle_id,
                    runtime_id = %self.runtime_id,
                    task = failure.task, kind = ?failure.kind,
                    "Runtime execution failed; tracked cleanup remains owned"
                );
            }
        }));
        if let Err(payload) = reported {
            let mut failures = Vec::new();
            task_safety::record_panic(
                "lifecycle-reporting",
                FailureKind::ReportingPanicked,
                payload,
                &mut failures,
            );
            self.lifecycle.lock().unwrap().failures.extend(failures);
        }
    }

    fn record_foreign_retirement(self: &Arc<Self>, started: bool) {
        let pending = {
            let mut state = self.lifecycle.lock().unwrap();
            if started {
                state.pending_foreign_retirements += 1;
            } else {
                state.pending_foreign_retirements -= 1;
            }
            state.pending_foreign_retirements
        };
        let reported = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let gauge = metrics::gauge!("duroxide_pending_foreign_retirements");
            if started {
                gauge.increment(1.0);
            } else {
                gauge.decrement(1.0);
            }
            tracing::info!(
                target: "duroxide::runtime::lifecycle",
                category = "foreign_retirement_count",
                lifecycle_id = self.lifecycle_id,
                runtime_id = %self.runtime_id,
                pending_foreign_retirements = pending,
                "Pending foreign retirement count changed; telemetry is not cleanup proof"
            );
        }));
        if let Err(payload) = reported {
            let mut failures = Vec::new();
            task_safety::record_panic(
                "foreign-retirement-reporting",
                FailureKind::ReportingPanicked,
                payload,
                &mut failures,
            );
            self.record_faults(&failures);
        }
    }

    fn request_rollback(self: &Arc<Self>) {
        let executor = {
            let mut state = self.lifecycle.lock().unwrap();
            if state.rollback_requested {
                None
            } else {
                state.rollback_requested = true;
                state.executor.clone()
            }
        };
        self.request_shutdown();
        if let Some(executor) = executor {
            let runtime = self.clone();
            let lifecycle_id = self.lifecycle_id;
            executor.spawn(async move {
                if let Err(error) = runtime.shutdown_with_grace(Duration::ZERO).await {
                    tracing::error!(target: "duroxide::runtime::lifecycle", category = "rollback_failed",
                        lifecycle_id, error = %error, "Runtime rollback reported an execution failure");
                }
            });
        }
    }

    /// Read retained stop/fault state without an executor.
    ///
    /// `NotRequested` is not a readiness or health signal. No value proves
    /// cleanup; drive shutdown to its result before releasing execution resources.
    pub fn stop_status(&self) -> RuntimeStopStatus {
        *self.stop_status.borrow()
    }

    /// Observe stop/fault state without retaining this runtime or its callbacks.
    ///
    /// Observation is passive. The caller still owns shutdown and cleanup.
    /// Language bindings must separately own notification delivery and cancellation;
    /// this native API does not automatically supervise an SDK or application host.
    pub fn stop_observer(&self) -> RuntimeStopObserver {
        RuntimeStopObserver {
            state: self.stop_status.subscribe(),
        }
    }

    fn publish_stop_status(&self, status: RuntimeStopStatus) {
        self.stop_status.send_if_modified(|current| {
            if matches!(
                (*current, status),
                (
                    RuntimeStopStatus::NotRequested,
                    RuntimeStopStatus::Requested | RuntimeStopStatus::Faulted
                ) | (RuntimeStopStatus::Requested, RuntimeStopStatus::Faulted)
            ) {
                *current = status;
                true
            } else {
                false
            }
        });
    }

    /// Stop admission promptly, including before or during activation.
    ///
    /// This is acceptance, not completion. A caller must drive a shutdown future
    /// to enforce grace and observe cleanup; language adapters retain that future.
    pub fn request_shutdown(&self) {
        let (result, status) = {
            let mut state = self.lifecycle.lock().unwrap();
            if state.phase != RuntimePhase::Stopped {
                state.phase = RuntimePhase::Stopping;
            }
            self.cancel.cancel();
            self.task_tracker.close();
            if state.failures.is_empty() {
                (RuntimeStartError::ShutdownRequested, RuntimeStopStatus::Requested)
            } else {
                (RuntimeStartError::StartupFailed, RuntimeStopStatus::Faulted)
            }
        };
        self.publish_stop_status(status);
        self.publish_start(Err(result));
    }

    /// Shutdown the runtime.
    ///
    /// Stops fetching new work and allows in-flight work to finish within the grace
    /// period. After that, aborts remaining work and waits for all runtime-owned
    /// tasks, including lock renewal and activity invocation, to release their resources.
    ///
    /// # Parameters
    ///
    /// * `timeout_ms` - Grace period for in-flight work, not a fixed delay:
    ///   - `None`: Default 1000ms
    ///   - `Some(0)`: Abort immediately, then wait for cancellation cleanup
    ///   - `Some(ms)`: Allow up to the given milliseconds before aborting stragglers
    ///
    /// Activity acknowledgement retries can spend up to 1.5 seconds in backoff,
    /// plus time in provider calls. The default 1-second grace can interrupt them;
    /// retries do not extend the grace period. Unacknowledged work becomes available
    /// for redelivery after its lock expires.
    ///
    /// This is not a hard return deadline. Tokio cancellation requires tasks to yield;
    /// blocking or non-yielding user code can delay shutdown beyond the grace period.
    /// Tasks or threads spawned by application code are the application's responsibility.
    ///
    /// Concurrent calls all wait for cleanup; a shorter grace period can force an
    /// earlier abort. If this future is dropped, task ownership is retained and a
    /// subsequent call can finish shutdown.
    ///
    /// With `Some(0)`, this future can be awaited outside a Tokio context, provided
    /// the Tokio runtime executing the tasks continues driving them during cleanup.
    pub async fn shutdown(self: Arc<Self>, timeout_ms: Option<u64>) {
        let lifecycle_id = self.lifecycle_id;
        if let Err(error) = self
            .shutdown_with_grace(Duration::from_millis(timeout_ms.unwrap_or(1000)))
            .await
        {
            tracing::error!(target: "duroxide::runtime::lifecycle", category = "legacy_shutdown_failed",
                lifecycle_id, error = %error, quiescent = error.is_quiescent(), "Runtime shutdown reported an error");
        }
    }

    /// Report actual graceful/forced cleanup, without a total wait deadline.
    ///
    /// Like [`Self::shutdown`], concurrent callers may shorten grace. A dropped
    /// future preserves task ownership but does not independently drive force.
    /// A grace beyond the clock's representable future still waits for natural
    /// cleanup, without a force timer; it never becomes immediate force.
    ///
    /// # Errors
    /// Reports an operational failure after cleanup.
    pub async fn shutdown_with_grace(
        self: Arc<Self>,
        grace: Duration,
    ) -> Result<ShutdownOutcome, RuntimeShutdownError> {
        self.shutdown_with_deadline(Instant::now().checked_add(grace)).await
    }

    /// Use an inherited absolute grace deadline without restarting it at handoff.
    ///
    /// The deadline controls force, not return. Registered foreign cleanup is
    /// tracked separately from abortable native work and may keep this wait pending.
    ///
    /// # Errors
    /// Reports an operational failure after cleanup.
    pub async fn shutdown_until(
        self: Arc<Self>,
        grace_deadline: Instant,
    ) -> Result<ShutdownOutcome, RuntimeShutdownError> {
        self.shutdown_with_deadline(Some(grace_deadline)).await
    }

    async fn shutdown_with_deadline(
        self: Arc<Self>,
        grace_deadline: Option<Instant>,
    ) -> Result<ShutdownOutcome, RuntimeShutdownError> {
        self.request_shutdown();
        #[cfg(feature = "test-hooks")]
        self.shutdown_checkpoint(test_hooks::LifecyclePoint::ShutdownCoordinator)
            .await;

        let force = if self.task_tracker.is_empty() {
            false
        } else if let Some(deadline) = grace_deadline {
            deadline <= Instant::now()
                || tokio::time::timeout_at(deadline.into(), self.task_tracker.wait())
                    .await
                    .is_err()
        } else {
            self.task_tracker.wait().await;
            false
        };
        if force {
            #[cfg(feature = "test-hooks")]
            self.shutdown_checkpoint(test_hooks::LifecyclePoint::BeforeForce).await;
            let admitted = {
                let mut state = self.lifecycle.lock().unwrap();
                if state.phase == RuntimePhase::Stopped {
                    None
                } else {
                    let first = !state.forced;
                    state.forced = true;
                    if let Some(startup) = &state.startup_owner {
                        startup.abort();
                    }
                    Some(first)
                }
            };
            if let Some(first) = admitted {
                for handle in self.tasks.lock().await.iter() {
                    handle.abort();
                }
                if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    warn!(
                        target: "duroxide::runtime::lifecycle",
                        category = "shutdown_forced",
                        lifecycle_id = self.lifecycle_id,
                        runtime_id = %self.runtime_id,
                        remaining_tasks = self.task_tracker.len(),
                        "Aborting dispatchers and waiting for task cleanup"
                    );
                })) {
                    let mut failures = Vec::new();
                    task_safety::record_panic(
                        "shutdown-reporting",
                        FailureKind::ReportingPanicked,
                        payload,
                        &mut failures,
                    );
                    self.record_faults(&failures);
                }
                #[cfg(feature = "test-hooks")]
                if first {
                    self.shutdown_checkpoint(test_hooks::LifecyclePoint::ForceRequested)
                        .await;
                }
                #[cfg(not(feature = "test-hooks"))]
                let _ = first;
            }
        }

        self.task_tracker.wait().await;

        let mut tasks = self.tasks.lock().await;
        while let Some(handle) = tasks.last_mut() {
            if let Err(error) = handle.await {
                if error.is_panic() {
                    let mut failures = Vec::new();
                    task_safety::record_panic(
                        "dispatcher",
                        FailureKind::JoinPanicked,
                        error.into_panic(),
                        &mut failures,
                    );
                    self.record_faults(&failures);
                } else if !error.is_cancelled() {
                    self.record_faults(&[TaskFailure {
                        task: "dispatcher",
                        kind: FailureKind::Operation,
                    }]);
                }
            }
            // Do not remove the handle until its result has been observed: this
            // await can itself be cancelled by a shutdown caller.
            tasks.pop();
        }
        let result = {
            let mut state = self.lifecycle.lock().unwrap();
            state.phase = RuntimePhase::Stopped;
            state.startup_owner = None;
            if !state.failures.is_empty() {
                Err(RuntimeShutdownError::Failed { quiescent: true })
            } else if state.forced {
                Ok(ShutdownOutcome::Forced)
            } else {
                Ok(ShutdownOutcome::Drained)
            }
        };
        drop(tasks);
        self.request_shutdown();
        result
    }

    #[cfg(feature = "test-hooks")]
    async fn shutdown_checkpoint(self: &Arc<Self>, point: test_hooks::LifecyclePoint) {
        if let Err(failures) = task_safety::protect_future(
            "shutdown-hook",
            async {
                self.hooks().checkpoint(point).await;
                Ok(())
            },
            &CancellationToken::new(),
        )
        .await
        {
            self.record_faults(&failures);
        }
    }

    #[cfg(feature = "test-hooks")]
    fn hooks(&self) -> test_hooks::LifecycleHooks {
        self.lifecycle_hooks.lock().unwrap().clone()
    }

    /// Install per-runtime instrumentation before activation.
    ///
    /// # Errors
    /// Rejects replacement after startup or stop acceptance.
    #[cfg(feature = "test-hooks")]
    pub fn set_lifecycle_hooks(&self, hooks: test_hooks::LifecycleHooks) -> Result<(), RuntimeStartError> {
        let state = self.lifecycle.lock().unwrap();
        if state.phase != RuntimePhase::Created {
            return Err(RuntimeStartError::AlreadyStarted);
        }
        *self.lifecycle_hooks.lock().unwrap() = hooks;
        Ok(())
    }
}
